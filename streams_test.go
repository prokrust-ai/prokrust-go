package prokrust_test

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"net/http"
	"path"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	sdk "github.com/prokrust-ai/prokrust-go"
)

type object = map[string]any

func owner() *sdk.Resource { return &sdk.Resource{Namespace: "team", Name: "job", Uid: "uid"} }

func frame(flag byte, body object) []byte {
	data, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	return append(binary.BigEndian.AppendUint32([]byte{flag}, uint32(len(data))), data...)
}
func event(kind string, uid string) []byte {
	return frame(0, object{"type": "WATCH_EVENT_TYPE_" + kind, "resource": object{"namespace": "team", "name": "job", "uid": uid}})
}

var (
	snapshot = event("SNAPSHOT", "uid")
	end      = frame(2, object{})
	late     = frame(2, object{"error": object{"code": "unavailable", "message": "late failure"}})
	line     = frame(0, object{"podName": "pod", "container": "main", "line": "hello"})
)

const targetsJSON = `{"targets":[{"podName":"pod","container":"main","phase":"Running"}]}`

func streamReply(w http.ResponseWriter, parts ...[]byte) {
	w.Header().Set("Content-Type", "application/connect+json")
	for _, part := range parts {
		w.Write(part)
		w.(http.Flusher).Flush()
	}
}

func readRequest(t *testing.T, r *http.Request) object {
	t.Helper()
	raw, err := io.ReadAll(r.Body)
	if err != nil {
		t.Error(err)
		return nil
	}
	if r.Header.Get("Content-Type") == "application/connect+json" {
		if len(raw) < 5 || raw[0] != 0 || int(binary.BigEndian.Uint32(raw[1:5])) != len(raw)-5 {
			t.Error("bad request frame")
			return nil
		}
		raw = raw[5:]
	}
	var body object
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Error(err)
		return nil
	}
	if body["namespace"] != "team" || body["name"] != "job" || body["uid"] != "uid" || r.Header.Get("Cookie") != "" || r.Header.Get("Connect-Protocol-Version") != "1" {
		t.Error("invalid stream identity")
	}
	return body
}

func TestStreamRoutes(t *testing.T) {
	var called, acquired atomic.Int32
	var route atomic.Value
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data := readRequest(t, r)
		if r.Header.Get("Authorization") != fmt.Sprintf("Bearer rotated-%d", called.Add(1)) {
			t.Error("stale credentials")
		}
		method := path.Base(r.URL.Path)
		if method != route.Load() {
			t.Errorf("unexpected method %s", method)
		}
		switch {
		case strings.HasPrefix(method, "Watch"):
			streamReply(w, snapshot, event("MODIFIED", "uid"), event("DELETED", "uid"), end)
		case strings.HasPrefix(method, "List"):
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, targetsJSON)
		case strings.HasPrefix(method, "Stream"):
			if data["podName"] != "pod" || data["container"] != "main" || data["tailLines"] != "10" || data["follow"] != true {
				t.Error("wrong log request")
			}
			streamReply(w, line, end)
		default:
			t.Error("unexpected call")
		}
	}), func(context.Context) (string, error) { return fmt.Sprintf("rotated-%d", acquired.Add(1)), nil })
	ctx := t.Context()
	for kind, watch := range map[string]func(context.Context, *sdk.Resource) iter.Seq2[*sdk.WatchEvent, error]{
		"TrainingRun": c.WatchTrainingRun, "TrainingStudy": c.WatchTrainingStudy, "PredictionRun": c.WatchPredictionRun, "InferenceEndpoint": c.WatchInferenceEndpoint,
		"SnapshotBuild": c.WatchSnapshotBuild, "TableSnapshot": c.WatchTableSnapshot, "GraphSnapshot": c.WatchGraphSnapshot,
	} {
		route.Store("Watch" + kind)
		before := acquired.Load()
		sequence := watch(ctx, owner())
		if acquired.Load() != before {
			t.Fatal("eager stream")
		}
		n := 0
		for e, err := range sequence {
			n++
			if err != nil || int(e.Type) != n {
				t.Fatalf("bad watch event %d: %v", n, err)
			}
		}
		if n != 3 {
			t.Fatal("missing watch events")
		}
	}
	for _, job := range []struct {
		kind string
		list func(context.Context, *sdk.Resource) ([]sdk.LogTarget, error)
		logs func(context.Context, *sdk.Resource, sdk.LogTarget, int64, bool) iter.Seq2[*sdk.LogLine, error]
	}{
		{"TrainingRun", c.ListTrainingRunLogTargets, c.StreamTrainingRunLogs},
		{"PredictionRun", c.ListPredictionRunLogTargets, c.StreamPredictionRunLogs},
		{"SnapshotBuild", c.ListSnapshotBuildLogTargets, c.StreamSnapshotBuildLogs},
		{"TableSnapshot", c.ListTableSnapshotLogTargets, c.StreamTableSnapshotLogs},
		{"GraphSnapshot", c.ListGraphSnapshotLogTargets, c.StreamGraphSnapshotLogs},
	} {
		route.Store("List" + job.kind + "LogTargets")
		targets, err := job.list(ctx, owner())
		if err != nil || len(targets) != 1 {
			t.Fatal(err)
		}
		route.Store("Stream" + job.kind + "Logs")
		n := 0
		for msg, err := range job.logs(ctx, owner(), targets[0], 10, true) {
			if err != nil || msg.Line != "hello" {
				t.Fatal(err)
			}
			n++
		}
		if n != 1 {
			t.Fatal("missing line")
		}
	}
	if called.Load() != 17 || acquired.Load() != 17 {
		t.Fatal("unexpected stream replay")
	}
}

func collect[T any](sequence iter.Seq2[*T, error]) (int, error) {
	n := 0
	for _, err := range sequence {
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func TestStreamIdentityAndLateErrors(t *testing.T) {
	responses := [][][]byte{
		{line, late}, {frame(0, object{"podName": "pod", "container": "other"}), end},
		{snapshot, event("MODIFIED", "new"), end}, {event("MODIFIED", "uid"), end}, {end},
		{snapshot, event("DELETED", "uid"), event("MODIFIED", "uid"), end},
		{snapshot}, {snapshot, frame(2, object{"error": object{"code": "unauthenticated", "message": fakeToken}})},
	}
	var calls atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if path.Base(r.URL.Path) == "ListTrainingRunLogTargets" {
			w.Header().Set("Content-Type", "application/json")
			io.WriteString(w, targetsJSON)
			return
		}
		streamReply(w, responses[calls.Add(1)-1]...)
	}), fixedToken)
	ctx := t.Context()
	targets, err := c.ListTrainingRunLogTargets(ctx, owner())
	if err != nil {
		t.Fatal(err)
	}
	target := targets[0]
	other := owner()
	other.Uid = "changed"
	invalid := target
	invalid.PodName = "other"
	for _, seq := range []iter.Seq2[*sdk.LogLine, error]{
		c.StreamPredictionRunLogs(ctx, owner(), target, 0, false),
		c.StreamTrainingRunLogs(ctx, other, target, 0, false),
		c.StreamTrainingRunLogs(ctx, owner(), invalid, 0, false),
		c.StreamTrainingRunLogs(ctx, owner(), target, 10001, false),
	} {
		if _, err := collect(seq); err == nil {
			t.Fatal("invalid target accepted")
		}
	}
	if n, err := collect(c.StreamTrainingRunLogs(ctx, owner(), target, 0, true)); n != 1 || connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatalf("late error lost: %v", err)
	}
	if _, err := collect(c.StreamTrainingRunLogs(ctx, owner(), target, 0, true)); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	for _, want := range []int{1, 0, 0, 2, 1, 1} {
		n, err := collect(c.WatchGraphSnapshot(ctx, owner()))
		if n != want || err == nil || strings.Contains(err.Error(), fakeToken) {
			t.Fatalf("watch returned %d events and %v", n, err)
		}
	}
	if int(calls.Load()) != len(responses) {
		t.Fatal("unexpected replay")
	}
}

func TestEarlyExitAndCancellation(t *testing.T) {
	stopped := make(chan struct{}, 2)
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		streamReply(w, snapshot)
		select {
		case <-r.Context().Done():
			stopped <- struct{}{}
		case <-time.After(3 * time.Second):
			t.Error("client did not close a stalled watch")
		}
	}), fixedToken)
	for _, early := range []bool{true, false} {
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		received, failed := false, false
		for event, err := range c.WatchTrainingRun(ctx, owner()) {
			if err != nil {
				failed = true
				break
			}
			if event.Type != sdk.Snapshot {
				t.Error("unexpected event")
			}
			received = true
			if early {
				break
			}
			cancel()
		}
		cancel()
		if !received || failed == early {
			t.Fatal("unexpected cancellation result")
		}
		select {
		case <-stopped:
		case <-time.After(2 * time.Second):
			t.Fatal("leaked watch")
		}
	}
}

func checksum(data string) string { return fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(data))) }

var manifest = checksum("manifest")

func entry(data string) *sdk.ArtifactFile {
	return &sdk.ArtifactFile{SizeBytes: uint64(len(data)), Digest: checksum(data)}
}
func chunk(data string, offset uint64, file *sdk.ArtifactFile, digest string) []byte {
	var metadata object
	if file != nil {
		metadata = object{"filename": file.Filename, "mediaType": file.MediaType, "sizeBytes": fmt.Sprint(file.SizeBytes), "digest": file.Digest, "index": file.Index}
	}
	return frame(0, object{"manifestDigest": digest, "file": metadata, "offset": fmt.Sprint(offset), "data": []byte(data)})
}

func TestDownload(t *testing.T) {
	file := entry("abc")
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		req := readRequest(t, r)
		if path.Base(r.URL.Path) == "ListTableSnapshotFiles" {
			if req["pageSize"] != float64(1) {
				t.Error("page bounds")
			}
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"manifestDigest":"%s","files":[{"sizeBytes":"3","digest":"%s"}],"hasMore":true,"nextOffset":1}`, manifest, file.Digest)
			return
		}
		if req["manifestDigest"] != manifest || req["fileIndex"] != nil {
			t.Error("wrong file request")
		}
		switch path.Base(r.URL.Path) {
		case "DownloadTableSnapshotFile":
			streamReply(w, chunk("a", 0, file, manifest), chunk("bc", 1, file, manifest), end)
		case "DownloadPredictionRunFile":
			streamReply(w, chunk("", 0, entry(""), manifest), end)
		default:
			t.Error("wrong path")
		}
	}), fixedToken)
	ctx := t.Context()
	page, err := c.ListTableSnapshotFiles(ctx, owner(), 0, 1)
	if err != nil || page.NextOffset != 1 || !page.HasMore {
		t.Fatal(err)
	}
	data, err := c.DownloadTableSnapshotFile(ctx, owner(), page.ManifestDigest, page.Files[0])
	if err != nil || string(data) != "abc" {
		t.Fatal(err)
	}
	data, err = c.DownloadPredictionRunFile(ctx, owner(), manifest, entry(""))
	if err != nil || len(data) != 0 {
		t.Fatal(err)
	}
}

func TestNoPartialDownload(t *testing.T) {
	file := entry("abc")
	other := entry("abc")
	other.Index = 1
	renamed := entry("abc")
	renamed.Filename = "unexpected"
	retyped := entry("abc")
	retyped.MediaType = "unexpected"
	complete := chunk("abc", 0, file, manifest)
	bad := [][][]byte{
		{end}, {complete}, {complete, late}, {complete, chunk("", 3, file, manifest), end},
		{chunk("abc", 0, renamed, manifest), end}, {chunk("abc", 0, retyped, manifest), end},
		{chunk("abc", 0, other, manifest), end}, {chunk("abc", 0, nil, manifest), end},
		{chunk("abc", 0, entry("ab"), manifest), end}, {chunk("abc", 0, file, checksum("other")), end},
		{chunk("abc", 0, entry("xyz"), manifest), end}, {chunk("abc", 1, file, manifest), end},
		{chunk("xyz", 0, file, manifest), end}, {chunk("a", 0, file, manifest), end},
		{chunk("abcd", 0, file, manifest), end}, {chunk("", 0, file, manifest), end},
	}
	extra := strings.Repeat("x", 65537)
	bad = append(bad, [][]byte{chunk(extra, 0, entry(extra), manifest), end})
	var calls atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		streamReply(w, bad[calls.Add(1)-1]...)
	}), fixedToken)
	for i := range bad {
		expected := file
		if i == len(bad)-1 {
			expected = entry(extra)
		}
		data, err := c.DownloadPredictionRunFile(t.Context(), owner(), manifest, expected)
		if data != nil || err == nil {
			t.Fatalf("case %d leaked bytes or missed error", i)
		}
		if i == 2 && connect.CodeOf(err) != connect.CodeUnavailable {
			t.Fatalf("late failure lost: %v", err)
		}
	}
	for _, invalid := range []*sdk.ArtifactFile{nil, {Digest: "bad"}, {Digest: file.Digest, SizeBytes: 16<<20 + 1}} {
		if data, err := c.DownloadTableSnapshotFile(t.Context(), owner(), manifest, invalid); data != nil || !errors.Is(err, sdk.ErrDownload) {
			t.Fatal(err)
		}
	}
	if int(calls.Load()) != len(bad) {
		t.Fatal("unexpected request count")
	}
}

func TestWatchByNamePinsSnapshotUID(t *testing.T) {
	var calls atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req object
		if len(raw) < 5 || json.Unmarshal(raw[5:], &req) != nil || req["name"] != "job" || req["namespace"] != "team" || req["uid"] != nil {
			t.Error("expected a workspace name without a UID")
		}
		switch calls.Add(1) {
		case 1:
			streamReply(w, snapshot, event("MODIFIED", "uid"), end)
		case 2:
			streamReply(w, snapshot, event("MODIFIED", "other"), end)
		case 3:
			streamReply(w, event("SNAPSHOT", " "), end)
		}
	}), fixedToken)
	ctx := t.Context()
	seq := c.WatchTableSnapshotByName(ctx, "job")
	if n, err := collect(seq); n != 2 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := collect(seq); n != 1 || !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(n, err)
	}
	if n, err := collect(seq); n != 0 || !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(n, err)
	}
	if n, err := collect(c.WatchSnapshotBuildByName(ctx, " ")); n != 0 || !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(n, err)
	}
	if calls.Load() != 3 {
		t.Fatal("unexpected calls")
	}
}
