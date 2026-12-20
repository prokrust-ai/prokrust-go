package prokrust_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"path"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	sdk "github.com/prokrust-ai/prokrust-go"
)

func TestConnectionPagingAndBytes(t *testing.T) {
	ctx := t.Context()
	kind := &sdk.ConnectionType{ApiVersion: "example.org/v7", Kind: "EventSource"}
	spec := []byte(`{ "id":9007199254740993 }`)
	config := base64.StdEncoding.EncodeToString(spec)
	token := []byte{0, 255, 1}
	var reads atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		if body["namespace"] != "team" || r.Header.Get("Authorization") != "Bearer "+fakeToken {
			t.Error("identity")
		}
		w.Header().Set("Content-Type", "application/json")
		switch path.Base(r.URL.Path) {
		case "CreateSourceConnection":
			if body["specJson"] != config {
				t.Error("connection bytes changed")
			}
			fmt.Fprint(w, `{"name":"events","namespace":"team","uid":"uid"}`)
		case "ListSourceConnections":
			if body["type"].(map[string]any)["apiVersion"] != kind.ApiVersion || body["pageSize"] != float64(1) {
				t.Error("type or page size")
			}
			if reads.Add(1) == 1 {
				fmt.Fprint(w, `{"continueToken":"opaque+/=="}`)
			} else {
				if body["continueToken"] != "opaque+/==" {
					t.Error("changed continuation")
				}
				fmt.Fprint(w, `{"connections":[{"name":"events","namespace":"team","uid":"uid"}]}`)
			}
		case "BrowseConnectorSources":
			if body["parent"].(map[string]any)["configJson"] != config || body["pageToken"] != base64.StdEncoding.EncodeToString(token) {
				t.Error("changed selector or cursor")
			}
			json.NewEncoder(w).Encode(map[string][]byte{"responseJson": []byte(`{"nextPageToken":"AQI="}`)})
		default:
			t.Errorf("unknown method %s", r.URL.Path)
		}
	}), fixedToken)
	resource, err := c.CreateSourceConnection(ctx, kind, "events", spec)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for connection, err := range c.AllSourceConnections(ctx, kind, 1) {
		if err != nil || connection.Uid != resource.Uid {
			t.Fatal(err)
		}
		count++
	}
	if count != 1 || reads.Load() != 2 {
		t.Fatal("missing connection page")
	}
	parent := &sdk.SourceSelector{SchemaVersion: "v7", ConfigJSON: spec}
	page, err := c.BrowseConnectorSources(ctx, kind, resource, parent, 1, token)
	if err != nil || !bytes.Equal(page.NextPageToken, []byte{1, 2}) || string(page.ResponseJSON) != `{"nextPageToken":"AQI="}` {
		t.Fatalf("bad source page: %v", err)
	}
}

func TestAuthoringFailsBeforeCredentials(t *testing.T) {
	ctx := t.Context()
	c := testClient(t, http.NotFoundHandler(), func(context.Context) (string, error) { t.Error("unexpected credential read"); return "", sdk.ErrToken })
	kind := &sdk.ConnectionType{ApiVersion: "example.org/v7", Kind: "EventSource"}
	resource := &sdk.Resource{Namespace: "team", Name: "events", Uid: "uid"}
	for _, bad := range [][]byte{nil, []byte("null"), []byte("[]"), {123, 34, 255, 34, 58, 49, 125}, bytes.Repeat([]byte(" "), 256*1024+1)} {
		if _, err := c.CreateSourceConnection(ctx, kind, "events", bad); err == nil {
			t.Fatal("accepted invalid spec")
		}
	}
	if _, err := c.CreateTable(ctx, "events", map[string]any{"n": 1 << 53}); !errors.Is(err, sdk.ErrUnsafeNumber) {
		t.Fatal(err)
	}
	if _, err := c.GetSourceConnection(ctx, nil, "events"); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.ListSourceConnections(ctx, kind, 13, ""); err == nil {
		t.Fatal("page too large")
	}
	if _, err := c.InspectConnectorSource(ctx, kind, resource, nil); err == nil {
		t.Fatal("missing selector")
	}
	if _, err := c.BrowseConnectorSources(ctx, kind, resource, nil, 1001, nil); err == nil {
		t.Fatal("page too large")
	}
	for _, bad := range []*sdk.Resource{nil, {Namespace: "other", Name: "events", Uid: "uid"}, {Namespace: "team", Name: "events"}, {Namespace: "team", Name: "events", Uid: "uid", DeletionTimestamp: "now"}} {
		if _, err := c.ProbeSourceConnection(ctx, kind, bad); err == nil {
			t.Fatal("accepted invalid identity")
		}
	}
}

func TestAuthoringRejectsInvalidResponses(t *testing.T) {
	kind := &sdk.ConnectionType{ApiVersion: "example.org/v7", Kind: "EventSource"}
	var calls atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch path.Base(r.URL.Path) {
		case "ListSourceConnections":
			fmt.Fprint(w, `{"continueToken":"same"}`)
		case "CreateGraph":
			w.WriteHeader(403)
			fmt.Fprint(w, `{"code":"permission_denied","message":"denied"}`)
		case "PreviewSnapshotPreparation":
			fmt.Fprint(w, `{"namespace":"other","name":"snap"}`)
		case "ProbeSourceConnection":
			fmt.Fprint(w, `{"responseJson":"W10="}`)
		default:
			fmt.Fprint(w, `{"namespace":"team","name":"events"}`)
		}
	}), fixedToken)
	ctx := t.Context()
	if _, err := c.ListSourceConnections(ctx, kind, 1, "same"); !errors.Is(err, sdk.ErrCursor) {
		t.Fatal(err)
	}
	if _, err := c.GetSourceConnection(ctx, kind, "events"); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.CreateGraph(ctx, "graph", map[string]any{}); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal(err)
	}
	if _, err := c.PreviewSnapshotPreparation(ctx, "snap", map[string]any{}); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.ProbeSourceConnection(ctx, kind, &sdk.Resource{Namespace: "team", Name: "events", Uid: "uid"}); err == nil {
		t.Fatal("invalid discovery response")
	}
	if calls.Load() != 5 {
		t.Fatal("unexpected request replay")
	}
}
