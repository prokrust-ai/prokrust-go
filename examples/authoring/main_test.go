package main

import (
	"context"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/prokrust-ai/prokrust-go"
)

//go:embed testdata/synthetic.json
var fixture []byte

func TestPrepareSyntheticHTTPS(t *testing.T) {
	kind := map[string]any{"apiVersion": "sources.prokrust.ai/v1beta1", "kind": "SyntheticConnection"}
	config := base64.StdEncoding.EncodeToString([]byte(`{"dataset":"events"}`))
	methods := strings.Fields("ListConnectorProviders CreateSourceConnection GetSourceConnection ProbeSourceConnection BrowseConnectorSources InspectConnectorSource CreateTable GetTable CreateTable GetTable CreateGraph GetGraph CreatePredictionQuery GetPredictionQuery PreviewSnapshotPreparation CreateSnapshotPreparation GetSnapshotPreparation")
	var specs map[string]any
	if err := json.Unmarshal(fixture, &specs); err != nil {
		t.Fatal(err)
	}
	var calls, credentials atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Error(err)
			return
		}
		method := path.Base(r.URL.Path)
		if n > len(methods) || method != methods[n-1] || body["namespace"] != "team" || r.Header.Get("Authorization") != fmt.Sprintf("Bearer projected-%d", n) {
			t.Errorf("unexpected call %d to %s", n, method)
			http.Error(w, "bad call", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		name, _ := body["name"].(string)
		response := map[string]any{"namespace": "team", "name": name, "uid": "uid-" + name, "generation": "1", "status": map[string]any{"phase": "Ready", "observedGeneration": 1}}
		switch method {
		case "ListConnectorProviders":
			response = map[string]any{"providers": []any{map[string]any{
				"id": "prokrust.ai/synthetic", "enabled": true, "capabilities": []string{"probe", "browse", "inspect"},
				"connections": []any{map[string]any{"type": kind}},
				"selectors":   []any{map[string]any{"schemaVersion": "v1", "defaultForNew": true}},
			}}}
		case "CreateSourceConnection", "GetSourceConnection":
			if name != "fixture" || !reflect.DeepEqual(body["type"], kind) {
				t.Error("connection identity")
			}
			if method == "CreateSourceConnection" {
				raw, _ := base64.StdEncoding.DecodeString(body["specJson"].(string))
				var spec any
				if json.Unmarshal(raw, &spec) != nil || !reflect.DeepEqual(spec, specs["fixture"]) {
					t.Error("spec bytes")
				}
			}
			conditions := []any{}
			for _, key := range []string{"RuntimeReady", "ArtifactAccessReady", "AcceptingNewScans"} {
				conditions = append(conditions, map[string]any{"type": key, "status": "True", "observedGeneration": 1})
			}
			response["status"] = map[string]any{"conditions": conditions, "observedGeneration": 1}
		case "ProbeSourceConnection", "BrowseConnectorSources", "InspectConnectorSource":
			if !reflect.DeepEqual(body["connection"], map[string]any{"type": kind, "name": "fixture", "uid": "uid-fixture"}) {
				t.Error("missing discovery identity")
			}
			payload := `{"usable":true}`
			if method == "BrowseConnectorSources" {
				if body["parent"] != nil {
					t.Error("expected root browse")
				}
				payload = fmt.Sprintf(`{"entries":[{"selectable":true,"selector":{"schemaVersion":"v1","canonicalJson":%q}}]}`, config)
			}
			if method == "InspectConnectorSource" {
				if !reflect.DeepEqual(body["selector"], map[string]any{"schemaVersion": "v1", "configJson": config}) {
					t.Error("selector changed")
				}
				payload = `{"metadata":{"estimatedRows":"128"}}`
			}
			response = map[string]any{"responseJson": []byte(payload)}
		default:
			if !strings.HasPrefix(method, "Get") && !reflect.DeepEqual(body["spec"], specs[name]) {
				t.Errorf("wrong %s spec", name)
			}
			if method == "PreviewSnapshotPreparation" {
				delete(response, "uid")
				response["status"] = map[string]any{"advisory": true}
			}
		}
		if err := json.NewEncoder(w).Encode(response); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	c, err := sdk.New(sdk.Config{Origin: server.URL, Namespace: "team", HTTPClient: server.Client(), KSAToken: func(context.Context) (string, error) { return fmt.Sprintf("projected-%d", credentials.Add(1)), nil }})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := prepare(ctx, c); err != nil {
		t.Fatal(err)
	}
	if int(calls.Load()) != len(methods) {
		t.Fatal("incomplete authoring")
	}
}

func TestWaitRejectsReplacementAndExpiredContext(t *testing.T) {
	original := &sdk.Resource{Name: "events", Uid: "first"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	get := func(context.Context, string) (*sdk.Resource, error) { return original, nil }
	if err := wait(ctx, original, get); err != context.Canceled {
		t.Fatal(err)
	}
	get = func(context.Context, string) (*sdk.Resource, error) {
		return &sdk.Resource{Name: "events", Uid: "another"}, nil
	}
	if err := wait(t.Context(), original, get); err == nil {
		t.Fatal("replacement accepted")
	}
}
