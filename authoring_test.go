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
	"github.com/prokrust-ai/prokrust-go/model"
)

func TestConnectionPagingAndBytes(t *testing.T) {
	ctx := t.Context()
	kind := model.SyntheticConnection()
	spec := model.SyntheticConnectionSpec{Seed: 42, Partitions: 2, RowsPerPartition: 64}
	config := base64.StdEncoding.EncodeToString([]byte(`{"dataset":"events"}`))
	response := `{"nextPageToken":"AQI=","entries":[{"selectable":true,"selector":{"schemaVersion":"v1","canonicalJson":"` + config + `"}}]}`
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
			if body["specJson"] != base64.StdEncoding.EncodeToString([]byte(`{"partitions":2,"rowsPerPartition":64,"seed":42}`)) || body["type"].(map[string]any)["kind"] != kind.Kind {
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
			json.NewEncoder(w).Encode(map[string][]byte{"responseJson": []byte(response)})
		default:
			t.Errorf("unknown method %s", r.URL.Path)
		}
	}), fixedToken)
	resource, err := c.CreateSourceConnection(ctx, "events", spec)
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
	parent := &model.SyntheticSelector{Dataset: "events"}
	page, err := c.BrowseConnectorSources(ctx, kind, resource, parent, 1, token)
	if err != nil || !bytes.Equal(page.NextPageToken, []byte{1, 2}) || string(page.ResponseJSON) != response || len(page.Entries) != 1 || page.Entries[0].Selector.(*model.SyntheticSelector).Dataset != "events" {
		t.Fatalf("bad source page: %v", err)
	}
}

func TestAuthoringFailsBeforeCredentials(t *testing.T) {
	ctx := t.Context()
	c := testClient(t, http.NotFoundHandler(), func(context.Context) (string, error) { t.Error("unexpected credential read"); return "", sdk.ErrToken })
	kind := model.SyntheticConnection()
	resource := &sdk.Resource{Namespace: "team", Name: "events", Uid: "uid"}
	for _, bad := range []model.ConnectionSpec{nil, (*model.SyntheticConnectionSpec)(nil), model.SyntheticConnectionSpec{}, model.SyntheticConnectionSpec{Partitions: -1, RowsPerPartition: 1}} {
		if _, err := c.CreateSourceConnection(ctx, "events", bad); err == nil {
			t.Fatal("accepted invalid spec")
		}
	}
	if _, err := c.CreateTable(ctx, "events", model.TableSpec{}); err == nil {
		t.Fatal("accepted empty table")
	}
	if _, err := c.InspectConnectorSource(ctx, model.S3Connection(), resource, model.SyntheticSelector{Dataset: "events"}); err == nil {
		t.Fatal("accepted mismatched selector")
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
	kind := model.SyntheticConnection()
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
	if _, err := c.CreateGraph(ctx, "graph", specimen[model.GraphSpec](t)); connect.CodeOf(err) != connect.CodePermissionDenied {
		t.Fatal(err)
	}
	if _, err := c.PreviewSnapshotPreparation(ctx, "snap", specimen[model.SnapshotPreparationSpec](t)); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.ProbeSourceConnection(ctx, kind, &sdk.Resource{Namespace: "team", Name: "events", Uid: "uid"}); err == nil {
		t.Fatal("invalid discovery response")
	}
	if calls.Load() != 5 {
		t.Fatal("unexpected request replay")
	}
}
