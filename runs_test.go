package prokrust_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/prokrust-ai/prokrust-go"
)

func TestWorkflow(t *testing.T) {
	var sent, received, reads atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if r.Method != "POST" || r.Header.Get("Connect-Protocol-Version") != "1" ||
			r.Header.Get("Content-Type") != "application/json" || req["namespace"] != "team" ||
			r.Header.Get("Authorization") != fmt.Sprintf("Bearer rotated-%d", received.Add(1)) {
			t.Error("invalid request metadata")
		}
		w.Header().Set("Content-Type", "application/json")
		path := strings.TrimPrefix(r.URL.Path, "/prokrust.api.v1alpha1.")
		switch path {
		case "CatalogService/GetNamespaceSetup", "ProviderCatalogService/ListConnectorProviders", "TrainingService/ListTrainingRuns", "PredictionService/ListPredictionRuns":
			fmt.Fprint(w, `{}`)
		case "CatalogService/GetSnapshotPreparation", "CatalogService/GetPredictionQuery":
			fmt.Fprintf(w, `{"namespace":"team","name":"%s","uid":"input-uid"}`, req["name"])
		case "TrainingService/CreateTrainingRun":
			spec := req["spec"].(map[string]any)
			if spec["seed"] != "42" || spec["future"].([]any)[0] != nil || spec["future"].([]any)[1] != float64(9007199254740991) {
				t.Error("spec did not round-trip")
			}
			fmt.Fprint(w, `{"namespace":"team","name":"event-model","uid":"trained","generation":"2"}`)
		case "TrainingService/GetTrainingRun":
			fmt.Fprintf(w, `{"namespace":"team","name":"event-model","uid":"trained","generation":"2","status":{"observedGeneration":%d,"phase":"Succeeded"}}`, reads.Add(1))
		case "TrainingService/GetTrainingRunReport":
			if req["uid"] != "trained" {
				t.Error("missing training UID")
			}
			fmt.Fprint(w, `{"trainingRunUid":"trained","reportJson":"{\"count\":18446744073709551615}"}`)
		case "PredictionService/CreatePredictionRun", "PredictionService/GetPredictionRun":
			fmt.Fprint(w, `{"namespace":"team","name":"event-scores","uid":"scored","generation":"1","status":{"observedGeneration":1,"phase":"Succeeded"}}`)
		case "PredictionService/ListPredictionRunFiles":
			if req["uid"] != "scored" {
				t.Error("missing prediction UID")
			}
			fmt.Fprint(w, `{"manifestDigest":"sha256:fixture","files":[{"index":0,"sizeBytes":"18446744073709551615"}]}`)
		case "PredictionService/PreviewPredictionRun":
			if req["uid"] != "scored" || req["manifestDigest"] != "sha256:fixture" || req["rowLimit"] != float64(5) {
				t.Error("invalid preview")
			}
			fmt.Fprint(w, `{"manifestDigest":"sha256:fixture","file":{"index":0},"totalRows":"128","nextRowOffset":"5","hasMore":true,"columns":[{"name":"entity_key"},{"name":"prediction"}],"rows":[{},{},{},{},{}]}`)
		default:
			t.Errorf("unexpected route %q", r.URL.Path)
			http.NotFound(w, r)
		}
	})
	c := testClient(t, handler, func(context.Context) (string, error) { return fmt.Sprintf("rotated-%d", sent.Add(1)), nil })
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	_, err := c.GetNamespaceSetup(ctx)
	check(err)
	_, err = c.ListConnectorProviders(ctx)
	check(err)
	_, err = c.GetPredictionQuery(ctx, "predict-reading")
	check(err)
	_, err = c.GetSnapshotPreparation(ctx, "event-data")
	check(err)
	_, err = c.Training.List(ctx, 10, "")
	check(err)
	_, err = c.Prediction.List(ctx, 10, "")
	check(err)
	run, err := c.Training.Create(ctx, "event-model", map[string]any{
		"seed": "42", "future": []any{nil, int64(9007199254740991)},
	})
	check(err)
	run, err = c.Training.Wait(ctx, run)
	check(err)
	if reads.Load() != 2 {
		t.Fatal("stale success accepted")
	}
	report, err := c.Training.Report(ctx, run)
	check(err)
	var got map[string]any
	check(report.Decode(&got))
	if got["count"] != json.Number("18446744073709551615") {
		t.Fatal("rounded JSON number")
	}
	pred, err := c.Prediction.Create(ctx, "event-scores", map[string]any{"population": "AllEligible"})
	check(err)
	pred, err = c.Prediction.Wait(ctx, pred)
	check(err)
	page, err := c.Prediction.Files(ctx, pred, 0, 1)
	check(err)
	if page.Files[0].SizeBytes != ^uint64(0) {
		t.Fatal("rounded file size")
	}
	preview, err := c.Prediction.Preview(ctx, pred, page.ManifestDigest, page.Files[0].Index, 0, 5)
	check(err)
	if preview.TotalRows != 128 || len(preview.Rows) != 5 || preview.Columns[0].Name != "entity_key" || preview.Columns[1].Name != "prediction" {
		t.Fatal("unexpected preview")
	}
}

func TestUnsafeSpec(t *testing.T) {
	c := testClient(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("spec reached server") }), fixedToken)
	for _, n := range []any{int64(-1 << 53), uint64(1 << 53), json.Number("18446744073709551615"), float64(1 << 53)} {
		_, err := c.Training.Create(t.Context(), "train", map[string]any{"nested": []any{map[string]any{"n": n}}})
		if !errors.Is(err, sdk.ErrUnsafeNumber) {
			t.Fatal(err)
		}
	}
}

func TestRunErrors(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    error
	}{
		{`"uid":"replacement"`, sdk.ErrIdentity},
		{`"uid":"a","deletionTimestamp":"2026-01-02T00:00:00Z"`, sdk.ErrDeleting},
		{`"uid":"a","status":{"phase":"Failed","observedGeneration":1}`, sdk.ErrRunFailed},
		{`"uid":"a","status":{"phase":"Cancelled","observedGeneration":1}`, sdk.ErrRunFailed},
	} {
		c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"namespace":"team","name":"run","generation":"1",%s}`, tc.payload)
		}), fixedToken)
		run := &sdk.Resource{Namespace: "team", Name: "run", Uid: "a"}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		got, err := c.Training.Wait(ctx, run)
		cancel()
		if !errors.Is(err, tc.want) || got.GetUid() != "a" {
			t.Fatalf("got %v, expected %v", err, tc.want)
		}
	}
}

func TestCreateCancellationAndWaitDeadline(t *testing.T) {
	var creates atomic.Int32
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.URL.Path, "/CreateTrainingRun") {
			creates.Add(1)
			cancel()
		} else if !strings.HasSuffix(r.URL.Path, "/GetTrainingRun") {
			t.Errorf("unexpected write or cancellation %s", r.URL.Path)
		}
		select {
		case <-r.Context().Done():
		case <-time.After(2 * time.Second):
			t.Error("client left request open")
		}
	}), fixedToken)
	_, err := c.Training.Create(ctx, "run", map[string]any{})
	if !errors.Is(err, context.Canceled) || creates.Load() != 1 || !strings.Contains(err.Error(), "team/run") {
		t.Fatal(err)
	}
	deadline, stop := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer stop()
	run, err := c.Training.Wait(deadline, &sdk.Resource{Namespace: "team", Name: "run", Uid: "known"})
	if !errors.Is(err, context.DeadlineExceeded) || run.GetUid() != "known" {
		t.Fatal(err)
	}
}

func TestArtifactGuards(t *testing.T) {
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/GetTrainingRunReport"):
			fmt.Fprint(w, `{"trainingRunUid":"other"}`)
		case strings.HasSuffix(r.URL.Path, "/ListPredictionRunFiles"):
			fmt.Fprint(w, `{"manifestDigest":"m","hasMore":true,"nextOffset":4}`)
		default:
			fmt.Fprint(w, `{"manifestDigest":"m","file":{"index":0},"hasMore":true,"nextRowOffset":"2"}`)
		}
	}), fixedToken)
	run := &sdk.Resource{Namespace: "team", Name: "run", Uid: "known"}
	_, err := c.Training.Report(t.Context(), run)
	if !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	_, err = c.Prediction.Files(t.Context(), run, 5, 0)
	if !errors.Is(err, sdk.ErrCursor) {
		t.Fatal(err)
	}
	_, err = c.Prediction.Preview(t.Context(), run, "other", 0, 0, 1)
	if !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	_, err = c.Prediction.Preview(t.Context(), run, "m", 0, 2, 1)
	if !errors.Is(err, sdk.ErrCursor) {
		t.Fatal(err)
	}
}
