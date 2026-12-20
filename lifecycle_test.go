package prokrust_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"connectrpc.com/connect"
	sdk "github.com/prokrust-ai/prokrust-go"
	"github.com/prokrust-ai/prokrust-go/model"
)

type payload = map[string]any

func subject() *sdk.Resource {
	return &sdk.Resource{Namespace: "team", Name: "item", Uid: "u", ResourceVersion: "001:rv/+=="}
}
func identity() payload { return payload{"namespace": "team", "name": "item", "uid": "u"} }
func current() payload {
	r := identity()
	r["resourceVersion"] = subject().ResourceVersion
	return r
}
func changed() payload {
	r := identity()
	r["resourceVersion"] = "reviewed/rv"
	return r
}
func accepted() payload { return payload{"deletionRequested": true, "resource": changed()} }

type exchange struct {
	path              string
	request, response payload
	status            int
}

func scriptedClient(t *testing.T, expected ...exchange) *sdk.Client {
	t.Helper()
	var calls atomic.Int32
	t.Cleanup(func() {
		if n := int(calls.Load()); n != len(expected) {
			t.Errorf("got %d requests, expected %d", n, len(expected))
		}
	})
	return testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := int(calls.Add(1)) - 1
		if index >= len(expected) {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		e := expected[index]
		var got payload
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Error(err)
		}
		if r.URL.Path != "/prokrust.api.v1alpha1."+e.path || r.Header.Get("Authorization") != "Bearer "+fakeToken || !reflect.DeepEqual(got, e.request) {
			t.Errorf("got %s %v, want %s %v with KSA", r.URL.Path, got, e.path, e.request)
		}
		w.Header().Set("Content-Type", "application/json")
		if e.status != 0 {
			w.WriteHeader(e.status)
		}
		if err := json.NewEncoder(w).Encode(e.response); err != nil {
			t.Error(err)
		}
	}), fixedToken)
}

func TestLifecycleUpdates(t *testing.T) {
	for path, update := range map[string]func(*sdk.Client) (*sdk.Resource, error){
		"CatalogService/UpdateTable": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdateTable(t.Context(), subject(), specimen[model.TableSpec](t))
		},
		"CatalogService/UpdateGraph": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdateGraph(t.Context(), subject(), specimen[model.GraphSpec](t))
		},
		"CatalogService/UpdatePredictionQuery": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdatePredictionQuery(t.Context(), subject(), specimen[model.PredictionQuerySpec](t))
		},
		"CatalogService/UpdateBallistaCluster": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdateBallistaCluster(t.Context(), subject(), specimen[model.BallistaClusterSpec](t))
		},
		"CatalogService/UpdateProkrustPolicy": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdateProkrustPolicy(t.Context(), subject(), specimen[model.ProkrustPolicySpec](t))
		},
		"PredictionService/UpdateInferenceEndpoint": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.UpdateInferenceEndpoint(t.Context(), subject(), specimen[model.InferenceEndpointSpec](t))
		},
	} {
		t.Run(path, func(t *testing.T) {
			_, kind, _ := strings.Cut(path, "/Update")
			req := current()
			req["spec"] = expectedSpec(t, kind+"Spec")
			c := scriptedClient(t, exchange{path, req, changed(), 0})
			got, err := update(c)
			if err != nil || got.ResourceVersion != "reviewed/rv" {
				t.Fatal(got, err)
			}
		})
	}
}
func TestLifecycleCancel(t *testing.T) {
	for path, cancel := range map[string]func(*sdk.Client, context.Context, *sdk.Resource) (*sdk.Resource, error){
		"CatalogService/CancelTableSnapshot":       (*sdk.Client).CancelTableSnapshot,
		"CatalogService/CancelGraphSnapshot":       (*sdk.Client).CancelGraphSnapshot,
		"CatalogService/CancelSnapshotPreparation": (*sdk.Client).CancelSnapshotPreparation,
		"TrainingService/CancelTrainingRun":        (*sdk.Client).CancelTrainingRun,
		"TrainingService/CancelTrainingStudy":      (*sdk.Client).CancelTrainingStudy,
		"PredictionService/CancelPredictionRun":    (*sdk.Client).CancelPredictionRun,
	} {
		t.Run(path, func(t *testing.T) {
			c := scriptedClient(t, exchange{path, current(), changed(), 0})
			if _, err := cancel(c, t.Context(), subject()); err != nil {
				t.Fatal(err)
			}
		})
	}
}
func TestLifecycleOrdinaryDelete(t *testing.T) {
	for path, remove := range map[string]func(*sdk.Client, context.Context, *sdk.Resource) (*sdk.DeleteResourceResponse, error){
		"CatalogService/DeleteTable":                (*sdk.Client).DeleteTable,
		"CatalogService/DeleteGraph":                (*sdk.Client).DeleteGraph,
		"CatalogService/DeleteTableSnapshot":        (*sdk.Client).DeleteTableSnapshot,
		"CatalogService/DeleteGraphSnapshot":        (*sdk.Client).DeleteGraphSnapshot,
		"CatalogService/DeleteSnapshotBuild":        (*sdk.Client).DeleteSnapshotBuild,
		"CatalogService/DeleteSnapshotPreparation":  (*sdk.Client).DeleteSnapshotPreparation,
		"CatalogService/DeletePredictionQuery":      (*sdk.Client).DeletePredictionQuery,
		"CatalogService/DeleteBallistaCluster":      (*sdk.Client).DeleteBallistaCluster,
		"CatalogService/DeleteProkrustPolicy":       (*sdk.Client).DeleteProkrustPolicy,
		"CatalogService/DeleteArtifactStore":        (*sdk.Client).DeleteArtifactStore,
		"TrainingService/DeleteTrainingRun":         (*sdk.Client).DeleteTrainingRun,
		"TrainingService/DeleteTrainingStudy":       (*sdk.Client).DeleteTrainingStudy,
		"TrainingService/DeleteModel":               (*sdk.Client).DeleteModel,
		"PredictionService/DeletePredictionRun":     (*sdk.Client).DeletePredictionRun,
		"PredictionService/DeleteInferenceEndpoint": (*sdk.Client).DeleteInferenceEndpoint,
	} {
		t.Run(path, func(t *testing.T) {
			c := scriptedClient(t, exchange{path, current(), payload{"resource": current(), "deletionRequested": true}, 0})
			if _, err := remove(c, t.Context(), subject()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLifecycleTitleDispositionConnection(t *testing.T) {
	req := current()
	req["kind"] = "Table"
	req["title"] = ""
	conn := current()
	conn["type"] = payload{"kind": "SyntheticConnection", "apiVersion": "sources.prokrust.ai/v1beta1"}
	c := scriptedClient(t,
		exchange{"CatalogService/SetResourceTitle", req, changed(), 0},
		exchange{"CatalogService/CancelSnapshotBuild", current(), payload{"resource": changed(), "disposition": "CANCELLATION_DISPOSITION_TOO_LATE"}, 0},
		exchange{"ProviderCatalogService/DeleteSourceConnection", conn, payload{"deletionRequested": true}, 0},
	)
	if _, err := c.SetResourceTitle(t.Context(), "Table", subject(), ""); err != nil {
		t.Fatal(err)
	}
	if got, err := c.CancelSnapshotBuild(t.Context(), subject()); err != nil || got.Disposition != sdk.TooLate {
		t.Fatal(got, err)
	}
	kind := &sdk.ConnectionType{Kind: "SyntheticConnection", ApiVersion: "sources.prokrust.ai/v1beta1"}
	if _, err := c.DeleteSourceConnection(t.Context(), kind, subject()); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycleRetries(t *testing.T) {
	const id = "retry-123"
	resources := payload{"requests": payload{"cpu": "2"}}
	snapshot := identity()
	snapshot["kind"] = "TableSnapshot"
	snapshot["requestId"] = id
	snapshot["resources"] = resources
	snapshot["placementTemplateRef"] = payload{"name": "standard-cpu"}
	build := changed()
	build["name"] = "build-1"
	build["uid"] = "build-uid"
	ref := payload{"kind": "TableSnapshot", "name": "item", "uid": "u"}
	build["spec"] = payload{"request": payload{"snapshotRef": ref, "requestId": id}}
	bad := maps.Clone(build)
	bad["spec"] = payload{"request": payload{"snapshotRef": ref, "requestId": "other-123"}}
	prep := current()
	prep["commandId"] = id
	prep["sequence"] = "2"
	prep["failedBuildRefs"] = []any{payload{"name": "build-1", "uid": "build-uid", "ordinal": float64(1)}}
	prep["resourceOverrides"] = payload{"$graph": resources}
	c := scriptedClient(t,
		exchange{"CatalogService/RetrySnapshot", snapshot, build, 0},
		exchange{"CatalogService/RetrySnapshot", snapshot, bad, 0},
		exchange{"CatalogService/RetrySnapshotPreparation", prep, changed(), 0})
	r := subject()
	r.ResourceVersion = ""
	overrides := model.RetryResources{Requests: map[string]string{"cpu": "2"}}
	opts := sdk.SnapshotRetryOptions{Resources: &overrides, PlacementTemplate: "standard-cpu"}
	if got, err := c.RetrySnapshot(t.Context(), "TableSnapshot", r, id, opts); err != nil || got.Uid != "build-uid" {
		t.Fatal(got, err)
	}
	if _, err := c.RetrySnapshot(t.Context(), "TableSnapshot", r, id, opts); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	cmd := sdk.PreparationRetry{CommandID: id, Sequence: 2, FailedBuildRefs: []*sdk.BuildAttemptReference{{Name: "build-1", Uid: "build-uid", Ordinal: 1}}, ResourceOverrides: map[string]model.RetryResources{"$graph": overrides}}
	if _, err := c.RetrySnapshotPreparation(t.Context(), subject(), cmd); err != nil {
		t.Fatal(err)
	}
}

func TestLifecyclePreconditions(t *testing.T) {
	c := scriptedClient(t)
	for _, key := range []string{"uid", "namespace", "name", "version"} {
		r := subject()
		switch key {
		case "uid":
			r.Uid = ""
		case "namespace":
			r.Namespace = "elsewhere"
		case "name":
			r.Name = " "
		case "version":
			r.ResourceVersion = ""
		}
		if _, err := c.CancelTrainingRun(t.Context(), r); !errors.Is(err, sdk.ErrIdentity) {
			t.Fatal(key, err)
		}
		if _, err := c.DeleteTable(t.Context(), r); !errors.Is(err, sdk.ErrIdentity) {
			t.Fatal(key, err)
		}
	}
	if _, err := c.UpdateTable(t.Context(), subject(), model.TableSpec{}); err == nil {
		t.Fatal("empty table")
	}
	if _, err := c.UpdateGraph(t.Context(), subject(), model.GraphSpec{}); err == nil {
		t.Fatal("empty graph")
	}
	for _, title := range []string{"a\nb", strings.Repeat("x", 121)} {
		if _, err := c.SetResourceTitle(t.Context(), "Table", subject(), title); err == nil {
			t.Fatal("invalid title")
		}
	}
	if _, err := c.RetrySnapshot(t.Context(), "GraphSnapshot", subject(), "BAD-ID", sdk.SnapshotRetryOptions{}); err == nil {
		t.Fatal("bad request ID")
	}
	ref := &sdk.BuildAttemptReference{Name: "build", Uid: "id", Ordinal: 1}
	for _, cmd := range []sdk.PreparationRetry{
		{CommandID: "retry-123", Sequence: 1, FailedBuildRefs: []*sdk.BuildAttemptReference{ref, ref}},
		{CommandID: "retry-123", Sequence: 1 << 53, FailedBuildRefs: []*sdk.BuildAttemptReference{ref}},
		{CommandID: "retry-123", Sequence: 1},
	} {
		if _, err := c.RetrySnapshotPreparation(t.Context(), subject(), cmd); err == nil {
			t.Fatal("invalid retry")
		}
	}
}

func TestLifecycleFailures(t *testing.T) {
	replaced := changed()
	replaced["uid"] = "other"
	c := scriptedClient(t,
		exchange{"TrainingService/CancelTrainingRun", current(), payload{"code": "aborted", "message": "stale"}, 409},
		exchange{"TrainingService/CancelTrainingRun", current(), replaced, 0},
		exchange{"CatalogService/DeleteTable", current(), payload{"resource": current()}, 0},
		exchange{"CatalogService/DeleteTable", current(), accepted(), 0},
		exchange{"CatalogService/CancelSnapshotBuild", current(), payload{"resource": changed()}, 0},
	)
	if _, err := c.CancelTrainingRun(t.Context(), subject()); connect.CodeOf(err) != connect.CodeAborted {
		t.Fatal(err)
	}
	if _, err := c.CancelTrainingRun(t.Context(), subject()); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.DeleteTable(t.Context(), subject()); err == nil {
		t.Fatal("no acknowledgement")
	}
	if _, err := c.DeleteTable(t.Context(), subject()); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal("unexpected deletion version", err)
	}
	if _, err := c.CancelSnapshotBuild(t.Context(), subject()); err == nil {
		t.Fatal("no disposition")
	}
}

func reviewExchange(kind, field string, children []any) exchange {
	req := identity()
	req["kind"] = kind
	details := payload{"resource": changed(), "allowed": kind == "TrainingStudy", "permissionsKnown": true, field: payload{"permissionsKnown": true, "allowed": true, "children": children}}
	return exchange{"CatalogService/ReviewDeletion", req, details, 0}
}

func TestLifecycleReviewedRemoval(t *testing.T) {
	for _, study := range []bool{false, true} {
		kind, field, path := "PredictionQuery", "queryCascade", "CatalogService/DeletePredictionQuery"
		children := []any{payload{"kind": "TrainingRun", "name": "trial", "uid": "trial-uid"}}
		if study {
			kind, field, path = "TrainingStudy", "studyChildren", "TrainingService/DeleteTrainingStudy"
		} else {
			children = append(children, payload{"kind": "TrainingStudy", "name": "study", "uid": "study-uid"})
		}
		t.Run(kind, func(t *testing.T) {
			const id = "intent-123"
			req := changed()
			req[field] = payload{"requestId": id, "children": children}
			c := scriptedClient(t, reviewExchange(kind, field, children),
				exchange{path, req, payload{"code": "unavailable"}, 503},
				exchange{path, req, accepted(), 0})
			review, err := c.ReviewDeletion(t.Context(), kind, subject())
			if err != nil {
				t.Fatal(err)
			}
			remove := c.DeletePredictionQueryCascade
			if study {
				remove = c.DeleteTrainingStudyWithChildren
			}
			if _, err := remove(t.Context(), review, id); connect.CodeOf(err) != connect.CodeUnavailable {
				t.Fatal(err)
			}
			if _, err := remove(t.Context(), review, "different-id"); err == nil {
				t.Error("changed intent ID")
			}
			if _, err := remove(t.Context(), review, id); err != nil {
				t.Fatal(err)
			}
			if study {
				review.StudyChildren.Children[0].Uid = "other"
			} else {
				review.QueryCascade.Children = review.QueryCascade.Children[:1]
			}
			if _, err := remove(t.Context(), review, id); err == nil {
				t.Fatal("edited review")
			}
		})
	}
}

func TestLifecycleBlockedCascades(t *testing.T) {
	child := payload{"kind": "Model", "name": "a", "uid": "id"}
	for name, change := range map[string]func(payload, payload){
		"managed":          func(r, q payload) { r["managed"] = true },
		"unknown":          func(r, q payload) { r["permissionsKnown"] = false },
		"allowed":          func(r, q payload) { q["allowed"] = false },
		"children unknown": func(r, q payload) { q["permissionsKnown"] = false },
		"blocked":          func(r, q payload) { q["blockers"] = []any{child} },
		"empty":            func(r, q payload) { q["children"] = []any{} },
		"duplicate uid": func(r, q payload) {
			q["children"] = []any{child, payload{"kind": "TrainingRun", "name": "b", "uid": "id"}}
		},
		"duplicate target": func(r, q payload) {
			q["children"] = []any{child, payload{"kind": "Model", "name": "a", "uid": "other"}}
		},
		"wrong kind": func(r, q payload) { q["children"] = []any{payload{"kind": "Table", "name": "a", "uid": "id"}} },
		"oversized": func(r, q payload) {
			children := make([]any, 513)
			for i := range children {
				children[i] = payload{"kind": "Model", "name": strconv.Itoa(i), "uid": strconv.Itoa(i)}
			}
			q["children"] = children
		},
	} {
		t.Run(name, func(t *testing.T) {
			e := reviewExchange("PredictionQuery", "queryCascade", []any{child})
			change(e.response, e.response["queryCascade"].(payload))
			c := scriptedClient(t, e)
			review, err := c.ReviewDeletion(t.Context(), "PredictionQuery", subject())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c.DeletePredictionQueryCascade(t.Context(), review, "intent-123"); err == nil {
				t.Error("accepted invalid cascade")
			}
		})
	}
}

func TestLifecycleStudyGuards(t *testing.T) {
	run := payload{"kind": "TrainingRun", "name": "run", "uid": "id"}
	oversized := make([]any, 17)
	for i := range oversized {
		oversized[i] = payload{"kind": "TrainingRun", "name": strconv.Itoa(i), "uid": strconv.Itoa(i)}
	}
	for _, children := range [][]any{oversized, {payload{"kind": "Model", "name": "fit", "uid": "id"}}, {run}} {
		e := reviewExchange("TrainingStudy", "studyChildren", children)
		if children[0].(payload)["name"] == "run" {
			e.response["allowed"] = false
		}
		c := scriptedClient(t, e)
		review, err := c.ReviewDeletion(t.Context(), "TrainingStudy", subject())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.DeleteTrainingStudyWithChildren(t.Context(), review, "intent-123"); err == nil {
			t.Error("accepted invalid study review")
		}
	}
	c := scriptedClient(t, reviewExchange("TrainingStudy", "studyChildren", []any{run}))
	review, err := c.ReviewDeletion(t.Context(), "TrainingStudy", subject())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeletePredictionQueryCascade(t.Context(), review, "intent-123"); err == nil {
		t.Error("accepted wrong kind")
	}
	if _, err := scriptedClient(t).DeleteTrainingStudyWithChildren(t.Context(), review, "intent-123"); err == nil {
		t.Error("accepted different client")
	}
}
