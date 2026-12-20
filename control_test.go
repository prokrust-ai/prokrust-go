package prokrust_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"connectrpc.com/connect"
	sdk "github.com/prokrust-ai/prokrust-go"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/prokrust-ai/prokrust-go/model"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestControlResourceRoutes(t *testing.T) {
	for path, create := range map[string]func(*sdk.Client) (*sdk.Resource, error){
		"CatalogService/CreateArtifactStore": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateArtifactStore(t.Context(), specimen[model.ArtifactStoreSpec](t))
		},
		"CatalogService/CreateBallistaCluster": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateBallistaCluster(t.Context(), specimen[model.BallistaClusterSpec](t))
		},
		"CatalogService/CreateProkrustPolicy": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateProkrustPolicy(t.Context(), specimen[model.ProkrustPolicySpec](t))
		},
		"CatalogService/CreateTable": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateTable(t.Context(), "item", specimen[model.TableSpec](t))
		},
		"CatalogService/CreateGraph": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateGraph(t.Context(), "item", specimen[model.GraphSpec](t))
		},
		"CatalogService/CreatePredictionQuery": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreatePredictionQuery(t.Context(), "item", specimen[model.PredictionQuerySpec](t))
		},
		"CatalogService/CreateSnapshotPreparation": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateSnapshotPreparation(t.Context(), "item", specimen[model.SnapshotPreparationSpec](t))
		},
		"CatalogService/CreateTableSnapshot": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateTableSnapshot(t.Context(), "item", specimen[model.TableSnapshotSpec](t))
		},
		"CatalogService/CreateGraphSnapshot": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateGraphSnapshot(t.Context(), "item", specimen[model.GraphSnapshotSpec](t))
		},
		"CatalogService/CreateSnapshotBuild": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateSnapshotBuild(t.Context(), "item", specimen[model.SnapshotBuildSpec](t))
		},
		"TrainingService/CreateTrainingStudy": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateTrainingStudy(t.Context(), "item", specimen[model.TrainingStudySpec](t))
		},
		"PredictionService/CreateInferenceEndpoint": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.CreateInferenceEndpoint(t.Context(), "item", specimen[model.InferenceEndpointSpec](t))
		},
		"TrainingService/CreateTrainingRun": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.Training.Create(t.Context(), "item", specimen[model.TrainingRunSpec](t))
		},
		"PredictionService/CreatePredictionRun": func(c *sdk.Client) (*sdk.Resource, error) {
			return c.Prediction.Create(t.Context(), "item", specimen[model.PredictionRunSpec](t))
		},
	} {
		t.Run(path, func(t *testing.T) {
			_, kind, _ := strings.Cut(path, "/Create")
			name := "item"
			switch kind {
			case "ArtifactStore", "BallistaCluster", "ProkrustPolicy":
				name = "default"
			}
			want := current()
			want["name"] = name
			c := scriptedClient(t, exchange{path, payload{"namespace": "team", "name": name, "spec": expectedSpec(t, kind+"Spec")}, want, 0})
			if _, err := create(c); err != nil {
				t.Fatal(err)
			}
		})
	}
	for path, singleton := range map[string]func(*sdk.Client, context.Context) (*sdk.Resource, error){
		"CatalogService/GetArtifactStore":   (*sdk.Client).GetArtifactStore,
		"CatalogService/GetBallistaCluster": (*sdk.Client).GetBallistaCluster,
		"CatalogService/GetProkrustPolicy":  (*sdk.Client).GetProkrustPolicy,
	} {
		t.Run(path, func(t *testing.T) {
			want := current()
			want["name"] = "default"
			c := scriptedClient(t, exchange{path, payload{"namespace": "team", "name": "default"}, want, 0})
			if _, err := singleton(c, t.Context()); err != nil {
				t.Fatal(err)
			}
		})
	}
	for path, get := range map[string]func(*sdk.Client, context.Context, string) (*sdk.Resource, error){
		"CatalogService/GetTableSnapshot":        (*sdk.Client).GetTableSnapshot,
		"CatalogService/GetGraphSnapshot":        (*sdk.Client).GetGraphSnapshot,
		"CatalogService/GetSnapshotBuild":        (*sdk.Client).GetSnapshotBuild,
		"TrainingService/GetTrainingStudy":       (*sdk.Client).GetTrainingStudy,
		"PredictionService/GetInferenceEndpoint": (*sdk.Client).GetInferenceEndpoint,
		"TrainingService/GetModel":               (*sdk.Client).GetModel,
	} {
		t.Run(path, func(t *testing.T) {
			want := current()
			want["name"] = "item"
			c := scriptedClient(t, exchange{path, payload{"namespace": "team", "name": "item"}, want, 0})
			if _, err := get(c, t.Context(), "item"); err != nil {
				t.Fatal(err)
			}
		})
	}
	for path, list := range map[string]func(*sdk.Client, context.Context, int32, string) (*api.ListResourcesResponse, error){
		"CatalogService/ListTableSnapshots":        (*sdk.Client).ListTableSnapshots,
		"CatalogService/ListGraphSnapshots":        (*sdk.Client).ListGraphSnapshots,
		"CatalogService/ListSnapshotBuilds":        (*sdk.Client).ListSnapshotBuilds,
		"TrainingService/ListTrainingStudies":      (*sdk.Client).ListTrainingStudies,
		"PredictionService/ListInferenceEndpoints": (*sdk.Client).ListInferenceEndpoints,
		"CatalogService/ListGraphs":                (*sdk.Client).ListGraphs,
		"CatalogService/ListPredictionQueries":     (*sdk.Client).ListPredictionQueries,
		"CatalogService/ListSnapshotPreparations":  (*sdk.Client).ListSnapshotPreparations,
		"TrainingService/ListModels":               (*sdk.Client).ListModels,
	} {
		t.Run(path, func(t *testing.T) {
			c := scriptedClient(t, exchange{path, payload{"namespace": "team", "pageSize": float64(2), "pageToken": "opaque+"}, payload{"resources": []any{current()}, "nextPageToken": "later"}, 0})
			page, err := list(c, t.Context(), 2, "opaque+")
			if err != nil || page.NextPageToken != "later" || page.Resources[0].Uid != "u" {
				t.Fatal(page, err)
			}
		})
	}
}

func TestControlPagesAndWriteFailure(t *testing.T) {
	foreign := current()
	foreign["namespace"] = "other"
	c := scriptedClient(t,
		exchange{"CatalogService/ListGraphs", payload{"namespace": "team", "pageToken": "old"}, payload{"nextPageToken": "old"}, 0},
		exchange{"TrainingService/ListModels", payload{"namespace": "team"}, payload{"resources": []any{foreign}}, 0},
		exchange{"CatalogService/CreateTableSnapshot", payload{"namespace": "team", "name": "item", "spec": expectedSpec(t, "TableSnapshotSpec")}, payload{"code": "unavailable"}, 503})
	if _, err := c.ListGraphs(t.Context(), 0, "old"); !errors.Is(err, sdk.ErrCursor) {
		t.Fatal(err)
	}
	if _, err := c.ListModels(t.Context(), 0, ""); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.ListInferenceEndpoints(t.Context(), 501, ""); err == nil {
		t.Error("accepted oversized page")
	}
	if _, err := c.CreateTableSnapshot(t.Context(), "item", specimen[model.TableSnapshotSpec](t)); connect.CodeOf(err) != connect.CodeUnavailable {
		t.Fatal(err)
	}
}

func TestControlSnapshotReads(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	fileDigest := "sha256:" + strings.Repeat("b", 64)
	ref := identity()
	ref["kind"] = "TableSnapshot"
	file := &sdk.ArtifactFile{Index: 1, Filename: "part", Digest: fileDigest}
	preview := identity()
	preview["manifestDigest"] = digest
	preview["fileIndex"] = float64(1)
	preview["rowOffset"] = "2"
	preview["rowLimit"] = float64(1)
	preview["maxBytes"] = float64(4096)
	profile := payload{"scope": "FullSnapshot", "snapshotRef": ref, "manifestDigest": digest, "rowCount": "0"}
	failed := payload{"reportDigest": fileDigest, "reportJson": "{}", "truncated": true, "totalReports": 1}
	c := scriptedClient(t,
		exchange{"CatalogService/ListSnapshotHistory", payload{"namespace": "team", "snapshotKind": "TableSnapshot", "parentName": "sales"}, payload{"totalCount": 5}, 0},
		exchange{"CatalogService/ListSnapshotHistory", payload{"namespace": "team", "snapshotKind": "GraphSnapshot", "orphanedOnly": true, "pageSize": float64(1), "pageToken": "abc"}, payload{"resources": []any{current()}, "totalCount": 2}, 0},
		exchange{"CatalogService/GetTableSnapshotProfile", identity(), profile, 0},
		exchange{"CatalogService/GetTableSnapshotConversionReport", identity(), failed, 0},
		exchange{"CatalogService/PreviewTableSnapshot", preview, payload{"manifestDigest": digest, "file": payload{"index": 1, "filename": "part", "digest": fileDigest}, "rows": []any{payload{}}, "nextRowOffset": "3", "hasMore": true}, 0},
		exchange{"CatalogService/PreviewTableSnapshot", preview, payload{"manifestDigest": digest, "file": payload{"index": 1, "filename": "other", "digest": fileDigest}}, 0},
		exchange{"CatalogService/GetTableSnapshotProfile", identity(), payload{"scope": "FullSnapshot", "snapshotRef": identity(), "manifestDigest": digest}, 0},
	)
	ctx := t.Context()
	if got, err := c.ListSnapshotHistory(ctx, sdk.SnapshotHistory{Kind: "TableSnapshot", ParentName: "sales"}); err != nil || got.TotalCount != 5 {
		t.Fatal(got, err)
	}
	if got, err := c.ListSnapshotHistory(ctx, sdk.SnapshotHistory{Kind: "GraphSnapshot", OrphanedOnly: true, Size: 1, Token: "abc"}); err != nil || got.Resources[0].Uid != "u" {
		t.Fatal(got, err)
	}
	if _, err := c.ListSnapshotHistory(ctx, sdk.SnapshotHistory{Kind: "GraphSnapshot", ParentName: "sales", OrphanedOnly: true}); err == nil {
		t.Fatal("conflicting filters")
	}
	if got, err := c.GetTableSnapshotProfile(ctx, subject()); err != nil || got.RowCount == nil || got.NullCount != nil {
		t.Fatal(got, err)
	}
	if got, err := c.GetTableSnapshotConversionReport(ctx, subject(), "", 0); err != nil || !got.Truncated {
		t.Fatal(got, err)
	}
	opts := sdk.PreviewOptions{RowOffset: 2, RowLimit: 1, MaxBytes: 4096}
	if got, err := c.PreviewTableSnapshot(ctx, subject(), digest, file, opts); err != nil || got.NextRowOffset != 3 {
		t.Fatal(got, err)
	}
	if _, err := c.PreviewTableSnapshot(ctx, subject(), digest, file, opts); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.GetTableSnapshotProfile(ctx, subject()); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
}

func TestControlActivity(t *testing.T) {
	root := identity()
	root["kind"] = "TrainingRun"
	wf := payload{"namespace": "team", "kind": "Workflow", "name": "flow", "uid": "wf-id"}
	owner := payload{"ownerRef": root}
	pinned := payload{"ownerRef": root, "workflowRef": wf, "pageToken": "more"}
	c := scriptedClient(t,
		exchange{"CatalogService/ListActivities", payload{"namespace": "team", "kinds": []any{"TrainingRun"}, "states": []any{"Running"}}, payload{"roots": []any{payload{"resourceRef": root}, payload{"unavailableReason": "Forbidden"}}, "revision": "rev"}, 0},
		exchange{"CatalogService/GetActivity", payload{"rootRef": root, "pageSize": float64(2)}, payload{"nodes": []any{payload{"id": "planned"}, payload{"resourceRef": root}}, "incomplete": true}, 0},
		exchange{"CatalogService/GetActivityExecution", owner, payload{"workflowRef": wf, "nextPageToken": "more"}, 0},
		exchange{"CatalogService/GetActivityExecution", pinned, payload{"unavailableReason": "Forbidden"}, 0},
		exchange{"CatalogService/GetActivityExecution", pinned, payload{"workflowRef": payload{"namespace": "team", "kind": "Workflow", "name": "flow", "uid": "new"}}, 0},
	)
	ctx := t.Context()
	list, err := c.ListActivities(ctx, []string{"TrainingRun"}, []string{"Running"}, sdk.ActivityPage{})
	if err != nil || list.Roots[1].UnavailableReason != "Forbidden" {
		t.Fatal(list, err)
	}
	ref := list.Roots[0].ResourceRef
	if graph, err := c.GetActivity(ctx, ref, sdk.ActivityPage{Size: 2}); err != nil || !graph.Incomplete {
		t.Fatal(graph, err)
	}
	exec, err := c.GetActivityExecution(ctx, ref, nil, sdk.ActivityPage{})
	if err != nil {
		t.Fatal(err)
	}
	page := sdk.ActivityPage{Token: exec.NextPageToken}
	if got, err := c.GetActivityExecution(ctx, ref, exec.WorkflowRef, page); err != nil || got.UnavailableReason != "Forbidden" {
		t.Fatal(got, err)
	}
	if _, err := c.GetActivityExecution(ctx, ref, exec.WorkflowRef, page); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	ref.Namespace = "other"
	if _, err := c.GetActivity(ctx, ref, page); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
}

func TestControlLicenseScope(t *testing.T) {
	const ns = "LICENSE_REPORT_SCOPE_NAMESPACE"
	const global = "LICENSE_REPORT_SCOPE_INSTALLATION"
	status := payload{"scope": ns, "namespace": "team", "snapshotId": "frame"}
	list := payload{"scope": ns, "namespace": "team", "expectedSnapshotId": "frame", "pageSize": float64(2), "pageToken": "next"}
	c := scriptedClient(t,
		exchange{"LicensingService/GetLicenseStatus", payload{"scope": ns, "namespace": "team"}, payload{"status": status}, 0},
		exchange{"LicensingService/ListLicenseWorkloads", list, payload{"scope": ns, "namespace": "team", "snapshotId": "frame", "workloads": []any{payload{"namespace": "team", "kind": "TrainingRun", "name": "run", "uid": "r"}}}, 0},
		exchange{"LicensingService/ListLicenseWorkloads", list, payload{"scope": ns, "namespace": "team", "snapshotId": "changed"}, 0},
		exchange{"LicensingService/GetLicenseStatus", payload{"scope": global}, payload{"status": payload{"scope": global, "snapshotId": "all"}}, 0},
		exchange{"LicensingService/GetLicenseActivation", payload{}, payload{"uid": "activation", "resourceVersion": "rv", "ready": true}, 0},
		exchange{"LicensingService/GetLicenseStatus", payload{"scope": global}, payload{"status": status}, 0},
	)
	ctx := t.Context()
	s, err := c.GetLicenseStatus(ctx, sdk.NamespaceScope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListLicenseWorkloads(ctx, sdk.NamespaceScope, s.SnapshotId, 2, "next"); err != nil {
		t.Fatal(err)
	}
	if _, err := c.ListLicenseWorkloads(ctx, sdk.NamespaceScope, s.SnapshotId, 2, "next"); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	if _, err := c.GetLicenseStatus(ctx, sdk.InstallationScope); err != nil {
		t.Fatal(err)
	}
	if _, err := c.GetLicenseActivation(ctx, sdk.NamespaceScope); err == nil {
		t.Fatal("namespace activation")
	}
	if _, err := c.GetLicenseStatus(ctx, 0); err == nil {
		t.Fatal("unspecified scope")
	}
	if got, err := c.GetLicenseActivation(ctx, sdk.InstallationScope); err != nil || !got.Ready {
		t.Fatal(err)
	}
	if _, err := c.GetLicenseStatus(ctx, sdk.InstallationScope); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
}

func TestControlDiagnostics(t *testing.T) {
	scope := identity()
	scope["resourceKind"] = "Model"
	scope["attemptUid"] = "att"
	summary := payload{"scope": scope, "ifRevision": "0", "ifStateToken": "token"}
	metric := payload{"scope": scope, "axis": "step", "metricKeys": []any{"loss"}, "from": "0", "to": "5", "maxPoints": float64(4), "cursor": "opaque+"}
	events := payload{"scope": scope, "limit": float64(1), "cursor": "same"}
	export := payload{"scope": scope, "cursor": "next"}
	c := scriptedClient(t,
		exchange{"TrainingService/GetModelReport", identity(), payload{"trainingRunUid": "producer", "reportJson": "{}"}, 0},
		exchange{"TrainingService/GetModelReport", identity(), payload{"trainingRunUid": "other", "reportJson": "{}"}, 0},
		exchange{"TrainingService/GetTrainingDiagnosticsSummary", summary, payload{"resourceUid": "u", "trainingRunUid": "producer", "attemptUid": "att", "notModified": true, "stateToken": "token"}, 0},
		exchange{"TrainingService/GetTrainingMetricSeries", metric, payload{"resourceUid": "u", "attemptUid": "att", "resync": true}, 0},
		exchange{"TrainingService/GetTrainingDiagnosticEvents", events, payload{"resourceUid": "u", "attemptUid": "att", "cursor": "same"}, 0},
		exchange{"TrainingService/ExportTrainingDiagnostics", export, payload{"resourceUid": "u", "attemptUid": "att", "jsonl": "{}\n", "revision": "9007199254740993"}, 0},
		exchange{"TrainingService/ExportTrainingDiagnostics", export, payload{"resourceUid": "u", "attemptUid": "att", "hasMore": true, "cursor": "next"}, 0},
		exchange{"TrainingService/GetTrainingDiagnosticEvents", events, payload{"resourceUid": "u", "attemptUid": "other"}, 0},
	)
	model := subject()
	model.Spec, _ = structpb.NewStruct(payload{"trainingRunRef": payload{"uid": "producer"}})
	ctx := t.Context()
	if got, err := c.GetModelReport(ctx, model); err != nil || got.TrainingRunUID != "producer" {
		t.Fatal(got, err)
	}
	if _, err := c.GetModelReport(ctx, model); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	target := sdk.DiagnosticTarget{Kind: "Model", Resource: model, AttemptUID: "att"}
	if got, err := c.GetTrainingDiagnosticsSummary(ctx, target, &sdk.SummaryCondition{StateToken: "token"}); err != nil || !got.NotModified {
		t.Fatal(got, err)
	}
	start, end := uint64(0), uint64(5)
	query := sdk.MetricQuery{Keys: []string{"loss"}, Axis: "step", From: &start, To: &end, MaxPoints: 4, Cursor: "opaque+"}
	if got, err := c.GetTrainingMetricSeries(ctx, target, query); err != nil || !got.Resync {
		t.Fatal(got, err)
	}
	if got, err := c.GetTrainingDiagnosticEvents(ctx, target, 1, "same"); err != nil || got.Cursor != "same" {
		t.Fatal(got, err)
	}
	if got, err := c.ExportTrainingDiagnostics(ctx, target, "next"); err != nil || got.Jsonl != "{}\n" || got.Revision != 9007199254740993 {
		t.Fatal(got, err)
	}
	if _, err := c.ExportTrainingDiagnostics(ctx, target, "next"); !errors.Is(err, sdk.ErrCursor) {
		t.Fatal(err)
	}
	if _, err := c.GetTrainingDiagnosticEvents(ctx, target, 1, "same"); !errors.Is(err, sdk.ErrIdentity) {
		t.Fatal(err)
	}
	query.MaxPoints = 3
	if _, err := c.GetTrainingMetricSeries(ctx, target, query); err == nil {
		t.Fatal("invalid bounds")
	}
	target.AttemptUID = ""
	if _, err := c.ExportTrainingDiagnostics(ctx, target, ""); err == nil {
		t.Fatal("missing attempt")
	}
}
