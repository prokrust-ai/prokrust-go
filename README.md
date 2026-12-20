# Prokrust for Go

Run training and batch prediction against a Prokrust installation. The Go client uses Connect over HTTPS with a configured workspace and explicit installation scope for administrator reports. Requires Go 1.26 or newer.

## Install

From your application's Go module, pin the stable release and check the selected version.

```sh
go get github.com/prokrust-ai/prokrust-go@v0.4.0
go list -m github.com/prokrust-ai/prokrust-go
```

**Breaking change in v0.3.0.** Replace `map[string]any` resource specs and raw connector configuration bytes with types from the `model` package. Use `model.Decode` to edit a returned spec. The [v0.2.0 examples](https://github.com/prokrust-ai/prokrust-go/tree/v0.2.0) cover the earlier API. Run the examples from the repository root.

## Read workspace tables

Supply the installation origin, a workspace namespace and a projected Kubernetes ServiceAccount token file. The account needs the corresponding Kubernetes RBAC permissions in that workspace.

```go
import prokrust "github.com/prokrust-ai/prokrust-go"

client, err := prokrust.New(prokrust.Config{
    Origin:    "https://prokrust.example.org",
    Namespace: "analytics",
    KSAToken:  prokrust.TokenFile("/var/run/secrets/kubernetes.io/serviceaccount/token"),
})
if err != nil {
    return err
}

for table, err := range client.Tables.All(ctx, 25) {
    if err != nil {
        return err
    }
    fmt.Println(table.Name, table.Uid)
}
```

The [complete table example](example_test.go) includes imports and a deadline. Reuse clients across goroutines. For another token source, supply a concurrency-safe `func(context.Context) (string, error)` that returns a short-lived ServiceAccount token for the installation's Kubernetes API server. The SDK reads it before every call, page and poll. Supply only the token, without a Bearer prefix. Kubernetes authenticates and authorizes it. The client has no browser login, cookie jar, kubeconfig discovery or redirect handling.

## Author resources with Go types

Import `"github.com/prokrust-ai/prokrust-go/model"`. Create, preview and update methods take the corresponding spec. The client validates nested fields and enums locally. Server admission still checks policies, references and cross-field rules.

Read a file from the [public UCI Online Retail dataset](https://github.com/prokrust-ai/datasets/tree/e78434217f72860a6c3c2ba698de0693d5b42c9a/uci-retail/v1). Ask your operator to enable GitHub v1.1.1. Use a new connection name in your workspace.

```go
connection, err := client.CreateSourceConnection(ctx, "uci-retail-github", model.GitHubConnectionSpec{
    Repository: "prokrust-ai/datasets",
    Commit: "e78434217f72860a6c3c2ba698de0693d5b42c9a",
    Files: []model.GitHubConnectionFile{{
        Path: "uci-retail/v1/customers.parquet",
        Bytes: 68691,
        Sha256: "67b73d2605c5737b04d4c9a78683004bfecd404265f89ac00ad5f82392a45201",
    }},
})
if err != nil { return err }
```

Wait for the connection to become usable. Check the runtime and artifact access conditions, then create a table.

```go
table, err := client.CreateTable(ctx, "customers", model.TableSpec{
    Source: model.TableSource{
        ConnectionName: connection.Name,
        Selector: model.GitHubSelector{Path: "uci-retail/v1/customers.parquet"},
    },
    Columns: []model.TableColumn{
        {Name: "id", PhysicalType: "Int64", SemanticType: "Id"},
        {Name: "created_at", PhysicalType: "TimestampNanosecondUtc", SemanticType: "Timestamp"},
        {Name: "country", PhysicalType: "Utf8", SemanticType: "Categorical", Feature: true},
    },
    PrimaryKey: "id", EventTime: model.Ptr("created_at"), FeatureTimePolicy: "RowEventTime",
})
if err != nil { return err }
spec, err := model.Decode[model.TableSpec](table)
if err != nil { return err }
fmt.Println(spec.PrimaryKey)
```

Use `model.Ptr(value)` to set an optional scalar explicitly, including zero or false. The SDK derives the provider and version from each concrete connection or selector. Use a Secret reference for a private repository. Keep credentials out of the spec.

## Prepare inputs from scratch

The [Synthetic example](examples/authoring/main.go) creates a connection, tables, graph, prediction query and snapshot preparation. Choose a disposable workspace with Synthetic enabled, artifact access and a ServiceAccount allowed to create and read these resources. The example uses compute and storage and leaves all resources in place. Start with unused names.

```sh
export PROKRUST_URL=https://prokrust.example.org
export PROKRUST_NAMESPACE=analytics
export PROKRUST_TOKEN_FILE=/var/run/secrets/kubernetes.io/serviceaccount/token
go run ./examples/authoring
```

The example discovers the connection type and default selector, creates `fixture` and waits for `RuntimeReady`, `ArtifactAccessReady` and `AcceptingNewScans`. It probes the connection, browses and inspects the Events source, then creates `events`, `reference`, `event-graph` and `predict-reading`. It previews and creates the `event-data` snapshot preparation. Preview is advisory and has no UID. Each wait checks the created UID and current generation. The overall deadline is 30 minutes. On interruption inspect existing resources by name and UID before attempting another create.

The SDK covers GitHub, Azure Data Lake Storage Gen2 (Adls), Databricks, PostgreSQL (Postgres), Amazon Redshift, Snowflake, Synthetic, S3, GCS, BigQuery, Iceberg and Paimon. For example, use `model.S3ConnectionSpec`, `model.S3Connection()` and `model.S3Selector` for S3. Check the enabled provider and advertised capabilities first. Additional providers require generating matching models. `ProbeSourceConnection` and `InspectConnectorSource` return the original connector ProtoJSON. `BrowseConnectorSources` returns selectable entries with decoded selectors, opaque `NextPageToken` bytes and the complete `ResponseJSON`.

## Train and preview predictions

The [runnable workflow](examples/workflow/main.go) assumes a prepared Synthetic workspace with a Ready `predict-reading` query and a Ready `event-data` snapshot preparation. It creates `event-model` and `event-scores`, consumes compute and storage, and leaves both runs in place. Use a disposable workspace where those names are free.

```sh
export PROKRUST_URL=https://prokrust.example.org
export PROKRUST_NAMESPACE=analytics
export PROKRUST_TOKEN_FILE=/var/run/secrets/kubernetes.io/serviceaccount/token
go run ./examples/workflow
```

The example prints both UIDs, reads the matching training report, and previews five rows from the first output file. For the 128-row Synthetic fixture expect `entity_key` and `prediction` columns. Scores and row order can vary.

| Operation | Methods |
| --- | --- |
| Discover workspace settings | `GetNamespaceSetup`, `ListConnectorProviders` |
| Manage input connections | `CreateSourceConnection`, `GetSourceConnection`, `ListSourceConnections` and lazy `AllSourceConnections` |
| Define tables and graph | `CreateTable`, `CreateGraph`, `GetGraph` |
| Define query and snapshot | `CreatePredictionQuery`, `PreviewSnapshotPreparation`, `CreateSnapshotPreparation` |
| Check inputs | `GetPredictionQuery`, `GetSnapshotPreparation`, `Tables.Get` |
| Read tables or runs | `Tables`, `Training` and `Prediction` each provide `List(ctx, size, token)` and lazy `All(ctx, size)` |
| Submit and monitor | `Training` and `Prediction` each provide `Create(ctx, name, spec)`, `Get(ctx, name)` and `Wait(ctx, run)` |
| Read artifacts | `Training.Report`, `Prediction.Files`, `Prediction.Preview` |

Pass a complete `model.TrainingRunSpec` or `model.PredictionRunSpec`. The training seed is a string. Protobuf Struct stores numbers as doubles, so integers outside ±9,007,199,254,740,991 are rejected. The report preserves its original `json.RawMessage`. Use `report.Decode(&dst)` to preserve untyped numbers as `json.Number`.

## Watch resources, read logs and verify files

The [read-only stream example](examples/streams/main.go) inspects one run. With the workspace variables above, set `PROKRUST_PREDICTION_RUN` to a successful run with retained logs and a published file up to 16 MiB. Run `go run ./examples/streams` to inspect the initial snapshot, count up to ten recent log lines and verify the first file without printing its contents.

Use `WatchTrainingRun(ctx, run)` with a resource from a previous read to enforce its UID. To start from a name, the first snapshot supplies the UID for all remaining events.

```go
for event, err := range client.WatchTableSnapshotByName(ctx, "events-snapshot") {
    if err != nil {
        return err
    }
    fmt.Println(event.Type, event.Resource.Uid)
}
```

Each watch also has a `ByName` variant. Watch methods exist for `TrainingRun`, `TrainingStudy`, `PredictionRun`, `InferenceEndpoint`, `TableSnapshot`, `GraphSnapshot` and `SnapshotBuild`. All except studies and endpoints support matching log methods. Pass a target from `ListTrainingRunLogTargets(ctx, run)` unchanged to `StreamTrainingRunLogs(ctx, run, target, 100, true)` for the last 100 lines and live updates. Zero starts at the beginning. The maximum tail is 10,000 lines.

The iterators open on first use and read a fresh KSA token. They allow 15 minutes per stream and 4 MiB per message. Use a shorter context deadline when needed. Breaking the loop closes the stream. Consume to the end to see late errors. Nothing reconnects automatically. Reopen a watch with the last resource to retain the UID and expect another snapshot. Reopening logs can repeat or skip lines.

For `DownloadTableSnapshotFile` or `DownloadPredictionRunFile`, pass the resource, manifest digest and file from the same `ListTableSnapshotFiles` or `Prediction.Files` page. Downloads buffer one file for up to five minutes. Both require matching file metadata, contiguous chunks no larger than 64 KiB, the declared size, SHA-256 and a clean end before returning bytes. Errors return no partial data.

### Errors and deadlines

- Unary requests default to 30 seconds. Wait polls every two seconds until your context deadline or, without one, for 15 minutes. A local timeout or cancellation leaves the server job running. Inspect the returned resource on failure. Wait checks the UID and ignores stale status from previous generations.
- Calls are single attempts. After an interrupted create, read the resource by name, check the intended spec and reconcile its UID before deciding whether to resubmit.
- Use `connect.CodeOf(err)` for RPC errors and `errors.Is` for context errors and SDK sentinel errors. Restart an expired listing explicitly on `prokrust.ErrStalePage`.
- For files and rows, pass the returned `NextOffset` or `NextRowOffset` while `HasMore` is true. Keep each file index together with its manifest digest. A non-advancing cursor returns `prokrust.ErrCursor`.

## Update, cancel and review deletion

Pass a current resource from a read or watch. To use an existing Kubernetes read, copy all four fields from the same object.

```go
target := &prokrust.Resource{
    Namespace: namespace, Name: name, Uid: uid, ResourceVersion: version,
}
updated, err := client.SetResourceTitle(ctx, "Model", target, "Forecast baseline")
if err != nil {
    return err
}
fmt.Println(updated.ResourceVersion)
```

Keep the opaque version string unchanged. On a conflict, read again, verify the UID and reconsider the change. Pass an explicit `""` to clear a title. Omitting a title change leaves it untouched. `UpdateTable`, `UpdateGraph`, `UpdatePredictionQuery`, `UpdateInferenceEndpoint`, `UpdateBallistaCluster` and `UpdateProkrustPolicy` replace the complete spec. Use `spec, err := model.Decode[model.TableSpec](current)` before editing and calling `client.UpdateTable(ctx, current, spec)`. Unknown fields fail decoding to prevent silent data loss.

Use `CancelTrainingRun(ctx, run)` to request server cancellation. The same pattern covers training studies, prediction runs, both snapshot kinds and snapshot preparations. For `CancelSnapshotBuild`, inspect `Disposition` for `CancellationRequested`, `AlreadyTerminal` or `TooLate`.

Set `PROKRUST_QUERY` to an existing name and run [the read-only example](examples/lifecycle) with `go run ./examples/lifecycle`. `ReviewDeletion(ctx, "PredictionQuery", query)` resolves a name and UID to a fresh version. Inspect the decision, finalizers, retention, blockers and every child before deciding.

- Ordinary `DeleteTrainingStudy` preserves child runs. `DeletePredictionQuery` requires no dependants. `DeleteSourceConnection` takes the registered connection type and the versioned connection. Acceptance can precede finalizer cleanup. Web API v0.41.0 blocks BallistaCluster and InferenceEndpoint deletion pending drain support.
- Only `DeleteTrainingStudyWithChildren(ctx, review, requestID)` and `DeletePredictionQueryCascade(ctx, review, requestID)` request child removal. Use the unchanged review on the same client. They require known permissions, explicit nested approval and the full inventory of 1–16 study runs or 1–512 query children. Query cascade permission is independent of ordinary `Allowed`. A changed inventory requires another review.

Calls never retry automatically. Preserve the same 8–64 character deletion request ID and review when recovering an uncertain outcome. For a new intent choose a fresh ID.

- `RetrySnapshot(ctx, "TableSnapshot", snapshot, requestID, prokrust.SnapshotRetryOptions{})` uses the snapshot UID and returns a SnapshotBuild. GraphSnapshot works too. Use 8–64 lowercase ASCII letters, digits or hyphens and preserve the ID, resources and placement for a replay.
- `RetrySnapshotPreparation(ctx, preparation, command)` takes a `prokrust.PreparationRetry`. Supply a stable 8–64 byte `CommandID`, `Sequence` equal to observedCommandSequence plus one, and exact `FailedBuildRefs` copied from failed steps' lastBuildRef (name, UID and ordinal). Key optional `ResourceOverrides` by selected table alias or `$graph`. Replay only the identical command.

## Inspect activities, snapshots and models

With the same workspace settings, run [the activity example](examples/activities) with `go run ./examples/activities` for a read-only summary of one graph. `ListActivities` accepts kind and display-state filters. Pass a root's exact `ResourceRef` to `GetActivity`. Planned steps and forbidden inventories can lack resource references. Check `Incomplete` and `UnavailableReason`. For `GetActivityExecution`, supply a SnapshotBuild, TrainingRun or PredictionRun reference and pin the returned `WorkflowRef` on later requests. Activity pages allow up to 200 nodes.

The top-level list methods return one page. For example, `client.ListTrainingStudies(ctx, 25, "")` starts a listing. Continue with `NextPageToken` until empty, keeping filters fixed. Never merge pages across an expired cursor. Resource pages allow up to 500 entries, default 100.

| Resources | Operations |
| --- | --- |
| TableSnapshot, GraphSnapshot, SnapshotBuild, TrainingStudy, InferenceEndpoint | Create, get and list. Pass the name and complete spec to create. |
| Model | `ListModels`, `GetModel` and `GetModelReport`. The report identifies its producing training run. |
| Graph, PredictionQuery, SnapshotPreparation | `ListGraphs`, `ListPredictionQueries`, `ListSnapshotPreparations` |
| ArtifactStore, BallistaCluster, ProkrustPolicy | Get and create use the fixed name `default`. For example, `GetArtifactStore(ctx)` and `CreateArtifactStore(ctx, spec)`. |

For history, use `ListSnapshotHistory(ctx, prokrust.SnapshotHistory{Kind: "TableSnapshot", ParentName: "events"})` for counts, or set `Size` to 1–100 for rows. GraphSnapshot also works. Use `OrphanedOnly: true` without a parent to find orphaned snapshots.

`GetTableSnapshotProfile` reads full publication statistics. A nil count means unknown. Pass the manifest and file from `ListTableSnapshotFiles` to `PreviewTableSnapshot` with `prokrust.PreviewOptions{RowLimit: 5}`. Continue with `NextRowOffset` while `HasMore`. For `GetTableSnapshotConversionReport` use the manifest and zero-based report index. An empty manifest explicitly selects failed conversion reports. Check `Truncated` before interpreting display arrays.

## Read training diagnostics

```go
target := prokrust.DiagnosticTarget{Kind: "TrainingRun", Resource: run}
summary, err := client.GetTrainingDiagnosticsSummary(ctx, target, nil)
if err != nil {
    return err
}
if summary.AttemptUid != "" && summary.Availability == "Live" {
    target.AttemptUID = summary.AttemptUid
    events, err := client.GetTrainingDiagnosticEvents(ctx, target, 20, "")
    if err != nil {
        return err
    }
    fmt.Println(len(events.Events), events.Resync)
}
```

Model diagnostics use the Model UID. For conditional refreshes pass the exact attempt and a `SummaryCondition` with the previous revision and state token. Reuse the previous full summary on `NotModified`. `GetTrainingMetricSeries` takes a `MetricQuery` with 1–8 descriptor keys, an epoch, step or elapsed axis and optional inclusive bounds. Preserve gaps and downsampling information.

Cursors are bound to the credential, target, attempt and query. Continue with `Cursor` while `HasMore`. Events and metrics can retain a cursor for later polling. A rotated token can cause `Resync`. Discard cached history and start from a fresh summary. For `ExportTrainingDiagnostics`, collect JSON Lines pages from one revision only and discard partial output on resync or a revision change.

## License reports

Select `prokrust.NamespaceScope` or `prokrust.InstallationScope` explicitly. Only namespace scope sends the workspace namespace. Pass the `SnapshotId` from `GetLicenseStatus` to `ListLicenseWorkloads(ctx, scope, status.SnapshotId, 100, token)` on every page. On `Aborted` refresh status and restart. Inspect `Stale` and `CollectionSuccess` before interpreting usage. `GetLicenseActivation` is a read-only administrator request requiring installation scope. Keep DNS challenge values out of logs.

## Protocol and development

[Control v0.6.0](https://github.com/prokrust-ai/control-proto/tree/v0.6.0) supplies the [generated messages](gen/prokrust/api/v1alpha1) and [Connect clients](gen/prokrust/api/v1alpha1/apiv1alpha1connect). The SDK wraps all 121 supported RPCs. Callers using generated clients directly must supply their own HTTPS and ServiceAccount authentication. The schema includes 18 compatibility methods that return `unimplemented`. Use ProviderCatalogService for connection operations and source inspection. Live table samples require TableProfileService in the separate connector protocol.

Resource types come from the public `prokrust-crds` 0.43.0 chart, its six bundled providers, GitHub 1.1.1 and the five standalone database, warehouse and lake providers at 1.0.0. [scripts/extract_models.py](scripts/extract_models.py) pins source checksums. Refresh `scripts/models.json` with that script using Helm and PyYAML 6. Run `python3 -B scripts/generate_models.py` for offline generation.

The control schema sources are pinned in [sdk.lock.json](sdk.lock.json) and generator versions in [go.mod](go.mod). To update, change the pin, run `./scripts/generate.sh`, review generated changes and run `./scripts/check.sh`. Use Go 1.27.5 for regeneration and CI checks. Go versions can format generated examples differently. Development also requires Buf 1.76.0, Python 3.10+, curl, tar and race detector support. Checks download the pinned public schema, verify regeneration, format and dependencies, run vet and test against local TLS servers. No cluster or real credentials are required.

[Apache License 2.0](LICENSE) · [Notices](NOTICE)

## Release channels

Open a pull request from this repository’s `main` to `pre-release` for a
candidate or to `release` for a stable version. Choose **Create a merge commit**.
The shared workflow checks the merge and tags its second parent, the reviewed
main commit. The first version is `v0.1.0-rc.1` or `v0.1.0`. Subsequent
promotions follow the [shared version rules](https://github.com/prokrust-ai/github-workflows).

The protected Git tag publishes the module. After the GitHub Release,
the [publish workflow](.github/workflows/publish.yml) installs that exact
version through the public Go proxy, checks module integrity and compiles
a clean consumer. It uses no registry token. If the proxy takes longer
to index the version, rerun the failed verification job. Keep the original tag.
