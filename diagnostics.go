package prokrust

import (
	"context"
	"errors"
	"regexp"
	"strings"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

func modelProducer(r *Resource) string {
	return r.GetSpec().GetFields()["trainingRunRef"].GetStructValue().GetFields()["uid"].GetStringValue()
}

// GetModelReport reads the report of the producing TrainingRun. Pin the Model
// UID on the request and check any producer and digest references in its spec.
func (c *Client) GetModelReport(ctx context.Context, r *Resource) (*Report, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	res, err := call(ctx, c.Training.service.GetModelReport, &api.GetArtifactRequest{Namespace: c.namespace, Name: r.Name, Uid: r.Uid})
	if err != nil {
		return nil, err
	}
	spec := r.GetSpec().GetFields()
	manifest := spec["artifact"].GetStructValue().GetFields()["digest"].GetStringValue()
	digest := spec["trainingResultDigest"].GetStringValue()
	producer := modelProducer(r)
	if strings.TrimSpace(res.TrainingRunUid) == "" || (producer != "" && producer != res.TrainingRunUid) ||
		(manifest != "" && manifest != res.ManifestDigest) || (digest != "" && digest != res.ReportDigest) {
		return nil, ErrIdentity
	}
	return decodeReport(res)
}

// DiagnosticTarget pins a TrainingRun or Model by UID. AttemptUID may be omitted
// for an unconditional summary, which selects the current attempt.
type DiagnosticTarget struct {
	Kind       string
	Resource   *Resource
	AttemptUID string
}

var diagnosticUID = regexp.MustCompile("^[A-Za-z0-9-]{1,128}$")

func (c *Client) diagnosticScope(t DiagnosticTarget, requireAttempt bool) (*api.TrainingDiagnosticScope, error) {
	r := t.Resource
	if resourceIdentity(c.namespace, r) != nil || !diagnosticUID.MatchString(r.Uid) ||
		(t.Kind != "TrainingRun" && t.Kind != "Model") ||
		((requireAttempt || t.AttemptUID != "") && !diagnosticUID.MatchString(t.AttemptUID)) {
		return nil, ErrIdentity
	}
	return &api.TrainingDiagnosticScope{Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ResourceKind: t.Kind, AttemptUid: t.AttemptUID}, nil
}

// SummaryCondition carries both fields from a previous summary for the same attempt.
type SummaryCondition struct {
	Revision   uint64
	StateToken string
}

// GetTrainingDiagnosticsSummary returns availability and attempt identity.
// Pass nil for the first read. On NotModified, retain the previous full summary.
func (c *Client) GetTrainingDiagnosticsSummary(ctx context.Context, target DiagnosticTarget, condition *SummaryCondition) (*api.TrainingDiagnosticsSummaryResponse, error) {
	scope, err := c.diagnosticScope(target, condition != nil)
	if err != nil {
		return nil, err
	}
	req := &api.GetTrainingDiagnosticsSummaryRequest{Scope: scope}
	if condition != nil {
		if condition.StateToken == "" {
			return nil, errors.New("summary condition requires a state token")
		}
		req.IfRevision = &condition.Revision
		req.IfStateToken = condition.StateToken
	}
	res, err := call(ctx, c.Training.service.GetTrainingDiagnosticsSummary, req)
	if err != nil {
		return nil, err
	}
	producer := scope.Uid
	if scope.ResourceKind == "Model" {
		producer = modelProducer(target.Resource)
	}
	if res.ResourceUid != scope.Uid || (scope.AttemptUid != "" && res.AttemptUid != scope.AttemptUid) ||
		(producer != "" && producer != res.TrainingRunUid) || strings.TrimSpace(res.TrainingRunUid) == "" ||
		(res.NotModified && (condition == nil || condition.StateToken != res.StateToken || condition.Revision != res.Revision)) {
		return nil, ErrIdentity
	}
	return res, nil
}

type diagnosticPage interface {
	GetResourceUid() string
	GetAttemptUid() string
	GetCursor() string
	GetHasMore() bool
	GetResync() bool
}

func checkDiagnostics(scope *api.TrainingDiagnosticScope, cursor string, page diagnosticPage) error {
	if page.GetResourceUid() != scope.Uid || page.GetAttemptUid() != scope.AttemptUid {
		return ErrIdentity
	}
	// Polling can repeat the cursor when caught up. A resync is returned
	// intact so the caller can discard cached history and select a new base.
	if !page.GetResync() && page.GetHasMore() && (page.GetCursor() == "" || page.GetCursor() == cursor) {
		return ErrCursor
	}
	return nil
}

// MetricQuery selects an inclusive axis interval. Nil bounds are absent.
// Keep the query fixed when continuing with its opaque cursor.
type MetricQuery struct {
	Keys      []string
	Axis      string
	From, To  *uint64
	MaxPoints uint32
	Cursor    string
}

// GetTrainingMetricSeries reads one bounded delta, including telemetry gaps and Resync.
func (c *Client) GetTrainingMetricSeries(ctx context.Context, target DiagnosticTarget, q MetricQuery) (*api.TrainingMetricSeriesResponse, error) {
	scope, err := c.diagnosticScope(target, true)
	if err != nil {
		return nil, err
	}
	if len(q.Keys) < 1 || len(q.Keys) > 8 || (q.Axis != "epoch" && q.Axis != "step" && q.Axis != "elapsed") ||
		(q.From != nil && q.To != nil && *q.From > *q.To) || (q.MaxPoints != 0 && (q.MaxPoints < 4 || q.MaxPoints > 2000)) {
		return nil, errors.New("expected 1..8 metrics, an epoch, step or elapsed axis, ordered bounds and 4..2000 points or zero")
	}
	for _, key := range q.Keys {
		if strings.TrimSpace(key) == "" || len(key) > 128 {
			return nil, errors.New("expected nonempty metric keys up to 128 bytes")
		}
	}
	res, err := call(ctx, c.Training.service.GetTrainingMetricSeries, &api.GetTrainingMetricSeriesRequest{
		Scope: scope, MetricKeys: q.Keys, Axis: q.Axis, From: q.From, To: q.To, MaxPoints: q.MaxPoints, Cursor: q.Cursor,
	})
	if err != nil {
		return nil, err
	}
	if err := checkDiagnostics(scope, q.Cursor, res); err != nil {
		return nil, err
	}
	return res, nil
}

// GetTrainingDiagnosticEvents reads the latest events or a delta after cursor.
func (c *Client) GetTrainingDiagnosticEvents(ctx context.Context, target DiagnosticTarget, limit uint32, cursor string) (*api.TrainingDiagnosticEventsResponse, error) {
	scope, err := c.diagnosticScope(target, true)
	if err != nil {
		return nil, err
	}
	if limit > 200 {
		return nil, errors.New("event limit must be 0..200")
	}
	res, err := call(ctx, c.Training.service.GetTrainingDiagnosticEvents, &api.GetTrainingDiagnosticEventsRequest{Scope: scope, Limit: limit, Cursor: cursor})
	if err != nil {
		return nil, err
	}
	if err := checkDiagnostics(scope, cursor, res); err != nil {
		return nil, err
	}
	return res, nil
}

// ExportTrainingDiagnostics returns one JSON Lines page at a committed revision.
// Continue while HasMore. Discard partial output on Resync or a changed revision.
func (c *Client) ExportTrainingDiagnostics(ctx context.Context, target DiagnosticTarget, cursor string) (*api.TrainingDiagnosticsExportResponse, error) {
	scope, err := c.diagnosticScope(target, true)
	if err != nil {
		return nil, err
	}
	res, err := call(ctx, c.Training.service.ExportTrainingDiagnostics, &api.ExportTrainingDiagnosticsRequest{Scope: scope, Cursor: cursor})
	if err != nil {
		return nil, err
	}
	if err := checkDiagnostics(scope, cursor, res); err != nil {
		return nil, err
	}
	return res, nil
}
