package prokrust

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/prokrust-ai/prokrust-go/model"
	"google.golang.org/protobuf/types/known/structpb"
)

func versioned(namespace string, r *Resource) error {
	if resourceIdentity(namespace, r) != nil || strings.TrimSpace(r.ResourceVersion) == "" {
		return ErrIdentity
	}
	return nil
}

// Check the reply against the actual request. A successful write can advance the version.
type target interface {
	GetNamespace() string
	GetName() string
	GetUid() string
}

func checkedResult(req target, r *Resource) (*Resource, error) {
	if versioned(req.GetNamespace(), r) != nil || r.Name != req.GetName() || r.Uid != req.GetUid() {
		return nil, ErrIdentity
	}
	return r, nil
}

func mutate[Req any, P interface {
	*Req
	target
}](ctx context.Context, method unary[Req, Resource], req P) (*Resource, error) {
	r, err := call(ctx, method, req)
	if err != nil {
		return nil, err
	}
	return checkedResult(req, r)
}

func (c *Client) update(ctx context.Context, r *Resource, spec model.Model, method unary[api.UpdateResourceRequest, Resource]) (*Resource, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	data, err := specObject(spec)
	if err != nil {
		return nil, err
	}
	return mutate(ctx, method, &api.UpdateResourceRequest{Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion, Spec: data})
}

// SetResourceTitle sets the annotation for a supported kind. Pass "" to clear it.
func (c *Client) SetResourceTitle(ctx context.Context, kind string, r *Resource, title string) (*Resource, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	switch kind {
	case "PredictionQuery", "TrainingRun", "TrainingStudy", "Model", "PredictionRun", "InferenceEndpoint", "Table", "Graph", "TableSnapshot", "GraphSnapshot":
	default:
		return nil, errors.New("unsupported kind for resource title")
	}
	trimmed := strings.TrimSpace(title)
	if !utf8.ValidString(title) || utf8.RuneCountInString(trimmed) > 120 || strings.IndexFunc(trimmed, unicode.IsControl) >= 0 || strings.ContainsAny(trimmed, "\u2028\u2029") {
		return nil, errors.New("title must be one line of up to 120 characters")
	}
	return mutate(ctx, c.catalog.SetResourceTitle, &api.SetResourceTitleRequest{Namespace: c.namespace, Kind: kind, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion, Title: &title})
}

func cancelRequest(r *Resource) *api.CancelResourceRequest {
	return &api.CancelResourceRequest{Namespace: r.Namespace, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion}
}

func (c *Client) cancel(ctx context.Context, r *Resource, method unary[api.CancelResourceRequest, Resource]) (*Resource, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	return mutate(ctx, method, cancelRequest(r))
}

// CancelBuildResponse reports whether the build could still be cancelled.
type CancelBuildResponse = api.CancelBuildResponse

const (
	CancellationRequested = api.CancellationDisposition_CANCELLATION_DISPOSITION_REQUESTED
	AlreadyTerminal       = api.CancellationDisposition_CANCELLATION_DISPOSITION_ALREADY_TERMINAL
	TooLate               = api.CancellationDisposition_CANCELLATION_DISPOSITION_TOO_LATE
)

// CancelSnapshotBuild requests cancellation once. Inspect Disposition before following the build.
func (c *Client) CancelSnapshotBuild(ctx context.Context, r *Resource) (*CancelBuildResponse, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	req := cancelRequest(r)
	res, err := call(ctx, c.catalog.CancelSnapshotBuild, req)
	if err != nil {
		return nil, err
	}
	if _, err := checkedResult(req, res.Resource); err != nil {
		return nil, err
	}
	switch res.Disposition {
	case CancellationRequested, AlreadyTerminal, TooLate:
		return res, nil
	default:
		return nil, errors.New("missing or unknown build cancellation disposition")
	}
}

// SnapshotRetryOptions selects optional resources and an administrator-defined placement template.
type SnapshotRetryOptions struct {
	Resources         *model.RetryResources
	PlacementTemplate string
}

var snapshotID = regexp.MustCompile(`^[a-z0-9-]{8,64}$`)

// RetrySnapshot starts or recovers one SnapshotBuild for a TableSnapshot or GraphSnapshot.
// Keep the same requestID and options for an identical retry after an uncertain result.
func (c *Client) RetrySnapshot(ctx context.Context, kind string, r *Resource, requestID string, opts SnapshotRetryOptions) (*Resource, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	if (kind != "TableSnapshot" && kind != "GraphSnapshot") || !snapshotID.MatchString(requestID) {
		return nil, errors.New("expected a TableSnapshot or GraphSnapshot and an 8–64 character request ID using a-z, 0-9 and hyphens")
	}
	req := &api.RetrySnapshotRequest{Namespace: c.namespace, Kind: kind, Name: r.Name, Uid: r.Uid, RequestId: requestID}
	if opts.Resources != nil {
		data, err := specObject(opts.Resources)
		if err != nil {
			return nil, err
		}
		req.Resources = data
	}
	if opts.PlacementTemplate != "" {
		if strings.TrimSpace(opts.PlacementTemplate) == "" {
			return nil, errors.New("empty placement template name")
		}
		req.PlacementTemplateRef = &api.PlacementTemplateReference{Name: opts.PlacementTemplate}
	}
	build, err := call(ctx, c.catalog.RetrySnapshot, req)
	if err != nil {
		return nil, err
	}
	request := build.GetSpec().GetFields()["request"].GetStructValue().GetFields()
	ref := request["snapshotRef"].GetStructValue().GetFields()
	if versioned(c.namespace, build) != nil || build.Uid == req.Uid || request["requestId"].GetStringValue() != requestID ||
		ref["kind"].GetStringValue() != kind || ref["name"].GetStringValue() != req.Name || ref["uid"].GetStringValue() != req.Uid {
		return nil, ErrIdentity
	}
	return build, nil
}

// BuildAttemptReference identifies an exact failed attempt from a preparation's lastBuildRef.
type BuildAttemptReference = api.BuildAttemptReference

// PreparationRetry selects failed builds and optional per-step resource overrides.
// Sequence is observedCommandSequence + 1. Preserve all fields when replaying a command.
type PreparationRetry struct {
	CommandID         string
	Sequence          uint64
	FailedBuildRefs   []*BuildAttemptReference
	ResourceOverrides map[string]model.RetryResources
}

// RetrySnapshotPreparation submits one explicit retry command for failed steps.
func (c *Client) RetrySnapshotPreparation(ctx context.Context, r *Resource, cmd PreparationRetry) (*Resource, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	if len(cmd.CommandID) < 8 || len(cmd.CommandID) > 64 || strings.TrimSpace(cmd.CommandID) == "" || !utf8.ValidString(cmd.CommandID) ||
		cmd.Sequence == 0 || cmd.Sequence > maxSafeInteger || len(cmd.FailedBuildRefs) < 1 || len(cmd.FailedBuildRefs) > 65 {
		return nil, errors.New("expected an 8–64 byte command ID, a positive safe sequence and 1–65 failed builds")
	}
	seen := make(map[string]bool)
	for _, ref := range cmd.FailedBuildRefs {
		if strings.TrimSpace(ref.GetName()) == "" || strings.TrimSpace(ref.GetUid()) == "" || ref.Ordinal == 0 || seen[ref.Uid] {
			return nil, errors.New("expected unique failed builds with name, UID and ordinal")
		}
		seen[ref.Uid] = true
	}
	overrides := make(map[string]*structpb.Struct, len(cmd.ResourceOverrides))
	for step, spec := range cmd.ResourceOverrides {
		if strings.TrimSpace(step) == "" {
			return nil, errors.New("missing step in resource overrides")
		}
		data, err := specObject(spec)
		if err != nil {
			return nil, err
		}
		overrides[step] = data
	}
	return mutate(ctx, c.catalog.RetrySnapshotPreparation, &api.RetrySnapshotPreparationRequest{
		Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion, CommandId: cmd.CommandID,
		Sequence: cmd.Sequence, FailedBuildRefs: cmd.FailedBuildRefs, ResourceOverrides: overrides,
	})
}

// UpdateTable replaces the complete Table spec at the supplied version.
func (c *Client) UpdateTable(ctx context.Context, r *Resource, spec model.TableSpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.catalog.UpdateTable)
}

// UpdateGraph replaces the complete Graph spec at the supplied version.
func (c *Client) UpdateGraph(ctx context.Context, r *Resource, spec model.GraphSpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.catalog.UpdateGraph)
}

// UpdatePredictionQuery replaces the complete PredictionQuery spec at the supplied version.
func (c *Client) UpdatePredictionQuery(ctx context.Context, r *Resource, spec model.PredictionQuerySpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.catalog.UpdatePredictionQuery)
}

// UpdateBallistaCluster replaces the complete BallistaCluster spec at the supplied version.
func (c *Client) UpdateBallistaCluster(ctx context.Context, r *Resource, spec model.BallistaClusterSpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.catalog.UpdateBallistaCluster)
}

// UpdateProkrustPolicy replaces the complete ProkrustPolicy spec at the supplied version.
func (c *Client) UpdateProkrustPolicy(ctx context.Context, r *Resource, spec model.ProkrustPolicySpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.catalog.UpdateProkrustPolicy)
}

// UpdateInferenceEndpoint replaces the complete InferenceEndpoint spec at the supplied version.
func (c *Client) UpdateInferenceEndpoint(ctx context.Context, r *Resource, spec model.InferenceEndpointSpec) (*Resource, error) {
	return c.update(ctx, r, spec, c.Prediction.service.UpdateInferenceEndpoint)
}

// CancelTableSnapshot requests cancellation of this TableSnapshot at the supplied version.
func (c *Client) CancelTableSnapshot(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.catalog.CancelTableSnapshot)
}

// CancelGraphSnapshot requests cancellation of this GraphSnapshot at the supplied version.
func (c *Client) CancelGraphSnapshot(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.catalog.CancelGraphSnapshot)
}

// CancelSnapshotPreparation requests cancellation of this SnapshotPreparation at the supplied version.
func (c *Client) CancelSnapshotPreparation(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.catalog.CancelSnapshotPreparation)
}

// CancelTrainingRun requests cancellation of this TrainingRun at the supplied version.
func (c *Client) CancelTrainingRun(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.Training.service.CancelTrainingRun)
}

// CancelTrainingStudy requests cancellation of this TrainingStudy at the supplied version.
func (c *Client) CancelTrainingStudy(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.Training.service.CancelTrainingStudy)
}

// CancelPredictionRun requests cancellation of this PredictionRun at the supplied version.
func (c *Client) CancelPredictionRun(ctx context.Context, r *Resource) (*Resource, error) {
	return c.cancel(ctx, r, c.Prediction.service.CancelPredictionRun)
}
