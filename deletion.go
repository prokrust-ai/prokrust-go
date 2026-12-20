package prokrust

import (
	"context"
	"errors"
	"strings"
	"sync"
	"unicode/utf8"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"google.golang.org/protobuf/proto"
)

// DeleteResourceResponse acknowledges the request. Finalizers may still be running.
type DeleteResourceResponse = api.DeleteResourceResponse

// DeletionReview exposes the server's decision and exact child inventory.
// Keep the review unchanged and use it on the client that requested it.
type DeletionReview struct {
	*api.ReviewDeletionResponse
	state *reviewState
}

type reviewState struct {
	owner     *Client
	kind      string
	original  *api.ReviewDeletionResponse
	mu        sync.Mutex
	requestID string
}

// ReviewDeletion fetches current permissions, blockers and the target version for this UID.
// For a query, inspect QueryCascade.Allowed separately from ordinary Allowed.
func (c *Client) ReviewDeletion(ctx context.Context, kind string, r *Resource) (*DeletionReview, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	switch kind {
	case "Table", "Graph", "TableSnapshot", "GraphSnapshot", "SnapshotBuild", "SnapshotPreparation",
		"PredictionQuery", "BallistaCluster", "ProkrustPolicy", "ArtifactStore", "TrainingRun", "TrainingStudy", "Model", "PredictionRun", "InferenceEndpoint":
	default:
		return nil, errors.New("unsupported kind for deletion review")
	}
	req := &api.ReviewDeletionRequest{Namespace: c.namespace, Kind: kind, Name: r.Name, Uid: r.Uid}
	res, err := call(ctx, c.catalog.ReviewDeletion, req)
	if err != nil {
		return nil, err
	}
	if _, err := checkedResult(req, res.Resource); err != nil {
		return nil, err
	}
	return &DeletionReview{res, &reviewState{owner: c, kind: kind, original: proto.CloneOf(res)}}, nil
}

func deleteRequest(r *Resource) *api.DeleteResourceRequest {
	return &api.DeleteResourceRequest{Namespace: r.Namespace, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion}
}

func (c *Client) remove(ctx context.Context, r *Resource, method unary[api.DeleteResourceRequest, DeleteResourceResponse]) (*DeleteResourceResponse, error) {
	if err := versioned(c.namespace, r); err != nil {
		return nil, err
	}
	return requestDeletion(ctx, method, deleteRequest(r))
}

func requestDeletion(ctx context.Context, method unary[api.DeleteResourceRequest, DeleteResourceResponse], req *api.DeleteResourceRequest) (*DeleteResourceResponse, error) {
	res, err := call(ctx, method, req)
	if err != nil {
		return nil, err
	}
	if !res.DeletionRequested {
		return nil, errors.New("missing deletion acknowledgement")
	}
	if _, err := checkedResult(req, res.Resource); err != nil {
		return nil, err
	}
	// Ordinary deletion returns the preconditioned version. Persisting child
	// deletion intent may advance it before the server requests removal.
	if req.StudyChildren == nil && req.QueryCascade == nil && res.Resource.ResourceVersion != req.ResourceVersion {
		return nil, ErrIdentity
	}
	return res, nil
}

// DeleteSourceConnection targets the exact registered connection type and UID.
// The server may return only the deletion acknowledgement for connections.
func (c *Client) DeleteSourceConnection(ctx context.Context, kind *ConnectionType, r *Resource) (*DeleteResourceResponse, error) {
	if !validType(kind) || versioned(c.namespace, r) != nil {
		return nil, ErrIdentity
	}
	req := &api.DeleteSourceConnectionRequest{Namespace: c.namespace, Type: kind, Name: r.Name, Uid: r.Uid, ResourceVersion: r.ResourceVersion}
	res, err := call(ctx, c.providers.DeleteSourceConnection, req)
	if err != nil {
		return nil, err
	}
	if !res.DeletionRequested {
		return nil, errors.New("missing deletion acknowledgement")
	}
	if res.Resource != nil {
		if _, err := checkedResult(req, res.Resource); err != nil {
			return nil, err
		}
	}
	return res, nil
}

func validChildren(children []*api.ResourceReference, study bool) bool {
	if len(children) == 0 || len(children) > 512 || (study && len(children) > 16) {
		return false
	}
	names := make(map[[2]string]bool)
	uids := make(map[string]bool)
	for _, child := range children {
		if strings.TrimSpace(child.GetName()) == "" || strings.TrimSpace(child.GetUid()) == "" {
			return false
		}
		switch child.Kind {
		case "TrainingRun":
		case "TrainingStudy", "Model", "PredictionRun":
			if study {
				return false
			}
		default:
			return false
		}
		key := [2]string{child.Kind, child.Name}
		if names[key] || uids[child.Uid] {
			return false
		}
		names[key], uids[child.Uid] = true, true
	}
	return true
}

func (c *Client) cascade(review *DeletionReview, kind, requestID string) (*api.DeleteResourceRequest, error) {
	if count := utf8.RuneCountInString(requestID); count < 8 || count > 64 || strings.TrimSpace(requestID) == "" || !utf8.ValidString(requestID) {
		return nil, errors.New("expected an 8–64 character deletion request ID")
	}
	if review == nil || review.state == nil || review.state.owner != c || review.state.kind != kind || !proto.Equal(review.ReviewDeletionResponse, review.state.original) {
		return nil, errors.New("expected an unchanged deletion review from this client for the selected kind")
	}
	original := review.state.original
	if !original.PermissionsKnown || original.Managed || original.Resource.DeletionTimestamp != "" {
		return nil, errors.New("deletion review does not permit child removal")
	}
	req := deleteRequest(original.Resource)
	query, study := original.QueryCascade, original.StudyChildren
	if kind == "PredictionQuery" {
		// The presence of query children can itself block ordinary deletion.
		if study != nil || !query.GetPermissionsKnown() || !query.Allowed || len(query.Blockers) != 0 || !validChildren(query.Children, false) {
			return nil, errors.New("query cascade requires an approved review of 1–512 unique children without blockers")
		}
		req.QueryCascade = &api.QueryCascadeRequest{RequestId: requestID, Children: query.Children}
	} else {
		if query != nil || !original.Allowed || !study.GetPermissionsKnown() || !study.Allowed || !validChildren(study.Children, true) {
			return nil, errors.New("study child deletion requires an approved review of 1–16 unique training runs")
		}
		req.StudyChildren = &api.StudyChildDeletionRequest{RequestId: requestID, Children: study.Children}
	}
	// Bind even if the caller loses the first response. Copies share this state.
	state := review.state
	state.mu.Lock()
	defer state.mu.Unlock()
	if state.requestID != "" && state.requestID != requestID {
		return nil, errors.New("use the original deletion request ID for this review")
	}
	state.requestID = requestID
	return req, nil
}

// DeletePredictionQueryCascade explicitly requests removal of the query and all reviewed children.
func (c *Client) DeletePredictionQueryCascade(ctx context.Context, review *DeletionReview, requestID string) (*DeleteResourceResponse, error) {
	req, err := c.cascade(review, "PredictionQuery", requestID)
	if err != nil {
		return nil, err
	}
	return requestDeletion(ctx, c.catalog.DeletePredictionQuery, req)
}

// DeleteTrainingStudyWithChildren explicitly requests removal of the study and all reviewed training runs.
func (c *Client) DeleteTrainingStudyWithChildren(ctx context.Context, review *DeletionReview, requestID string) (*DeleteResourceResponse, error) {
	req, err := c.cascade(review, "TrainingStudy", requestID)
	if err != nil {
		return nil, err
	}
	return requestDeletion(ctx, c.Training.service.DeleteTrainingStudy, req)
}

// DeleteTable requests deletion of this Table without requesting child deletion.
func (c *Client) DeleteTable(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteTable)
}

// DeleteGraph requests deletion of this Graph without requesting child deletion.
func (c *Client) DeleteGraph(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteGraph)
}

// DeleteTableSnapshot requests deletion of this TableSnapshot without requesting child deletion.
func (c *Client) DeleteTableSnapshot(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteTableSnapshot)
}

// DeleteGraphSnapshot requests deletion of this GraphSnapshot without requesting child deletion.
func (c *Client) DeleteGraphSnapshot(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteGraphSnapshot)
}

// DeleteSnapshotBuild requests deletion of this SnapshotBuild without requesting child deletion.
func (c *Client) DeleteSnapshotBuild(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteSnapshotBuild)
}

// DeleteSnapshotPreparation requests deletion of this SnapshotPreparation without requesting child deletion.
func (c *Client) DeleteSnapshotPreparation(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteSnapshotPreparation)
}

// DeletePredictionQuery requests deletion of this PredictionQuery without requesting child deletion.
func (c *Client) DeletePredictionQuery(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeletePredictionQuery)
}

// DeleteBallistaCluster requests deletion of this BallistaCluster without requesting child deletion.
func (c *Client) DeleteBallistaCluster(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteBallistaCluster)
}

// DeleteProkrustPolicy requests deletion of this ProkrustPolicy without requesting child deletion.
func (c *Client) DeleteProkrustPolicy(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteProkrustPolicy)
}

// DeleteArtifactStore requests deletion of this ArtifactStore without requesting child deletion.
func (c *Client) DeleteArtifactStore(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.catalog.DeleteArtifactStore)
}

// DeleteTrainingRun requests deletion of this TrainingRun without requesting child deletion.
func (c *Client) DeleteTrainingRun(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.Training.service.DeleteTrainingRun)
}

// DeleteTrainingStudy requests deletion of this TrainingStudy without requesting child deletion.
func (c *Client) DeleteTrainingStudy(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.Training.service.DeleteTrainingStudy)
}

// DeleteModel requests deletion of this Model without requesting child deletion.
func (c *Client) DeleteModel(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.Training.service.DeleteModel)
}

// DeletePredictionRun requests deletion of this PredictionRun without requesting child deletion.
func (c *Client) DeletePredictionRun(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.Prediction.service.DeletePredictionRun)
}

// DeleteInferenceEndpoint requests deletion of this InferenceEndpoint without requesting child deletion.
func (c *Client) DeleteInferenceEndpoint(ctx context.Context, r *Resource) (*DeleteResourceResponse, error) {
	return c.remove(ctx, r, c.Prediction.service.DeleteInferenceEndpoint)
}
