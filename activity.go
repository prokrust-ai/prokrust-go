package prokrust

import (
	"context"
	"errors"
	"strings"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

// ActivityReference identifies a resource or workflow by namespace, kind, name and UID.
type ActivityReference = api.ActivityReference

// ActivityPage selects up to 200 rows. Keep filters and identities fixed between pages.
type ActivityPage struct {
	Size  int32
	Token string
}

func (p ActivityPage) validate() error {
	if p.Size < 0 || p.Size > 200 || len(p.Token) > 2048 {
		return errors.New("expected an activity page size of 0..200 and a token up to 2048 bytes")
	}
	return nil
}

func activityKind(kind string) bool {
	switch kind {
	case "SnapshotPreparation", "TableSnapshot", "GraphSnapshot", "SnapshotBuild", "TrainingStudy", "TrainingRun", "PredictionRun", "InferenceEndpoint", "Model", "Graph", "Table", "PredictionQuery":
		return true
	}
	return false
}

func validRef(ns string, r *ActivityReference) bool {
	return r.GetNamespace() == ns && strings.TrimSpace(r.Name) != "" && strings.TrimSpace(r.Uid) != ""
}

func (p ActivityPage) check(ns string, nodes []*api.ActivityNode, next string, roots bool, root *ActivityReference) error {
	limit := p.Size
	if limit == 0 {
		limit = 50
	}
	if err := checkPage(p.Token, next, len(nodes), int(limit)); err != nil {
		return err
	}
	for _, node := range nodes {
		ref := node.GetResourceRef()
		// Planned steps have no resource yet. An unavailable dependency may
		// only have a name if no UID was recorded before it disappeared.
		if ref == nil {
			if node == nil || (roots && node.UnavailableReason == "") {
				return ErrIdentity
			}
			continue
		}
		if ref.Namespace != ns || !activityKind(ref.Kind) || strings.TrimSpace(ref.Name) == "" ||
			(strings.TrimSpace(ref.Uid) == "" && (roots || node.UnavailableReason == "")) {
			return ErrIdentity
		}
		if root != nil && ref.Kind == root.Kind && ref.Name == root.Name && ref.Uid != root.Uid {
			return ErrIdentity
		}
	}
	return nil
}

// ListActivities returns one inventory page. Empty filters include all visible roots.
func (c *Client) ListActivities(ctx context.Context, kinds, states []string, page ActivityPage) (*api.ListActivitiesResponse, error) {
	if err := page.validate(); err != nil {
		return nil, err
	}
	for _, kind := range kinds {
		if !activityKind(kind) {
			return nil, errors.New("unsupported activity kind")
		}
	}
	res, err := call(ctx, c.catalog.ListActivities, &api.ListActivitiesRequest{Namespace: c.namespace, Kinds: kinds, States: states, PageSize: page.Size, PageToken: page.Token})
	if err != nil {
		return nil, err
	}
	if err := page.check(c.namespace, res.Roots, res.NextPageToken, true, nil); err != nil {
		return nil, err
	}
	return res, nil
}

// GetActivity reads a page of related nodes and edges for an exact root.
// Inspect Incomplete and each node's UnavailableReason.
func (c *Client) GetActivity(ctx context.Context, root *ActivityReference, page ActivityPage) (*api.GetActivityResponse, error) {
	if err := page.validate(); err != nil {
		return nil, err
	}
	if !validRef(c.namespace, root) || !activityKind(root.Kind) {
		return nil, ErrIdentity
	}
	res, err := call(ctx, c.catalog.GetActivity, &api.GetActivityRequest{RootRef: root, PageSize: page.Size, PageToken: page.Token})
	if err != nil {
		return nil, err
	}
	if err := page.check(c.namespace, res.Nodes, res.NextPageToken, false, root); err != nil {
		return nil, err
	}
	return res, nil
}

// GetActivityExecution inspects one build or run. Pass nil for the first workflow
// lookup, then pin the returned WorkflowRef. An unavailable execution has no rows.
func (c *Client) GetActivityExecution(ctx context.Context, owner, workflow *ActivityReference, page ActivityPage) (*api.GetActivityExecutionResponse, error) {
	if err := page.validate(); err != nil {
		return nil, err
	}
	if !validRef(c.namespace, owner) || (owner.Kind != "SnapshotBuild" && owner.Kind != "TrainingRun" && owner.Kind != "PredictionRun") {
		return nil, ErrIdentity
	}
	if workflow != nil && (!validRef(c.namespace, workflow) || workflow.Kind != "Workflow") {
		return nil, ErrIdentity
	}
	res, err := call(ctx, c.catalog.GetActivityExecution, &api.GetActivityExecutionRequest{OwnerRef: owner, WorkflowRef: workflow, PageSize: page.Size, PageToken: page.Token})
	if err != nil {
		return nil, err
	}
	ref := res.WorkflowRef
	if ref == nil && res.UnavailableReason != "" && len(res.Nodes) == 0 && res.NextPageToken == "" {
		return res, nil
	}
	if !validRef(c.namespace, ref) || ref.Kind != "Workflow" || (workflow != nil && (ref.Name != workflow.Name || ref.Uid != workflow.Uid)) {
		return nil, ErrIdentity
	}
	if err := page.check(c.namespace, res.Nodes, res.NextPageToken, false, nil); err != nil {
		return nil, err
	}
	return res, nil
}
