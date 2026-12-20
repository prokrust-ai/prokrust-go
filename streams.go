package prokrust

import (
	"context"
	"errors"
	"iter"
	"strings"
	"time"

	"connectrpc.com/connect"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

// WatchEvent contains a snapshot, modification or deletion for the pinned UID.
type WatchEvent = api.WatchResourceResponse

const (
	Snapshot = api.WatchEventType_WATCH_EVENT_TYPE_SNAPSHOT
	Modified = api.WatchEventType_WATCH_EVENT_TYPE_MODIFIED
	Deleted  = api.WatchEventType_WATCH_EVENT_TYPE_DELETED
)

// LogLine is a single line from the requested pod and container.
type LogLine = api.StreamLogsResponse

// LogTarget is a pod/container pair bound to a resource by List*LogTargets.
// Pass it unchanged to the matching Stream*Logs method.
type LogTarget struct {
	PodName, Container, Phase string
	owner                     logOwner
}

type logOwner struct {
	kind, namespace, name, uid, pod, container string
}

type serverStream[Req, Res any] func(context.Context, *connect.Request[Req]) (*connect.ServerStreamForClient[Res], error)

// receive calls the consumer synchronously for backpressure. Reaching the
// declared download size or seeing a deletion does not imply a clean end.
func receive[Req, Res any](ctx context.Context, c *Client, method serverStream[Req, Res], message *Req, limit time.Duration, consume func(*Res) (bool, error)) error {
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	token, err := credential(ctx, c.token)
	if err != nil {
		return err
	}
	req := connect.NewRequest(message)
	req.Header().Set("Authorization", "Bearer "+token)
	stream, err := method(ctx, req)
	if err != nil {
		return safeError(err, token)
	}
	defer stream.Close()
	for stream.Receive() {
		if err := ctx.Err(); err != nil {
			return err
		}
		more, err := consume(stream.Msg())
		if err != nil || !more {
			return err
		}
	}
	if err := stream.Err(); err != nil {
		return safeError(err, token)
	}
	return ctx.Err()
}

func streamIdentity(ns string, r *Resource) error {
	if r.GetNamespace() != ns || strings.TrimSpace(r.GetName()) == "" || strings.TrimSpace(r.GetUid()) == "" {
		return ErrIdentity
	}
	return nil
}

func (c *Client) watch(ctx context.Context, resource *Resource, method serverStream[api.WatchResourceRequest, WatchEvent]) iter.Seq2[*WatchEvent, error] {
	req := &api.WatchResourceRequest{Namespace: resource.GetNamespace(), Name: resource.GetName(), Uid: resource.GetUid()}
	return func(yield func(*WatchEvent, error) bool) {
		if req.Namespace != c.namespace || strings.TrimSpace(req.Name) == "" || (req.Uid != "" && strings.TrimSpace(req.Uid) == "") {
			yield(nil, ErrIdentity)
			return
		}
		uid := req.Uid
		var seen, deleted bool
		err := receive(ctx, c, method, req, 15*time.Minute, func(event *WatchEvent) (bool, error) {
			r := event.Resource
			if r.GetNamespace() != req.Namespace || r.GetName() != req.Name || strings.TrimSpace(r.GetUid()) == "" || (uid != "" && r.GetUid() != uid) {
				return false, ErrIdentity
			}
			if deleted || (!seen && event.Type != Snapshot) || (seen && event.Type != Modified && event.Type != Deleted) {
				return false, errors.New("unexpected watch event sequence")
			}
			uid = r.Uid
			seen = true
			deleted = event.Type == Deleted
			return yield(event, nil), nil
		})
		if err != nil {
			yield(nil, err)
		} else if !seen {
			yield(nil, errors.New("watch ended without a snapshot"))
		}
	}
}

func (c *Client) targets(ctx context.Context, kind string, r *Resource, method unary[api.ListLogTargetsRequest, api.ListLogTargetsResponse]) ([]LogTarget, error) {
	if err := streamIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	req := &api.ListLogTargetsRequest{Namespace: c.namespace, Name: r.Name, Uid: r.Uid}
	response, err := call(ctx, method, req)
	if err != nil {
		return nil, err
	}
	results := make([]LogTarget, 0, len(response.Targets))
	for _, target := range response.Targets {
		if strings.TrimSpace(target.GetPodName()) == "" || strings.TrimSpace(target.GetContainer()) == "" {
			return nil, ErrIdentity
		}
		owner := logOwner{kind, c.namespace, req.Name, req.Uid, target.PodName, target.Container}
		results = append(results, LogTarget{target.PodName, target.Container, target.Phase, owner})
	}
	return results, nil
}

func (c *Client) logs(ctx context.Context, kind string, r *Resource, target LogTarget, tailLines int64, follow bool, method serverStream[api.StreamLogsRequest, LogLine]) iter.Seq2[*LogLine, error] {
	owner := logOwner{kind, c.namespace, r.GetName(), r.GetUid(), target.PodName, target.Container}
	valid := streamIdentity(c.namespace, r) == nil && target.owner == owner
	return func(yield func(*LogLine, error) bool) {
		if !valid {
			yield(nil, ErrIdentity)
			return
		}
		if tailLines < 0 || tailLines > 10000 {
			yield(nil, errors.New("tail lines must be 0..10000"))
			return
		}
		req := &api.StreamLogsRequest{Namespace: c.namespace, Name: owner.name, Uid: owner.uid, PodName: target.PodName, Container: target.Container, TailLines: tailLines, Follow: follow}
		err := receive(ctx, c, method, req, 15*time.Minute, func(line *LogLine) (bool, error) {
			if line.PodName != target.PodName || line.Container != target.Container {
				return false, ErrIdentity
			}
			return yield(line, nil), nil
		})
		if err != nil {
			yield(nil, err)
		}
	}
}

// WatchTableSnapshotByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchTableSnapshotByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchTableSnapshot(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchTableSnapshot lazily watches one TableSnapshot UID, starting with its current snapshot.
func (c *Client) WatchTableSnapshot(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamCatalog.WatchTableSnapshot)
}

// ListTableSnapshotLogTargets returns the available pods and containers for a TableSnapshot.
func (c *Client) ListTableSnapshotLogTargets(ctx context.Context, resource *Resource) ([]LogTarget, error) {
	return c.targets(ctx, "TableSnapshot", resource, c.catalog.ListTableSnapshotLogTargets)
}

// StreamTableSnapshotLogs reads a listed target once, without replay. Zero tail lines starts at the beginning.
func (c *Client) StreamTableSnapshotLogs(ctx context.Context, resource *Resource, target LogTarget, tailLines int64, follow bool) iter.Seq2[*LogLine, error] {
	return c.logs(ctx, "TableSnapshot", resource, target, tailLines, follow, c.streamCatalog.StreamTableSnapshotLogs)
}

// WatchGraphSnapshotByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchGraphSnapshotByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchGraphSnapshot(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchGraphSnapshot lazily watches one GraphSnapshot UID, starting with its current snapshot.
func (c *Client) WatchGraphSnapshot(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamCatalog.WatchGraphSnapshot)
}

// ListGraphSnapshotLogTargets returns the available pods and containers for a GraphSnapshot.
func (c *Client) ListGraphSnapshotLogTargets(ctx context.Context, resource *Resource) ([]LogTarget, error) {
	return c.targets(ctx, "GraphSnapshot", resource, c.catalog.ListGraphSnapshotLogTargets)
}

// StreamGraphSnapshotLogs reads a listed target once, without replay. Zero tail lines starts at the beginning.
func (c *Client) StreamGraphSnapshotLogs(ctx context.Context, resource *Resource, target LogTarget, tailLines int64, follow bool) iter.Seq2[*LogLine, error] {
	return c.logs(ctx, "GraphSnapshot", resource, target, tailLines, follow, c.streamCatalog.StreamGraphSnapshotLogs)
}

// WatchSnapshotBuildByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchSnapshotBuildByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchSnapshotBuild(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchSnapshotBuild lazily watches one SnapshotBuild UID, starting with its current snapshot.
func (c *Client) WatchSnapshotBuild(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamCatalog.WatchSnapshotBuild)
}

// ListSnapshotBuildLogTargets returns the available pods and containers for a SnapshotBuild.
func (c *Client) ListSnapshotBuildLogTargets(ctx context.Context, resource *Resource) ([]LogTarget, error) {
	return c.targets(ctx, "SnapshotBuild", resource, c.catalog.ListSnapshotBuildLogTargets)
}

// StreamSnapshotBuildLogs reads a listed target once, without replay. Zero tail lines starts at the beginning.
func (c *Client) StreamSnapshotBuildLogs(ctx context.Context, resource *Resource, target LogTarget, tailLines int64, follow bool) iter.Seq2[*LogLine, error] {
	return c.logs(ctx, "SnapshotBuild", resource, target, tailLines, follow, c.streamCatalog.StreamSnapshotBuildLogs)
}

// WatchTrainingRunByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchTrainingRunByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchTrainingRun(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchTrainingRun lazily watches one TrainingRun UID, starting with its current snapshot.
func (c *Client) WatchTrainingRun(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamTraining.WatchTrainingRun)
}

// ListTrainingRunLogTargets returns the available pods and containers for a TrainingRun.
func (c *Client) ListTrainingRunLogTargets(ctx context.Context, resource *Resource) ([]LogTarget, error) {
	return c.targets(ctx, "TrainingRun", resource, c.Training.service.ListTrainingRunLogTargets)
}

// StreamTrainingRunLogs reads a listed target once, without replay. Zero tail lines starts at the beginning.
func (c *Client) StreamTrainingRunLogs(ctx context.Context, resource *Resource, target LogTarget, tailLines int64, follow bool) iter.Seq2[*LogLine, error] {
	return c.logs(ctx, "TrainingRun", resource, target, tailLines, follow, c.streamTraining.StreamTrainingRunLogs)
}

// WatchPredictionRunByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchPredictionRunByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchPredictionRun(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchPredictionRun lazily watches one PredictionRun UID, starting with its current snapshot.
func (c *Client) WatchPredictionRun(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamPrediction.WatchPredictionRun)
}

// ListPredictionRunLogTargets returns the available pods and containers for a PredictionRun.
func (c *Client) ListPredictionRunLogTargets(ctx context.Context, resource *Resource) ([]LogTarget, error) {
	return c.targets(ctx, "PredictionRun", resource, c.Prediction.service.ListPredictionRunLogTargets)
}

// StreamPredictionRunLogs reads a listed target once, without replay. Zero tail lines starts at the beginning.
func (c *Client) StreamPredictionRunLogs(ctx context.Context, resource *Resource, target LogTarget, tailLines int64, follow bool) iter.Seq2[*LogLine, error] {
	return c.logs(ctx, "PredictionRun", resource, target, tailLines, follow, c.streamPrediction.StreamPredictionRunLogs)
}

// WatchTrainingStudyByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchTrainingStudyByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchTrainingStudy(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchTrainingStudy lazily watches one TrainingStudy UID, starting with its current snapshot.
func (c *Client) WatchTrainingStudy(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamTraining.WatchTrainingStudy)
}

// WatchInferenceEndpointByName pins the UID from the first snapshot in this workspace.
func (c *Client) WatchInferenceEndpointByName(ctx context.Context, name string) iter.Seq2[*WatchEvent, error] {
	return c.WatchInferenceEndpoint(ctx, &Resource{Namespace: c.namespace, Name: name})
}

// WatchInferenceEndpoint lazily watches one InferenceEndpoint UID, starting with its current snapshot.
func (c *Client) WatchInferenceEndpoint(ctx context.Context, resource *Resource) iter.Seq2[*WatchEvent, error] {
	return c.watch(ctx, resource, c.streamPrediction.WatchInferenceEndpoint)
}
