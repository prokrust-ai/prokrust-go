package prokrust

import (
	"context"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/prokrust-ai/prokrust-go/model"
)

// CreateArtifactStore submits the complete spec for the default ArtifactStore once.
func (c *Client) CreateArtifactStore(ctx context.Context, spec model.ArtifactStoreSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateArtifactStore, c.namespace, "default", spec, false)
}

// CreateBallistaCluster submits the complete spec for the default BallistaCluster once.
func (c *Client) CreateBallistaCluster(ctx context.Context, spec model.BallistaClusterSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateBallistaCluster, c.namespace, "default", spec, false)
}

// CreateProkrustPolicy submits the complete spec for the default ProkrustPolicy once.
func (c *Client) CreateProkrustPolicy(ctx context.Context, spec model.ProkrustPolicySpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateProkrustPolicy, c.namespace, "default", spec, false)
}

// CreateTableSnapshot submits the complete spec for a TableSnapshot once.
func (c *Client) CreateTableSnapshot(ctx context.Context, name string, spec model.TableSnapshotSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateTableSnapshot, c.namespace, name, spec, false)
}

// CreateGraphSnapshot submits the complete spec for a GraphSnapshot once.
func (c *Client) CreateGraphSnapshot(ctx context.Context, name string, spec model.GraphSnapshotSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateGraphSnapshot, c.namespace, name, spec, false)
}

// CreateSnapshotBuild submits the complete spec for a SnapshotBuild once.
func (c *Client) CreateSnapshotBuild(ctx context.Context, name string, spec model.SnapshotBuildSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateSnapshotBuild, c.namespace, name, spec, false)
}

// CreateTrainingStudy submits the complete spec for a TrainingStudy once.
func (c *Client) CreateTrainingStudy(ctx context.Context, name string, spec model.TrainingStudySpec) (*Resource, error) {
	return submit(ctx, c.Training.service.CreateTrainingStudy, c.namespace, name, spec, false)
}

// CreateInferenceEndpoint submits the complete spec for an InferenceEndpoint once.
func (c *Client) CreateInferenceEndpoint(ctx context.Context, name string, spec model.InferenceEndpointSpec) (*Resource, error) {
	return submit(ctx, c.Prediction.service.CreateInferenceEndpoint, c.namespace, name, spec, false)
}

// GetArtifactStore reads the default ArtifactStore in this workspace.
func (c *Client) GetArtifactStore(ctx context.Context) (*Resource, error) {
	return get(ctx, c.catalog.GetArtifactStore, c.namespace, "default")
}

// GetBallistaCluster reads the default BallistaCluster in this workspace.
func (c *Client) GetBallistaCluster(ctx context.Context) (*Resource, error) {
	return get(ctx, c.catalog.GetBallistaCluster, c.namespace, "default")
}

// GetProkrustPolicy reads the default ProkrustPolicy in this workspace.
func (c *Client) GetProkrustPolicy(ctx context.Context) (*Resource, error) {
	return get(ctx, c.catalog.GetProkrustPolicy, c.namespace, "default")
}

// GetTableSnapshot reads a TableSnapshot in this workspace.
func (c *Client) GetTableSnapshot(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetTableSnapshot, c.namespace, name)
}

// GetGraphSnapshot reads a GraphSnapshot in this workspace.
func (c *Client) GetGraphSnapshot(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetGraphSnapshot, c.namespace, name)
}

// GetSnapshotBuild reads a SnapshotBuild in this workspace.
func (c *Client) GetSnapshotBuild(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetSnapshotBuild, c.namespace, name)
}

// GetTrainingStudy reads a TrainingStudy in this workspace.
func (c *Client) GetTrainingStudy(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.Training.service.GetTrainingStudy, c.namespace, name)
}

// GetInferenceEndpoint reads an InferenceEndpoint in this workspace.
func (c *Client) GetInferenceEndpoint(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.Prediction.service.GetInferenceEndpoint, c.namespace, name)
}

// GetModel reads a Model in this workspace.
func (c *Client) GetModel(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.Training.service.GetModel, c.namespace, name)
}

// ListTableSnapshots returns one page of TableSnapshot resources. Start with an empty token.
func (c *Client) ListTableSnapshots(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.catalog.ListTableSnapshots, size, token)
}

// ListGraphSnapshots returns one page of GraphSnapshot resources. Start with an empty token.
func (c *Client) ListGraphSnapshots(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.catalog.ListGraphSnapshots, size, token)
}

// ListSnapshotBuilds returns one page of SnapshotBuild resources. Start with an empty token.
func (c *Client) ListSnapshotBuilds(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.catalog.ListSnapshotBuilds, size, token)
}

// ListTrainingStudies returns one page of TrainingStudy resources. Start with an empty token.
func (c *Client) ListTrainingStudies(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.Training.service.ListTrainingStudies, size, token)
}

// ListInferenceEndpoints returns one page of InferenceEndpoint resources. Start with an empty token.
func (c *Client) ListInferenceEndpoints(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.Prediction.service.ListInferenceEndpoints, size, token)
}

// ListGraphs returns one page of Graph resources. Start with an empty token.
func (c *Client) ListGraphs(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.catalog.ListGraphs, size, token)
}

// ListPredictionQueries returns one page of PredictionQuery resources. Start with an empty token.
func (c *Client) ListPredictionQueries(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	if len(token) > 2048 {
		return nil, ErrCursor
	}
	return resourcePage(ctx, c.namespace, c.catalog.ListPredictionQueries, size, token)
}

// ListSnapshotPreparations returns one page of SnapshotPreparation resources. Start with an empty token.
func (c *Client) ListSnapshotPreparations(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.catalog.ListSnapshotPreparations, size, token)
}

// ListModels returns one page of Model resources. Start with an empty token.
func (c *Client) ListModels(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, c.namespace, c.Training.service.ListModels, size, token)
}
