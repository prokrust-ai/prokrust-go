package prokrust

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	rpc "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1/apiv1alpha1connect"
)

// TrainingClient manages training runs and their published reports.
type TrainingClient struct {
	*Runs
	service rpc.TrainingServiceClient
}

// PredictionClient manages prediction runs and their published files.
type PredictionClient struct {
	*Runs
	service rpc.PredictionServiceClient
}

// Report contains the original training report JSON and its publication metadata.
type Report struct {
	TrainingRunUID  string
	ManifestDigest  string
	ReportDigest    string
	EvaluationMode  string
	ContractVersion string
	JSON            json.RawMessage
}

// Decode reads the report into dst, retaining untyped numbers as json.Number.
func (r *Report) Decode(dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(r.JSON))
	decoder.UseNumber()
	return decoder.Decode(dst)
}

// Report reads a verified report and checks the producing TrainingRun UID.
func (t *TrainingClient) Report(ctx context.Context, run *Resource) (*Report, error) {
	if err := t.validate(run); err != nil {
		return nil, err
	}
	res, err := call(ctx, t.service.GetTrainingRunReport, &api.GetArtifactRequest{Namespace: t.namespace, Name: run.Name, Uid: run.Uid})
	if err != nil {
		return nil, err
	}
	if res.TrainingRunUid != run.Uid {
		return nil, ErrIdentity
	}
	return decodeReport(res)
}

func decodeReport(res *api.TrainingReportResponse) (*Report, error) {
	raw := json.RawMessage(res.ReportJson)
	if !json.Valid(raw) {
		return nil, errors.New("invalid training report JSON")
	}
	return &Report{
		TrainingRunUID: res.TrainingRunUid, ManifestDigest: res.ManifestDigest, ReportDigest: res.ReportDigest,
		EvaluationMode: res.EvaluationMode, ContractVersion: res.ContractVersion, JSON: raw,
	}, nil
}

// Files returns one manifest page. Start at offset zero and, while HasMore,
// supply NextOffset. Keep the ManifestDigest with each corresponding file index.
func (p *PredictionClient) Files(ctx context.Context, run *Resource, offset, size uint32) (*api.ListArtifactFilesResponse, error) {
	return artifactFiles(ctx, p.namespace, run, offset, size, p.service.ListPredictionRunFiles)
}

func artifactFiles(ctx context.Context, ns string, run *Resource, offset, size uint32, method unary[api.ListArtifactFilesRequest, api.ListArtifactFilesResponse]) (*api.ListArtifactFilesResponse, error) {
	if err := resourceIdentity(ns, run); err != nil {
		return nil, err
	}
	if run.DeletionTimestamp != "" {
		return nil, ErrDeleting
	}
	if size > 100 {
		return nil, errors.New("file page size must be 0..100")
	}
	res, err := call(ctx, method, &api.ListArtifactFilesRequest{
		Namespace: ns, Name: run.Name, Uid: run.Uid, Offset: offset, PageSize: size,
	})
	if err != nil {
		return nil, err
	}
	if res.ManifestDigest == "" {
		return nil, ErrIdentity
	}
	if res.HasMore && res.NextOffset <= offset {
		return nil, ErrCursor
	}
	return res, nil
}

// Preview returns one row window of a file from Files. FileIndex and RowOffset
// are zero-based. For the next page pass NextRowOffset if HasMore is true.
func (p *PredictionClient) Preview(ctx context.Context, run *Resource, manifest string, fileIndex uint32, rowOffset uint64, rowLimit uint32) (*api.PreviewArtifactResponse, error) {
	if err := p.validate(run); err != nil {
		return nil, err
	}
	if manifest == "" {
		return nil, ErrIdentity
	}
	if rowLimit > 100 {
		return nil, errors.New("row limit must be 0..100")
	}
	res, err := call(ctx, p.service.PreviewPredictionRun, &api.PreviewArtifactRequest{
		Namespace: p.namespace, Name: run.Name, Uid: run.Uid, ManifestDigest: manifest, FileIndex: fileIndex, RowOffset: rowOffset, RowLimit: rowLimit,
	})
	if err != nil {
		return nil, err
	}
	if res.ManifestDigest != manifest || res.File == nil || res.File.Index != fileIndex {
		return nil, ErrIdentity
	}
	if res.HasMore && res.NextRowOffset <= rowOffset {
		return nil, ErrCursor
	}
	return res, nil
}
