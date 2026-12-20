package prokrust

import (
	"context"
	"errors"
	"strings"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"google.golang.org/protobuf/proto"
)

// SnapshotHistory selects one parent or snapshots without a current parent.
// Size zero requests counts only. Keep all selectors fixed when using Token.
type SnapshotHistory struct {
	Kind         string
	ParentName   string
	OrphanedOnly bool
	Size         int32
	Token        string
}

// ListSnapshotHistory reads counts and a page of TableSnapshot or GraphSnapshot resources.
func (c *Client) ListSnapshotHistory(ctx context.Context, history SnapshotHistory) (*api.ListSnapshotHistoryResponse, error) {
	if (history.Kind != "TableSnapshot" && history.Kind != "GraphSnapshot") ||
		(history.OrphanedOnly && history.ParentName != "") || (!history.OrphanedOnly && strings.TrimSpace(history.ParentName) == "") {
		return nil, errors.New("expected a snapshot kind and either a parent name or orphaned-only history")
	}
	if history.Size < 0 || history.Size > 100 || len(history.Token) > 2048 || (history.Size == 0 && history.Token != "") {
		return nil, errors.New("use 1..100 for history pages or 0 without a token for counts")
	}
	page, err := call(ctx, c.catalog.ListSnapshotHistory, &api.ListSnapshotHistoryRequest{
		Namespace: c.namespace, SnapshotKind: history.Kind, ParentName: history.ParentName, OrphanedOnly: history.OrphanedOnly, PageSize: history.Size, PageToken: history.Token,
	})
	if err != nil {
		return nil, err
	}
	if err := checkPage(history.Token, page.NextPageToken, len(page.Resources), int(history.Size)); err != nil {
		return nil, err
	}
	if history.Size == 0 && page.NextPageToken != "" {
		return nil, ErrCursor
	}
	for _, r := range page.Resources {
		if err := resourceIdentity(c.namespace, r); err != nil {
			return nil, err
		}
	}
	return page, nil
}

// GetTableSnapshotProfile reads verified full-snapshot statistics.
// Optional counts distinguish an unknown statistic from a known zero.
func (c *Client) GetTableSnapshotProfile(ctx context.Context, r *Resource) (*api.GetTableSnapshotProfileResponse, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	req := &api.GetTableSnapshotProfileRequest{Namespace: c.namespace, Name: r.Name, Uid: r.Uid}
	res, err := call(ctx, c.catalog.GetTableSnapshotProfile, req)
	if err != nil {
		return nil, err
	}
	ref := res.SnapshotRef
	if ref.GetNamespace() != req.Namespace || ref.Kind != "TableSnapshot" || ref.Name != req.Name || ref.Uid != req.Uid || res.Scope != "FullSnapshot" || !digestPattern.MatchString(res.ManifestDigest) {
		return nil, ErrIdentity
	}
	return res, nil
}

// GetTableSnapshotConversionReport reads a published report by manifest and zero-based index.
// Use an empty manifest only for a failed conversion. ReportJson can be truncated.
func (c *Client) GetTableSnapshotConversionReport(ctx context.Context, r *Resource, manifest string, index uint32) (*api.ConversionReportResponse, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	if manifest != "" && !digestPattern.MatchString(manifest) {
		return nil, ErrIdentity
	}
	res, err := call(ctx, c.catalog.GetTableSnapshotConversionReport, &api.GetConversionReportRequest{
		Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ManifestDigest: manifest, ReportIndex: index,
	})
	if err != nil {
		return nil, err
	}
	if res.ManifestDigest != manifest || !digestPattern.MatchString(res.ReportDigest) || res.TotalReports <= index {
		return nil, ErrIdentity
	}
	if !validJSON([]byte(res.ReportJson)) {
		return nil, errors.New("invalid conversion report JSON")
	}
	return res, nil
}

// PreviewOptions bounds one typed row window. Zero limits use 100 rows and 1 MiB.
type PreviewOptions struct {
	RowOffset          uint64
	RowLimit, MaxBytes uint32
}

// PreviewTableSnapshot reads a bounded window from a listed file and checks its publication.
func (c *Client) PreviewTableSnapshot(ctx context.Context, r *Resource, manifest string, file *ArtifactFile, opts PreviewOptions) (*api.PreviewArtifactResponse, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	if file == nil || !digestPattern.MatchString(manifest) || !digestPattern.MatchString(file.Digest) {
		return nil, ErrIdentity
	}
	if opts.RowLimit > 100 || opts.MaxBytes > 1<<20 {
		return nil, errors.New("preview exceeds 100 rows or 1 MiB")
	}
	res, err := call(ctx, c.catalog.PreviewTableSnapshot, &api.PreviewArtifactRequest{
		Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ManifestDigest: manifest, FileIndex: file.Index, RowOffset: opts.RowOffset, RowLimit: opts.RowLimit, MaxBytes: opts.MaxBytes,
	})
	if err != nil {
		return nil, err
	}
	if res.ManifestDigest != manifest || !proto.Equal(res.File, file) {
		return nil, ErrIdentity
	}
	limit := opts.RowLimit
	if limit == 0 {
		limit = 100
	}
	if len(res.Rows) > int(limit) || (res.HasMore && (res.NextRowOffset <= opts.RowOffset || res.NextRowOffset-opts.RowOffset != uint64(len(res.Rows)))) {
		return nil, ErrCursor
	}
	return res, nil
}
