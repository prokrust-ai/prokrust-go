package prokrust

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"regexp"
	"time"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

// ArtifactFile identifies a file within a specific manifest.
type ArtifactFile = api.ArtifactFile

// ErrDownload indicates invalid metadata, an invalid byte sequence or a failed checksum.
var ErrDownload = errors.New("invalid artifact download")

var digestPattern = regexp.MustCompile("^sha256:[a-f0-9]{64}$")

// ListTableSnapshotFiles reads one file page. Start at offset 0 and use
// NextOffset while HasMore. Keep each file paired with its ManifestDigest.
func (c *Client) ListTableSnapshotFiles(ctx context.Context, snapshot *Resource, offset, size uint32) (*api.ListArtifactFilesResponse, error) {
	return artifactFiles(ctx, c.namespace, snapshot, offset, size, c.catalog.ListTableSnapshotFiles)
}

// DownloadTableSnapshotFile returns verified bytes from a listed table snapshot file.
func (c *Client) DownloadTableSnapshotFile(ctx context.Context, snapshot *Resource, manifest string, file *ArtifactFile) ([]byte, error) {
	return c.download(ctx, snapshot, manifest, file, c.streamCatalog.DownloadTableSnapshotFile)
}

// DownloadPredictionRunFile returns verified bytes from a file listed by Prediction.Files.
func (c *Client) DownloadPredictionRunFile(ctx context.Context, run *Resource, manifest string, file *ArtifactFile) ([]byte, error) {
	return c.download(ctx, run, manifest, file, c.streamPrediction.DownloadPredictionRunFile)
}

func (c *Client) download(ctx context.Context, r *Resource, manifest string, file *ArtifactFile, method serverStream[api.DownloadArtifactFileRequest, api.DownloadArtifactFileResponse]) ([]byte, error) {
	if err := resourceIdentity(c.namespace, r); err != nil {
		return nil, err
	}
	if r.DeletionTimestamp != "" {
		return nil, ErrDeleting
	}
	if file == nil || !digestPattern.MatchString(manifest) || !digestPattern.MatchString(file.Digest) || file.SizeBytes > 16<<20 {
		return nil, fmt.Errorf("%w: expected SHA-256 identities and a file up to 16 MiB", ErrDownload)
	}
	req := &api.DownloadArtifactFileRequest{Namespace: c.namespace, Name: r.Name, Uid: r.Uid, ManifestDigest: manifest, FileIndex: file.Index}
	size, digest := file.SizeBytes, file.Digest
	filename, mediaType := file.Filename, file.MediaType
	data := make([]byte, 0, int(size))
	seen := false
	err := receive(ctx, c, method, req, 5*time.Minute, func(chunk *api.DownloadArtifactFileResponse) (bool, error) {
		actual := chunk.File
		if chunk.ManifestDigest != manifest || actual == nil || actual.Index != req.FileIndex || actual.SizeBytes != size ||
			actual.Digest != digest || actual.Filename != filename || actual.MediaType != mediaType {
			return false, fmt.Errorf("%w: manifest or file identity changed", ErrDownload)
		}
		if chunk.Offset != uint64(len(data)) || len(chunk.Data) > 64<<10 || uint64(len(data)+len(chunk.Data)) > size ||
			(len(chunk.Data) == 0 && (seen || size != 0)) {
			return false, fmt.Errorf("%w: invalid chunk size or offset", ErrDownload)
		}
		seen = true
		data = append(data, chunk.Data...)
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	if !seen || uint64(len(data)) != size || fmt.Sprintf("sha256:%x", sha256.Sum256(data)) != digest {
		return nil, fmt.Errorf("%w: incomplete file or checksum mismatch", ErrDownload)
	}
	return data, nil
}
