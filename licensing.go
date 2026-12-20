package prokrust

import (
	"context"
	"errors"
	"strings"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

// LicenseScope must be explicit. The zero value is invalid.
type LicenseScope = api.LicenseReportScope

const (
	NamespaceScope    = api.LicenseReportScope_LICENSE_REPORT_SCOPE_NAMESPACE
	InstallationScope = api.LicenseReportScope_LICENSE_REPORT_SCOPE_INSTALLATION
)

func (c *Client) licenseNamespace(scope LicenseScope) (string, error) {
	switch scope {
	case NamespaceScope:
		return c.namespace, nil
	case InstallationScope:
		return "", nil
	default:
		return "", errors.New("select NamespaceScope or InstallationScope")
	}
}

// GetLicenseStatus reads the published report. Keep SnapshotId for the workload listing.
func (c *Client) GetLicenseStatus(ctx context.Context, scope LicenseScope) (*api.LicenseStatus, error) {
	ns, err := c.licenseNamespace(scope)
	if err != nil {
		return nil, err
	}
	res, err := call(ctx, c.licensing.GetLicenseStatus, &api.GetLicenseStatusRequest{Namespace: ns, Scope: scope})
	if err != nil {
		return nil, err
	}
	s := res.Status
	if s.GetScope() != scope || s.Namespace != ns || strings.TrimSpace(s.SnapshotId) == "" {
		return nil, ErrIdentity
	}
	return s, nil
}

// ListLicenseWorkloads reads one report page. Pass the same expectedSnapshotID
// and scope for each page. Aborted means the report changed.
func (c *Client) ListLicenseWorkloads(ctx context.Context, scope LicenseScope, expectedSnapshotID string, size uint32, token string) (*api.ListLicenseWorkloadsResponse, error) {
	ns, err := c.licenseNamespace(scope)
	if err != nil {
		return nil, err
	}
	if size > 500 || len(token) > 2048 || len(expectedSnapshotID) > 128 {
		return nil, errors.New("license report request exceeds server limits")
	}
	res, err := call(ctx, c.licensing.ListLicenseWorkloads, &api.ListLicenseWorkloadsRequest{
		Scope: scope, Namespace: ns, ExpectedSnapshotId: expectedSnapshotID, PageSize: size, PageToken: token,
	})
	if err != nil {
		return nil, err
	}
	if res.Scope != scope || res.Namespace != ns || strings.TrimSpace(res.SnapshotId) == "" || (expectedSnapshotID != "" && res.SnapshotId != expectedSnapshotID) {
		return nil, ErrIdentity
	}
	if size == 0 {
		size = 100
	}
	if err := checkPage(token, res.NextPageToken, len(res.Workloads), int(size)); err != nil {
		return nil, err
	}
	for _, w := range res.Workloads {
		if strings.TrimSpace(w.GetNamespace()) == "" || (scope == NamespaceScope && w.Namespace != ns) || strings.TrimSpace(w.Kind) == "" || strings.TrimSpace(w.Name) == "" || strings.TrimSpace(w.Uid) == "" {
			return nil, ErrIdentity
		}
	}
	return res, nil
}

// GetLicenseActivation reads installation activation status. Requires InstallationScope
// and administrative read access. Never log the returned DNS challenge.
func (c *Client) GetLicenseActivation(ctx context.Context, scope LicenseScope) (*api.GetLicenseActivationResponse, error) {
	if scope != InstallationScope {
		return nil, errors.New("activation status requires InstallationScope")
	}
	res, err := call(ctx, c.licensing.GetLicenseActivation, &api.GetLicenseActivationRequest{})
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(res.Uid) == "" || strings.TrimSpace(res.ResourceVersion) == "" {
		return nil, ErrIdentity
	}
	return res, nil
}
