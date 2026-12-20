package prokrust

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"strings"
	"unicode/utf8"

	"connectrpc.com/connect"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/prokrust-ai/prokrust-go/model"
)

// CreateTable submits a Table spec including a connection reference and a versioned source selector.
func (c *Client) CreateTable(ctx context.Context, name string, spec model.TableSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateTable, c.namespace, name, spec, false)
}

// CreateGraph submits a Graph spec in this workspace.
func (c *Client) CreateGraph(ctx context.Context, name string, spec model.GraphSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateGraph, c.namespace, name, spec, false)
}

// GetGraph reads a Graph by name.
func (c *Client) GetGraph(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetGraph, c.namespace, name)
}

// CreatePredictionQuery submits a PredictionQuery spec for a graph.
func (c *Client) CreatePredictionQuery(ctx context.Context, name string, spec model.PredictionQuerySpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreatePredictionQuery, c.namespace, name, spec, false)
}

// PreviewSnapshotPreparation returns an advisory resource without a UID. It
// does not persist a preparation, bind its inputs or reserve resources.
func (c *Client) PreviewSnapshotPreparation(ctx context.Context, name string, spec model.SnapshotPreparationSpec) (*Resource, error) {
	return submit(ctx, c.catalog.PreviewSnapshotPreparation, c.namespace, name, spec, true)
}

// CreateSnapshotPreparation submits a preparation for asynchronous reconciliation.
func (c *Client) CreateSnapshotPreparation(ctx context.Context, name string, spec model.SnapshotPreparationSpec) (*Resource, error) {
	return submit(ctx, c.catalog.CreateSnapshotPreparation, c.namespace, name, spec, false)
}

// ConnectionType identifies a registered connection from ListConnectorProviders.
type ConnectionType = api.ConnectionType

// SourceEntry describes a source. A selectable entry can also have children.
type SourceEntry struct {
	DisplayName       string         `json:"displayName"`
	Category          string         `json:"category"`
	Selector          model.Selector `json:"-"`
	Selectable        bool           `json:"selectable"`
	CanBrowseChildren *bool          `json:"canBrowseChildren"`
}

// SourcePage includes the original connector ProtoJSON for usage and extension fields.
type SourcePage struct {
	Entries       []SourceEntry   `json:"entries"`
	NextPageToken []byte          `json:"nextPageToken"`
	ResponseJSON  json.RawMessage `json:"-"`
}

const (
	selectorLimit   = 64 << 10
	connectionLimit = 256 << 10
)

func validJSON(data []byte) bool {
	return utf8.Valid(data) && json.Valid(data) && bytes.TrimSpace(data)[0] == '{'
}

func selectorInput(kind *ConnectionType, selector model.Selector) (*api.SourceSelector, error) {
	data, err := model.Marshal(selector)
	if err != nil {
		return nil, err
	}
	expected := selector.ConnectionType()
	if len(data) > selectorLimit || expected.Kind != kind.Kind || expected.ApiVersion != kind.ApiVersion {
		return nil, errors.New("selector exceeds 64 KiB or belongs to a different connection type")
	}
	return &api.SourceSelector{SchemaVersion: selector.SchemaVersion(), ConfigJson: data}, nil
}

func validType(kind *ConnectionType) bool {
	return strings.TrimSpace(kind.GetApiVersion()) != "" && strings.TrimSpace(kind.GetKind()) != ""
}

func (c *Client) checkConnection(resource *Resource, name string) error {
	if resource.GetNamespace() != c.namespace || resource.GetName() != name || strings.TrimSpace(name) == "" || strings.TrimSpace(resource.GetUid()) == "" {
		return ErrIdentity
	}
	return nil
}

// CreateSourceConnection infers the registered API version and kind from the concrete spec.
func (c *Client) CreateSourceConnection(ctx context.Context, name string, input model.ConnectionSpec) (*Resource, error) {
	if strings.TrimSpace(name) == "" {
		return nil, ErrIdentity
	}
	spec, err := model.Marshal(input)
	if err != nil {
		return nil, err
	}
	if len(spec) > connectionLimit {
		return nil, errors.New("connection spec exceeds 256 KiB")
	}
	kind := input.ConnectionType()
	obj, err := call(ctx, c.providers.CreateSourceConnection, &api.CreateSourceConnectionRequest{Namespace: c.namespace, Type: kind, Name: name, SpecJson: spec})
	if err != nil {
		return nil, err
	}
	if err := c.checkConnection(obj, name); err != nil {
		return nil, err
	}
	return obj, nil
}

// GetSourceConnection reads a registered type by name in the current workspace.
func (c *Client) GetSourceConnection(ctx context.Context, kind *ConnectionType, name string) (*Resource, error) {
	if !validType(kind) || strings.TrimSpace(name) == "" {
		return nil, ErrIdentity
	}
	obj, err := call(ctx, c.providers.GetSourceConnection, &api.GetSourceConnectionRequest{Namespace: c.namespace, Type: kind, Name: name})
	if err != nil {
		return nil, err
	}
	if err := c.checkConnection(obj, name); err != nil {
		return nil, err
	}
	return obj, nil
}

// ListSourceConnections reads one page. Pass zero for the server default or 1–12.
func (c *Client) ListSourceConnections(ctx context.Context, kind *ConnectionType, size uint32, token string) (*api.ListSourceConnectionsResponse, error) {
	if !validType(kind) {
		return nil, ErrIdentity
	}
	if size > 12 || len(token) > 4096 {
		return nil, errors.New("connection page size or continuation exceeds server limits")
	}
	page, err := call(ctx, c.providers.ListSourceConnections, &api.ListSourceConnectionsRequest{Namespace: c.namespace, Type: kind, PageSize: size, ContinueToken: token})
	if connect.CodeOf(err) == connect.CodeOutOfRange {
		return nil, fmt.Errorf("%w: %w", ErrStalePage, err)
	}
	if err != nil {
		return nil, err
	}
	if token != "" && page.ContinueToken == token {
		return nil, ErrCursor
	}
	for _, item := range page.Connections {
		if err := c.checkConnection(item, item.GetName()); err != nil {
			return nil, err
		}
	}
	return page, nil
}

// AllSourceConnections lazily follows opaque Kubernetes continuation tokens.
func (c *Client) AllSourceConnections(ctx context.Context, kind *ConnectionType, size uint32) iter.Seq2[*Resource, error] {
	return iterate(ctx, func(token string) ([]*Resource, string, error) {
		page, err := c.ListSourceConnections(ctx, kind, size, token)
		return page.GetConnections(), page.GetContinueToken(), err
	})
}

func (c *Client) connectionRef(kind *ConnectionType, resource *Resource) (*api.SourceConnectionRef, error) {
	if !validType(kind) || c.checkConnection(resource, resource.GetName()) != nil {
		return nil, ErrIdentity
	}
	if resource.DeletionTimestamp != "" {
		return nil, ErrDeleting
	}
	return &api.SourceConnectionRef{Type: kind, Name: resource.Name, Uid: resource.Uid}, nil
}

func discovery(response *api.ConnectorDiscoveryResponse, err error) (json.RawMessage, error) {
	if err != nil {
		return nil, err
	}
	if !validJSON(response.GetResponseJson()) {
		return nil, errors.New("invalid connector ProtoJSON response")
	}
	return response.ResponseJson, nil
}

// ProbeSourceConnection probes the exact connection UID and returns connector
// ProtoJSON. Inspect the usable field even when the RPC succeeds.
func (c *Client) ProbeSourceConnection(ctx context.Context, kind *ConnectionType, resource *Resource) (json.RawMessage, error) {
	ref, err := c.connectionRef(kind, resource)
	if err != nil {
		return nil, err
	}
	return discovery(call(ctx, c.providers.ProbeSourceConnection, &api.ProbeSourceConnectionRequest{Namespace: c.namespace, Connection: ref}))
}

// BrowseConnectorSources reads one page. Use a nil parent to browse the root,
// size 0–1000 and the previous page's opaque NextPageToken, or nil initially.
func (c *Client) BrowseConnectorSources(ctx context.Context, kind *ConnectionType, resource *Resource, parent model.Selector, size uint32, token []byte) (*SourcePage, error) {
	ref, err := c.connectionRef(kind, resource)
	if err != nil {
		return nil, err
	}
	if size > 1000 || len(token) > selectorLimit {
		return nil, errors.New("browse page size or token exceeds server limits")
	}
	req := &api.BrowseConnectorSourcesRequest{Namespace: c.namespace, Connection: ref, PageSize: size, PageToken: token}
	if parent != nil {
		req.Parent, err = selectorInput(kind, parent)
		if err != nil {
			return nil, err
		}
	}
	data, err := discovery(call(ctx, c.providers.BrowseConnectorSources, req))
	if err != nil {
		return nil, err
	}
	var raw struct {
		Entries []struct {
			SourceEntry
			Input *struct {
				SchemaVersion string `json:"schemaVersion"`
				Config        []byte `json:"canonicalJson"`
			} `json:"selector"`
		} `json:"entries"`
		NextPageToken []byte `json:"nextPageToken"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, errors.New("invalid connector source page")
	}
	page := &SourcePage{NextPageToken: raw.NextPageToken, ResponseJSON: data}
	if len(token) > 0 && bytes.Equal(page.NextPageToken, token) {
		return nil, ErrCursor
	}
	for _, entry := range raw.Entries {
		if input := entry.Input; input != nil {
			if len(input.Config) > selectorLimit || !validJSON(input.Config) {
				return nil, errors.New("invalid selector")
			}
			entry.Selector, err = model.DecodeSelector(kind, input.SchemaVersion, input.Config)
			if err != nil {
				return nil, err
			}
		} else if entry.Selectable || (entry.CanBrowseChildren != nil && *entry.CanBrowseChildren) {
			return nil, errors.New("missing selector")
		}
		page.Entries = append(page.Entries, entry.SourceEntry)
	}
	return page, nil
}

// InspectConnectorSource inspects an advertised selector against the pinned
// connection, preserving the connector's ProtoJSON and integer strings.
func (c *Client) InspectConnectorSource(ctx context.Context, kind *ConnectionType, resource *Resource, selector model.Selector) (json.RawMessage, error) {
	ref, err := c.connectionRef(kind, resource)
	if err != nil {
		return nil, err
	}
	input, err := selectorInput(kind, selector)
	if err != nil {
		return nil, err
	}
	return discovery(call(ctx, c.providers.InspectConnectorSource, &api.InspectConnectorSourceRequest{Namespace: c.namespace, Connection: ref, Selector: input}))
}
