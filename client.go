// Package prokrust is a workspace-scoped Connect client for the Prokrust control API.
package prokrust

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"connectrpc.com/connect"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	rpc "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1/apiv1alpha1connect"
)

// KSATokenSource returns a Kubernetes ServiceAccount token without a Bearer prefix.
// It must be safe for concurrent calls and honor context cancellation.
type KSATokenSource func(context.Context) (string, error)

// TokenFile reads the current projected ServiceAccount token on every RPC.
func TokenFile(path string) KSATokenSource {
	return func(context.Context) (string, error) {
		token, err := os.ReadFile(path)
		return string(token), err
	}
}

// Config selects one installation and workspace. No credentials are discovered implicitly.
type Config struct {
	Origin    string // HTTPS origin without a path, e.g. https://prokrust.example.org
	Namespace string
	KSAToken  KSATokenSource

	// Optional client for custom trust roots or transport settings. Cookies and
	// redirect policies are ignored. The transport must not retry writes.
	HTTPClient *http.Client
	// RequestTimeout bounds a unary RPC (default 30 seconds).
	RequestTimeout time.Duration
	// PollInterval sets the delay between Get calls in Wait (default two seconds).
	PollInterval time.Duration
}

// Client is safe for concurrent use. Do not change its fields after construction.
type Client struct {
	Tables     *Resources
	Training   *TrainingClient
	Prediction *PredictionClient

	namespace string
	token     KSATokenSource
	catalog   rpc.CatalogServiceClient
	providers rpc.ProviderCatalogServiceClient
	licensing rpc.LicensingServiceClient

	// Share the transport but apply the per-envelope cap only to streams.
	streamCatalog    rpc.CatalogServiceClient
	streamTraining   rpc.TrainingServiceClient
	streamPrediction rpc.PredictionServiceClient
}

// ErrToken means the configured ServiceAccount token is missing or unreadable.
var ErrToken = errors.New("a Kubernetes ServiceAccount token is required")

// New constructs a client without contacting the installation.
func New(cfg Config) (*Client, error) {
	u, err := url.Parse(cfg.Origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		(u.EscapedPath() != "" && u.EscapedPath() != "/") || strings.ContainsAny(cfg.Origin, "?#") {
		return nil, errors.New("expected an HTTPS installation origin without credentials, path, query or fragment")
	}
	if strings.TrimSpace(cfg.Namespace) == "" {
		return nil, errors.New("workspace namespace is required")
	}
	if cfg.KSAToken == nil {
		return nil, ErrToken
	}
	if cfg.RequestTimeout < 0 || cfg.PollInterval < 0 {
		return nil, errors.New("timeouts and poll intervals must be positive")
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = 30 * time.Second
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 2 * time.Second
	}
	httpClient := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	if cfg.HTTPClient != nil {
		httpClient.Transport = cfg.HTTPClient.Transport
		httpClient.Timeout = cfg.HTTPClient.Timeout
	}
	base := "https://" + u.Host
	opts := []connect.ClientOption{
		connect.WithProtoJSON(),
		connect.WithInterceptors(authorize(cfg.KSAToken, cfg.RequestTimeout)),
	}
	catalog := rpc.NewCatalogServiceClient(httpClient, base, opts...)
	training := rpc.NewTrainingServiceClient(httpClient, base, opts...)
	prediction := rpc.NewPredictionServiceClient(httpClient, base, opts...)
	streamOptions := []connect.ClientOption{connect.WithProtoJSON(), connect.WithReadMaxBytes(4 << 20)}
	ns := cfg.Namespace
	return &Client{
		namespace:        ns,
		token:            cfg.KSAToken,
		streamCatalog:    rpc.NewCatalogServiceClient(httpClient, base, streamOptions...),
		streamTraining:   rpc.NewTrainingServiceClient(httpClient, base, streamOptions...),
		streamPrediction: rpc.NewPredictionServiceClient(httpClient, base, streamOptions...),
		catalog:          catalog,
		providers:        rpc.NewProviderCatalogServiceClient(httpClient, base, opts...),
		licensing:        rpc.NewLicensingServiceClient(httpClient, base, opts...),
		Tables:           &Resources{ns, catalog.GetTable, catalog.ListTables},
		Training: &TrainingClient{
			Runs:    &Runs{&Resources{ns, training.GetTrainingRun, training.ListTrainingRuns}, training.CreateTrainingRun, cfg.PollInterval},
			service: training,
		},
		Prediction: &PredictionClient{
			Runs:    &Runs{&Resources{ns, prediction.GetPredictionRun, prediction.ListPredictionRuns}, prediction.CreatePredictionRun, cfg.PollInterval},
			service: prediction,
		},
	}, nil
}

func credential(ctx context.Context, source KSATokenSource) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	token, err := source(ctx)
	if ctx.Err() != nil {
		return "", ctx.Err()
	}
	token = strings.TrimSpace(token)
	if err != nil || token == "" || strings.IndexFunc(token, func(r rune) bool { return r < 33 || r > 126 }) >= 0 {
		// A callback error may contain sensitive material.
		return "", ErrToken
	}
	return token, nil
}

func safeError(err error, token string) error {
	if err != nil && strings.Contains(err.Error(), token) {
		return connect.NewError(connect.CodeOf(err), errors.New("server or transport error contained a credential"))
	}
	return err
}

func authorize(source KSATokenSource, timeout time.Duration) connect.UnaryInterceptorFunc {
	return func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			ctx, cancel := context.WithTimeout(ctx, timeout)
			defer cancel()
			token, err := credential(ctx, source)
			if err != nil {
				return nil, err
			}
			req.Header().Set("Authorization", "Bearer "+token)
			resp, err := next(ctx, req)
			return resp, safeError(err, token)
		}
	}
}

type unary[Req, Res any] func(context.Context, *connect.Request[Req]) (*connect.Response[Res], error)

func call[Req, Res any](ctx context.Context, method unary[Req, Res], msg *Req) (*Res, error) {
	res, err := method(ctx, connect.NewRequest(msg))
	if err != nil {
		return nil, err
	}
	return res.Msg, nil
}

// GetNamespaceSetup returns the workspace setup and installed defaults.
func (c *Client) GetNamespaceSetup(ctx context.Context) (*api.GetNamespaceSetupResponse, error) {
	return call(ctx, c.catalog.GetNamespaceSetup, &api.GetNamespaceSetupRequest{Namespace: c.namespace})
}

// ListConnectorProviders discovers providers installed for this workspace.
func (c *Client) ListConnectorProviders(ctx context.Context) (*api.ListConnectorProvidersResponse, error) {
	return call(ctx, c.providers.ListConnectorProviders, &api.ListConnectorProvidersRequest{Namespace: c.namespace})
}

// GetPredictionQuery reads the named prediction query.
func (c *Client) GetPredictionQuery(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetPredictionQuery, c.namespace, name)
}

// GetSnapshotPreparation reads the named preparation.
func (c *Client) GetSnapshotPreparation(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, c.catalog.GetSnapshotPreparation, c.namespace, name)
}
