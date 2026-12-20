package prokrust_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	sdk "github.com/prokrust-ai/prokrust-go"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	rpc "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1/apiv1alpha1connect"
)

const fakeToken = "synthetic-ksa-token"

func fixedToken(context.Context) (string, error) { return fakeToken, nil }

func testClient(t *testing.T, handler http.Handler, source sdk.KSATokenSource) *sdk.Client {
	t.Helper()
	server := httptest.NewTLSServer(handler)
	t.Cleanup(server.Close)
	httpClient := server.Client()
	httpClient.Jar, _ = cookiejar.New(nil)
	client, err := sdk.New(sdk.Config{
		Origin: server.URL + "/", Namespace: "team", KSAToken: source, HTTPClient: httpClient,
		PollInterval: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestConfiguration(t *testing.T) {
	for _, origin := range []string{"", "http://example.org", "https://u:p@host", "https://host/ui", "https://host?foo", "https://host#bar", "https:///path"} {
		if _, err := sdk.New(sdk.Config{Origin: origin, Namespace: "ns", KSAToken: fixedToken}); err == nil {
			t.Errorf("accepted %q", origin)
		}
	}
	if _, err := sdk.New(sdk.Config{Origin: "https://host", Namespace: "ns"}); !errors.Is(err, sdk.ErrToken) {
		t.Fatal(err)
	}
	if _, err := sdk.New(sdk.Config{Origin: "https://host", KSAToken: fixedToken}); err == nil {
		t.Fatal("empty namespace")
	}
}

func TestMissingTokenNeverSends(t *testing.T) {
	for _, src := range []sdk.KSATokenSource{
		sdk.TokenFile(filepath.Join(t.TempDir(), "missing")),
		func(context.Context) (string, error) { return "", errors.New(fakeToken) },
		func(context.Context) (string, error) { return "   \n", nil },
		func(context.Context) (string, error) { return "Bearer " + fakeToken, nil },
	} {
		c := testClient(t, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("unexpected network call") }), src)
		_, err := c.Tables.Get(t.Context(), "events")
		if !errors.Is(err, sdk.ErrToken) || strings.Contains(err.Error(), fakeToken) {
			t.Fatalf("unexpected error %v", err)
		}
	}
}

type tableService struct {
	rpc.UnimplementedCatalogServiceHandler
	tokenPath string
	calls     atomic.Int32
}

func (s *tableService) ListTables(_ context.Context, req *connect.Request[api.ListResourcesRequest]) (*connect.Response[api.ListResourcesResponse], error) {
	n := s.calls.Add(1)
	if req.Header().Get("Authorization") != fmt.Sprintf("Bearer projected-%d", n) ||
		req.Msg.Namespace != "team" || req.Msg.PageSize != 1 || req.Header().Get("Cookie") != "" {
		return nil, connect.NewError(connect.CodePermissionDenied, errors.New("bad credentials or workspace"))
	}
	page := &api.ListResourcesResponse{Resources: []*api.Resource{{Namespace: "team", Name: fmt.Sprintf("row-%d", n), Uid: fmt.Sprintf("uid-%d", n)}}}
	if n == 1 {
		page.NextPageToken = "opaque+token=/=="
		if err := os.WriteFile(s.tokenPath, []byte("projected-2\n"), 0600); err != nil {
			return nil, err
		}
	} else if req.Msg.PageToken != "opaque+token=/==" {
		return nil, connect.NewError(connect.CodeInvalidArgument, errors.New("cursor changed"))
	}
	resp := connect.NewResponse(page)
	resp.Header().Set("Set-Cookie", "session=test; Path=/")
	return resp, nil
}

func TestPagingAndRotation(t *testing.T) {
	for _, limit := range []int{1, 2} {
		path := filepath.Join(t.TempDir(), "projected")
		if err := os.WriteFile(path, []byte("projected-1"), 0600); err != nil {
			t.Fatal(err)
		}
		service := &tableService{tokenPath: path}
		mux := http.NewServeMux()
		mux.Handle(rpc.NewCatalogServiceHandler(service, connect.WithRequireConnectProtocolHeader()))
		c := testClient(t, mux, sdk.TokenFile(path))
		var count int
		for row, err := range c.Tables.All(t.Context(), 1) {
			if err != nil {
				t.Fatal(err)
			}
			count++
			if row.Name != fmt.Sprintf("row-%d", count) {
				t.Fatal(row.Name)
			}
			if count == limit {
				break
			}
		}
		if count != limit || int(service.calls.Load()) != limit {
			t.Fatal("unexpected page count")
		}
	}
}

func TestNoRedirectOrTokenLeak(t *testing.T) {
	var calls atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if strings.HasPrefix(r.URL.Path, "/auth/") {
			t.Error("followed login redirect")
		}
		if strings.HasSuffix(r.URL.Path, "/GetTable") {
			http.Redirect(w, r, "/auth/login", http.StatusTemporaryRedirect)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprintf(w, `{"code":"unauthenticated","message":"expired %s"}`, fakeToken)
	}), fixedToken)
	if _, err := c.Tables.Get(t.Context(), "events"); err == nil {
		t.Fatal("accepted redirect")
	}
	_, err := c.Training.Get(t.Context(), "run")
	if connect.CodeOf(err) != connect.CodeUnauthenticated || strings.Contains(err.Error(), fakeToken) {
		t.Fatal(err)
	}
	if calls.Load() != 2 {
		t.Fatal("unexpected request count")
	}
}

func TestConcurrentCredentials(t *testing.T) {
	type identity struct{}
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req api.GetResourceRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if r.Header.Get("Authorization") != "Bearer ksa-"+req.Name {
			t.Error("cross-request identity mismatch")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"namespace":"team","name":"%s","uid":"uid"}`, req.Name)
	}), func(ctx context.Context) (string, error) { return "ksa-" + ctx.Value(identity{}).(string), nil })
	var group sync.WaitGroup
	for i := range 12 {
		group.Go(func() {
			name := fmt.Sprintf("events-%d", i)
			if _, err := c.Tables.Get(context.WithValue(t.Context(), identity{}, name), name); err != nil {
				t.Error(err)
			}
		})
	}
	group.Wait()
}

func TestListingErrors(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		code   connect.Code
		target error
	}{
		{403, `{"code":"permission_denied","message":"needs reader"}`, connect.CodePermissionDenied, nil},
		{400, `{"code":"out_of_range","message":"expired"}`, connect.CodeOutOfRange, sdk.ErrStalePage},
		{200, `{"nextPageToken":"same"}`, connect.CodeUnknown, sdk.ErrCursor},
	} {
		c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(tc.status)
			fmt.Fprint(w, tc.body)
		}), fixedToken)
		_, err := c.Tables.List(t.Context(), 0, "same")
		if connect.CodeOf(err) != tc.code || tc.target != nil && !errors.Is(err, tc.target) {
			t.Fatal(err)
		}
	}
}
