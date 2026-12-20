package prokrust

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"

	"connectrpc.com/connect"
	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
)

// Resource holds the identity, CRD spec and observed status returned by Prokrust.
type Resource = api.Resource

var (
	// ErrIdentity indicates a missing or mismatched namespace, name, UID or required version.
	ErrIdentity = errors.New("resource identity missing or changed")
	// ErrStalePage means the cursor expired. Restart the listing explicitly.
	ErrStalePage = errors.New("listing expired, restart from the first page")
	// ErrCursor indicates a repeated or non-advancing cursor.
	ErrCursor = errors.New("listing did not advance")
)

func resourceIdentity(ns string, r *Resource) error {
	if r.GetNamespace() != ns || strings.TrimSpace(r.GetName()) == "" || strings.TrimSpace(r.GetUid()) == "" {
		return ErrIdentity
	}
	return nil
}

// Resources provides read access to one kind of resource.
type Resources struct {
	namespace string
	get       unary[api.GetResourceRequest, Resource]
	list      unary[api.ListResourcesRequest, api.ListResourcesResponse]
}

func get(ctx context.Context, method unary[api.GetResourceRequest, Resource], ns, name string) (*Resource, error) {
	if strings.TrimSpace(name) == "" {
		return nil, ErrIdentity
	}
	obj, err := call(ctx, method, &api.GetResourceRequest{Namespace: ns, Name: name})
	if err == nil && (obj.GetNamespace() != ns || obj.GetName() != name || strings.TrimSpace(obj.GetUid()) == "") {
		return nil, ErrIdentity
	}
	return obj, err
}

// Get reads one resource by name.
func (r *Resources) Get(ctx context.Context, name string) (*Resource, error) {
	return get(ctx, r.get, r.namespace, name)
}

// List fetches one page. Use size zero for the server default and an empty token to start.
func (r *Resources) List(ctx context.Context, size int32, token string) (*api.ListResourcesResponse, error) {
	return resourcePage(ctx, r.namespace, r.list, size, token)
}

func resourcePage(ctx context.Context, namespace string, method unary[api.ListResourcesRequest, api.ListResourcesResponse], size int32, token string) (*api.ListResourcesResponse, error) {
	if size < 0 || size > 500 {
		return nil, errors.New("page size must be 0..500")
	}
	page, err := call(ctx, method, &api.ListResourcesRequest{Namespace: namespace, PageSize: size, PageToken: token})
	if connect.CodeOf(err) == connect.CodeOutOfRange {
		return nil, fmt.Errorf("%w: %w", ErrStalePage, err)
	}
	if err != nil {
		return nil, err
	}
	if size == 0 {
		size = 100
	}
	if err := checkPage(token, page.NextPageToken, len(page.Resources), int(size)); err != nil {
		return nil, err
	}
	for _, resource := range page.Resources {
		if err := resourceIdentity(namespace, resource); err != nil {
			return nil, err
		}
	}
	return page, nil
}

func checkPage(token, next string, count, limit int) error {
	if (next != "" && next == token) || count > limit {
		return ErrCursor
	}
	return nil
}

// All yields resources lazily, stopping at the first error or when the caller breaks.
func (r *Resources) All(ctx context.Context, size int32) iter.Seq2[*Resource, error] {
	return iterate(ctx, func(token string) ([]*Resource, string, error) {
		page, err := r.List(ctx, size, token)
		return page.GetResources(), page.GetNextPageToken(), err
	})
}

func iterate(ctx context.Context, fetch func(string) ([]*Resource, string, error)) iter.Seq2[*Resource, error] {
	return func(yield func(*Resource, error) bool) {
		seen := make(map[string]bool)
		token := ""
		for {
			items, next, err := fetch(token)
			if err != nil {
				yield(nil, err)
				return
			}
			token = next
			if seen[token] {
				yield(nil, ErrCursor)
				return
			}
			for _, obj := range items {
				if err := ctx.Err(); err != nil {
					yield(nil, err)
					return
				}
				if !yield(obj, nil) {
					return
				}
			}
			if token == "" {
				return
			}
			seen[token] = true
		}
	}
}
