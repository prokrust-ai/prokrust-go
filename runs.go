package prokrust

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/prokrust-ai/prokrust-go/model"
	"google.golang.org/protobuf/types/known/structpb"
)

var (
	// ErrUnsafeNumber indicates a number outside the exact integer range of protobuf Struct.
	ErrUnsafeNumber = errors.New("spec integer outside ±9007199254740991")
	// ErrRunFailed means the current run reached Failed or Cancelled. Inspect its returned status.
	ErrRunFailed = errors.New("run did not succeed")
	// ErrDeleting means deletion is in progress.
	ErrDeleting = errors.New("resource is being deleted")
)

// Runs provides common operations for TrainingRun and PredictionRun resources.
type Runs struct {
	*Resources
	create       unary[api.CreateResourceRequest, Resource]
	pollInterval time.Duration
}

// Create submits one TrainingRun. Read by name before retrying an uncertain write.
func (r *TrainingClient) Create(ctx context.Context, name string, spec model.TrainingRunSpec) (*Resource, error) {
	return submit(ctx, r.create, r.namespace, name, spec, false)
}

// Create submits one PredictionRun against the selected model and snapshot.
func (r *PredictionClient) Create(ctx context.Context, name string, spec model.PredictionRunSpec) (*Resource, error) {
	return submit(ctx, r.create, r.namespace, name, spec, false)
}

// Only the advisory preview returns an unpersisted resource without a UID.
func submit(ctx context.Context, method unary[api.CreateResourceRequest, Resource], namespace, name string, spec model.Model, preview bool) (*Resource, error) {
	if strings.TrimSpace(name) == "" {
		return nil, ErrIdentity
	}
	payload, err := specObject(spec)
	if err != nil {
		return nil, err
	}
	resource, err := call(ctx, method, &api.CreateResourceRequest{Namespace: namespace, Name: name, Spec: payload})
	if err != nil {
		return nil, fmt.Errorf("submit %s/%s: %w", namespace, name, err)
	}
	uid := resource.GetUid()
	if resource.GetNamespace() != namespace || resource.GetName() != name ||
		(preview && uid != "") || (!preview && strings.TrimSpace(uid) == "") {
		return nil, fmt.Errorf("submit %s/%s: %w", namespace, name, ErrIdentity)
	}
	return resource, nil
}

func specObject(spec model.Model) (*structpb.Struct, error) {
	if spec == nil {
		return nil, errors.New("a CRD spec object is required")
	}
	// Normalize nested maps, slices and named numeric types before structpb
	// converts their numbers to doubles. Never round very large JSON integers.
	raw, err := model.Marshal(spec)
	if err != nil {
		return nil, fmt.Errorf("invalid spec: %w", err)
	}
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil {
		return nil, err
	}
	if err := checkNumbers(fields); err != nil {
		return nil, err
	}
	return structpb.NewStruct(fields)
}

const maxSafeInteger = 1<<53 - 1

func checkNumbers(value any) error {
	switch v := value.(type) {
	case json.Number:
		f, err := v.Float64()
		if err != nil || math.Abs(f) > maxSafeInteger {
			return ErrUnsafeNumber
		}
	case map[string]any:
		for _, item := range v {
			if err := checkNumbers(item); err != nil {
				return err
			}
		}
	case []any:
		for _, item := range v {
			if err := checkNumbers(item); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *Runs) validate(run *Resource) error {
	if run.GetNamespace() != r.namespace || run.GetName() == "" || run.GetUid() == "" {
		return ErrIdentity
	}
	if run.GetDeletionTimestamp() != "" {
		return ErrDeleting
	}
	return nil
}

// Wait polls Get for the supplied UID. It returns the last known resource
// alongside any error. Without a context deadline Wait stops after 15 minutes.
// Canceling the context only stops the local wait.
func (r *Runs) Wait(ctx context.Context, run *Resource) (*Resource, error) {
	if err := r.validate(run); err != nil {
		return run, err
	}
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 15*time.Minute)
		defer cancel()
	}
	name, uid := run.Name, run.Uid
	for {
		current, err := r.Get(ctx, name)
		if err != nil {
			return run, err
		}
		if current.Uid != uid {
			return run, ErrIdentity
		}
		run = current
		if err := r.validate(run); err != nil {
			return run, err
		}
		status := run.Status.GetFields()
		if run.Generation > 0 && run.Generation <= maxSafeInteger &&
			status["observedGeneration"].GetNumberValue() == float64(run.Generation) {
			switch phase := status["phase"].GetStringValue(); phase {
			case "Succeeded":
				return run, nil
			case "Failed", "Cancelled":
				return run, fmt.Errorf("%w: %s/%s %s", ErrRunFailed, run.Namespace, name, phase)
			case "Deleting":
				return run, ErrDeleting
			}
		}
		select {
		case <-ctx.Done():
			return run, ctx.Err()
		case <-time.After(r.pollInterval):
		}
	}
}
