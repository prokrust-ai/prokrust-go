// Package model provides resource specifications and source selectors generated
// from the public Prokrust CRDs and connector descriptors. The API server remains
// authoritative for admission, permissions, and cross-resource constraints.
package model

import (
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"

	api "github.com/prokrust-ai/prokrust-go/gen/prokrust/api/v1alpha1"
	"github.com/santhosh-tekuri/jsonschema/v6"
)

// Ptr sets optional fields, including explicit false, zero, and empty strings.
func Ptr[T any](v T) *T { return &v }

// Model is a generated type with a registered schema.
type Model interface{ modelName() string }

// Spec is a complete resource specification.
type Spec interface {
	Model
	resourceSpec()
}

type ConnectionType = api.ConnectionType

// ConnectionSpec binds each provider's configuration to its registered type.
type ConnectionSpec interface {
	Spec
	ConnectionType() *ConnectionType
}

// Selector identifies a source in one provider's versioned schema.
type Selector interface {
	Model
	ConnectionType() *ConnectionType
	SchemaVersion() string
}

//go:embed schemas.gen.json
var schemas []byte

var validators = sync.OnceValues(func() (map[string]*jsonschema.Schema, error) {
	var defs map[string]any
	if err := json.Unmarshal(schemas, &defs); err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	all := make(map[string]*jsonschema.Schema, len(defs))
	for name, def := range defs {
		uri := "urn:prokrust:" + name
		if err := compiler.AddResource(uri, def); err != nil {
			return nil, err
		}
		schema, err := compiler.Compile(uri)
		if err != nil {
			return nil, err
		}
		all[name] = schema
	}
	return all, nil
})

func check(name string, data []byte) error {
	all, err := validators()
	if err != nil {
		return err
	}
	var doc any
	if err := json.Unmarshal(data, &doc); err != nil {
		return fmt.Errorf("invalid %s document", name)
	}
	if err := all[name].Validate(doc); err != nil {
		// Never include submitted configuration or credentials in errors.
		var problem *jsonschema.ValidationError
		if errors.As(err, &problem) {
			for len(problem.Causes) > 0 {
				problem = problem.Causes[0]
			}
			return fmt.Errorf("invalid %s at /%s (%s)", name, strings.Join(problem.InstanceLocation, "/"), strings.Join(problem.ErrorKind.KeywordPath(), "/"))
		}
		return fmt.Errorf("invalid %s", name)
	}
	return nil
}

func missing(v Model) bool {
	return v == nil || (reflect.ValueOf(v).Kind() == reflect.Pointer && reflect.ValueOf(v).IsNil())
}

// Marshal validates the complete spec or selector and encodes it for the SDK.
func Marshal(v Model) ([]byte, error) {
	if missing(v) {
		return nil, errors.New("missing model")
	}
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if err = check(v.modelName(), data); err != nil {
		return nil, err
	}
	return data, nil
}

// Validate checks local structural and provider-specific constraints.
func Validate(v Model) error { _, err := Marshal(v); return err }

// Decode reads a typed spec from a resource, checking the wire object before
// decoding so unknown or missing fields cannot silently change an update.
func Decode[T Spec](r *api.Resource) (T, error) {
	var value T
	if r.GetSpec() == nil {
		return value, errors.New("missing resource spec")
	}
	data, err := r.Spec.MarshalJSON()
	if err != nil {
		return value, err
	}
	if missing(value) {
		// Also accept pointer type parameters.
		if reflect.TypeFor[T]().Kind() != reflect.Pointer {
			return value, errors.New("use a concrete spec type")
		}
		reflect.ValueOf(&value).Elem().Set(reflect.New(reflect.TypeFor[T]().Elem()))
	}
	if err = check(value.modelName(), data); err != nil {
		return value, err
	}
	err = json.Unmarshal(data, &value)
	return value, err
}

// DecodeSelector validates the identity and schema of a browsed selector.
func DecodeSelector(kind *ConnectionType, version string, data []byte) (Selector, error) {
	selector := newSelector(kind.GetKind())
	if selector == nil || selector.ConnectionType().ApiVersion != kind.GetApiVersion() || selector.SchemaVersion() != version {
		return nil, errors.New("unexpected selector type or schema version")
	}
	if err := check(selector.modelName(), data); err != nil {
		return nil, err
	}
	if err := json.Unmarshal(data, selector); err != nil {
		return nil, err
	}
	return selector, nil
}

// TableSource derives the connection kind and API and selector versions from
// the concrete selector, preventing mismatched references.
type TableSource struct {
	ConnectionName string
	Selector       Selector
}

type sourceWire struct {
	Connection struct {
		APIVersion string `json:"apiVersion"`
		Kind       string `json:"kind"`
		Name       string `json:"name"`
	} `json:"connectionRef"`
	Selector struct {
		SchemaVersion string          `json:"schemaVersion"`
		Config        json.RawMessage `json:"config"`
	} `json:"selector"`
}

func (s TableSource) MarshalJSON() ([]byte, error) {
	data, err := Marshal(s.Selector)
	if err != nil {
		return nil, err
	}
	t := s.Selector.ConnectionType()
	var wire sourceWire
	wire.Connection.APIVersion, wire.Connection.Kind, wire.Connection.Name = t.ApiVersion, t.Kind, s.ConnectionName
	wire.Selector.SchemaVersion, wire.Selector.Config = s.Selector.SchemaVersion(), data
	return json.Marshal(wire)
}
func (s *TableSource) UnmarshalJSON(data []byte) error {
	var wire sourceWire
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	selector, err := DecodeSelector(&ConnectionType{ApiVersion: wire.Connection.APIVersion, Kind: wire.Connection.Kind}, wire.Selector.SchemaVersion, wire.Selector.Config)
	if err != nil {
		return err
	}
	s.ConnectionName, s.Selector = wire.Connection.Name, selector
	return nil
}
