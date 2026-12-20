package prokrust_test

import (
	"encoding/json"
	"os"
	"reflect"
	"strings"
	"testing"

	sdk "github.com/prokrust-ai/prokrust-go"
	"github.com/prokrust-ai/prokrust-go/model"
	"google.golang.org/protobuf/types/known/structpb"
)

func expectedSpec(t *testing.T, key string) payload {
	t.Helper()
	data, err := os.ReadFile("testdata/specs.json")
	if err != nil {
		t.Fatal(err)
	}
	var objects map[string]payload
	if err = json.Unmarshal(data, &objects); err != nil || objects[key] == nil {
		t.Fatalf("fixture %s: %v", key, err)
	}
	return objects[key]
}

func specimen[T model.Spec](t *testing.T) T {
	t.Helper()
	s, err := structpb.NewStruct(expectedSpec(t, reflect.TypeFor[T]().Name()))
	if err != nil {
		t.Fatal(err)
	}
	spec, err := model.Decode[T](&sdk.Resource{Spec: s})
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestTypedReadback(t *testing.T) {
	table := specimen[model.TableSpec](t)
	if table.Source.Selector.(*model.SyntheticSelector).Dataset != "events" || table.Columns[0].Feature {
		t.Fatal("table fields")
	}
	obj := expectedSpec(t, "TableSpec")
	obj["futureField"] = "secret"
	raw, _ := structpb.NewStruct(obj)
	if _, err := model.Decode[model.TableSpec](&sdk.Resource{Spec: raw}); err == nil {
		t.Fatal("silently dropped unknown field")
	}
	table.Columns[0].PhysicalType = "Unknown"
	if model.Validate(table) == nil {
		t.Fatal("invalid enum")
	}
}

func TestProviderModels(t *testing.T) {
	data, err := os.ReadFile("testdata/connectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var configs map[string]json.RawMessage
	if err = json.Unmarshal(data, &configs); err != nil {
		t.Fatal(err)
	}
	for _, spec := range []model.ConnectionSpec{
		&model.SyntheticConnectionSpec{}, &model.S3ConnectionSpec{}, &model.GCSConnectionSpec{},
		&model.BigQueryConnectionSpec{}, &model.IcebergConnectionSpec{}, &model.PaimonConnectionSpec{},
	} {
		kind := spec.ConnectionType()
		t.Run(kind.Kind, func(t *testing.T) {
			if err := json.Unmarshal(configs[kind.Kind+"Spec"], spec); err != nil {
				t.Fatal(err)
			}
			if err := model.Validate(spec); err != nil {
				t.Fatal(err)
			}
			selectorName := strings.TrimSuffix(kind.Kind, "Connection") + "Selector"
			selector, err := model.DecodeSelector(kind, "v1", configs[selectorName])
			if err != nil {
				t.Fatal(err)
			}
			if reflect.TypeOf(selector).Elem().Name() != selectorName {
				t.Fatal("wrong selector")
			}
			table := specimen[model.TableSpec](t)
			table.Source.Selector = selector
			if err = model.Validate(table); err != nil {
				t.Fatal(err)
			}
			if _, err = model.DecodeSelector(kind, "unknown", configs[selectorName]); err == nil {
				t.Fatal("unknown selector version")
			}
		})
	}
}
