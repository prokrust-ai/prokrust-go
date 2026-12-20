package prokrust_test

import (
	"encoding/json"
	"net/http"
	"os"
	"path"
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
		&model.GitHubConnectionSpec{}, &model.AdlsConnectionSpec{}, &model.DatabricksConnectionSpec{},
		&model.PostgresConnectionSpec{}, &model.RedshiftConnectionSpec{}, &model.SnowflakeConnectionSpec{},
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
			// Decode the table from its wire representation as well. Several providers
			// use identical selector shapes but register different connection kinds.
			data, err := model.Marshal(table)
			if err != nil {
				t.Fatal(err)
			}
			var restored model.TableSpec
			if err = json.Unmarshal(data, &restored); err != nil || !reflect.DeepEqual(restored.Source, table.Source) {
				t.Fatalf("table dispatch: %v", err)
			}
			testProviderCalls(t, spec, selector, configs[kind.Kind+"Spec"], configs[selectorName])
			if _, err = model.DecodeSelector(kind, "unknown", configs[selectorName]); err == nil {
				t.Fatal("unknown selector version")
			}
		})
	}
}

func testProviderCalls(t *testing.T, spec model.ConnectionSpec, selector model.Selector, expectedSpec, expectedSelector json.RawMessage) {
	t.Helper()
	kind := spec.ConnectionType()
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		type wireKind struct{ Kind, APIVersion string }
		var request struct {
			Type       wireKind
			Connection struct {
				Type wireKind
				Uid  string
			}
			SpecJSON []byte
			Selector struct {
				SchemaVersion string
				ConfigJSON    []byte
			}
		}
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
			return
		}
		if path.Base(r.URL.Path) == "InspectConnectorSource" {
			request.Type = request.Connection.Type
			if request.Connection.Uid != "test" {
				t.Error("expected pinned UID")
			}
		}
		if request.Type.Kind != kind.Kind || request.Type.APIVersion != kind.ApiVersion {
			t.Error("wrong provider on wire")
		}
		w.Header().Set("Content-Type", "application/json")
		switch path.Base(r.URL.Path) {
		case "CreateSourceConnection":
			assertSameJSON(t, request.SpecJSON, expectedSpec)
			_ = json.NewEncoder(w).Encode(payload{"name": "retail", "uid": "test", "namespace": "team", "spec": expectedSpec})
		case "InspectConnectorSource":
			if request.Selector.SchemaVersion != "v1" {
				t.Error("selector version")
			}
			assertSameJSON(t, request.Selector.ConfigJSON, expectedSelector)
			_ = json.NewEncoder(w).Encode(payload{"responseJson": []byte("{}")})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
		}
	}), fixedToken)
	resource, err := client.CreateSourceConnection(t.Context(), "retail", spec)
	if err != nil {
		t.Fatal(err)
	}
	data, err := resource.GetSpec().MarshalJSON()
	if err != nil {
		t.Fatal(err)
	}
	assertSameJSON(t, data, expectedSpec)
	if _, err := client.InspectConnectorSource(t.Context(), kind, resource, selector); err != nil {
		t.Fatal(err)
	}
}

func assertSameJSON(t *testing.T, data, expected []byte) {
	t.Helper()
	var got, want any
	if json.Unmarshal(data, &got) != nil || json.Unmarshal(expected, &want) != nil || !reflect.DeepEqual(got, want) {
		t.Error("provider payload differs from fixture")
	}
}

func TestStandaloneProviderConstraints(t *testing.T) {
	data, err := os.ReadFile("testdata/connectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var fixtures struct {
		GitHub     model.GitHubConnectionSpec     `json:"GitHubConnectionSpec"`
		Snowflake  model.SnowflakeConnectionSpec  `json:"SnowflakeConnectionSpec"`
		Databricks model.DatabricksConnectionSpec `json:"DatabricksConnectionSpec"`
		Redshift   model.RedshiftConnectionSpec   `json:"RedshiftConnectionSpec"`
		Adls       model.AdlsConnectionSpec       `json:"AdlsConnectionSpec"`
		Postgres   model.PostgresConnectionSpec   `json:"PostgresConnectionSpec"`
	}
	if err = json.Unmarshal(data, &fixtures); err != nil {
		t.Fatal(err)
	}
	fixtures.GitHub.Host = model.Ptr("git.example.org")
	fixtures.Snowflake.AuthMode = "token"
	fixtures.Databricks.AuthMode = "oauthM2M"
	fixtures.Redshift.AuthMode = "iam"
	fixtures.Adls.AuthMode = "federation"
	fixtures.Postgres.AuthMode = "other"
	for _, s := range []model.Model{fixtures.GitHub, fixtures.Snowflake, fixtures.Databricks, fixtures.Redshift, fixtures.Adls, fixtures.Postgres, model.GitHubSelector{Path: "../secret.csv"}, model.PostgresSelector{Kind: "table", Schema: "retail"}, model.RedshiftSelector{Kind: "schema", Schema: "retail", Table: model.Ptr("data")}} {
		if model.Validate(s) == nil {
			t.Errorf("invalid %T passed validation", s)
		}
	}
}

func TestReadOnlyModelSpec(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	spec := model.ModelSpec{
		Artifact:      model.ModelArtifact{Digest: digest, MediaType: "application/octet-stream", SizeBytes: 1, Uri: "s3://example/weights"},
		FormatVersion: "v1", Task: "Regression",
		TrainingRunRef:      model.ModelTrainingRunRef{Name: "model", UID: "source"},
		TrainingInputDigest: digest, TrainingResultDigest: digest, QueryDigest: digest, GraphSnapshotDigest: digest,
	}
	data, err := model.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	raw := &structpb.Struct{}
	if err = raw.UnmarshalJSON(data); err != nil {
		t.Fatal(err)
	}
	got, err := model.Decode[model.ModelSpec](&sdk.Resource{Spec: raw})
	if err != nil || !reflect.DeepEqual(got, spec) {
		t.Fatalf("model readback: %v", err)
	}
}
