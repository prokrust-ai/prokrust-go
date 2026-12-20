// Command authoring creates a Synthetic connection and prepares a graph
// snapshot in a disposable workspace. It leaves the resources in place.
package main

import (
	"context"

	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	sdk "github.com/prokrust-ai/prokrust-go"
	"github.com/prokrust-ai/prokrust-go/model"
)

func main() {
	c, err := sdk.New(sdk.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  sdk.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	if err := prepare(ctx, c); err != nil {
		log.Fatal(err)
	}
}

func prepare(ctx context.Context, c *sdk.Client) error {
	catalog, err := c.ListConnectorProviders(ctx)
	if err != nil {
		return err
	}
	var kind *sdk.ConnectionType
	var version string
	for _, p := range catalog.Providers {
		if p.Id != "prokrust.ai/synthetic" || !p.Enabled {
			continue
		}
		for _, action := range []string{"probe", "browse", "inspect"} {
			if !slices.Contains(p.Capabilities, action) {
				return fmt.Errorf("Synthetic lacks %s", action)
			}
		}
		for _, form := range p.Connections {
			if form.Type.GetKind() == "SyntheticConnection" {
				kind = form.Type
			}
		}
		for _, form := range p.Selectors {
			if form.DefaultForNew {
				version = form.SchemaVersion
			}
		}
	}
	if kind == nil || kind.ApiVersion != model.SyntheticConnection().ApiVersion || version != "v1" {
		return errors.New("enable Synthetic with a connection type and default selector")
	}
	conn, err := c.CreateSourceConnection(ctx, "fixture", model.SyntheticConnectionSpec{
		Seed: 42, Partitions: 2, RowsPerPartition: 64,
	})
	if err != nil {
		return err
	}
	readConnection := func(ctx context.Context, name string) (*sdk.Resource, error) {
		return c.GetSourceConnection(ctx, kind, name)
	}
	if err := wait(ctx, conn, readConnection, "RuntimeReady", "ArtifactAccessReady", "AcceptingNewScans"); err != nil {
		return err
	}

	raw, err := c.ProbeSourceConnection(ctx, kind, conn)
	if err != nil {
		return err
	}
	var probe struct{ Usable bool }
	if err := json.Unmarshal(raw, &probe); err != nil || !probe.Usable {
		return errors.New("Synthetic connection is not usable")
	}
	// Synthetic advertises one selectable Events source at the root.
	page, err := c.BrowseConnectorSources(ctx, kind, conn, nil, 0, nil)
	if err != nil {
		return err
	}
	if len(page.Entries) != 1 || !page.Entries[0].Selectable || page.Entries[0].Selector.SchemaVersion() != version {
		return errors.New("expected one selectable Synthetic source with the default schema")
	}
	selector := page.Entries[0].Selector
	if _, err = c.InspectConnectorSource(ctx, kind, conn, selector); err != nil {
		return err
	}
	events, ok := selector.(*model.SyntheticSelector)
	if !ok || events.Dataset != "events" {
		return errors.New("expected the Synthetic events dataset")
	}
	source := model.TableSource{ConnectionName: conn.Name, Selector: events}
	table := func(col model.TableColumn, from string) model.TableSpec {
		return model.TableSpec{
			Source: source, PrimaryKey: "event_id", FeatureTimePolicy: "Static",
			Columns: []model.TableColumn{{Name: "event_id", PhysicalType: "Utf8", SemanticType: "Id"}, col},
			Ingestion: &model.TableIngestion{Columns: []model.TableIngestionColumn{
				{Name: col.Name, Source: model.TableIngestionColumnSource{Name: model.Ptr(from)}},
			}},
		}
	}
	reading := table(model.TableColumn{Name: "reading", PhysicalType: "Float64", SemanticType: "Numerical"}, "value")
	if err := step(ctx, "events", reading, c.CreateTable, c.Tables.Get); err != nil {
		return err
	}
	reference := table(model.TableColumn{Name: "day", PhysicalType: "Utf8", SemanticType: "Categorical", Feature: true}, "event_time")
	if err := step(ctx, "reference", reference, c.CreateTable, c.Tables.Get); err != nil {
		return err
	}

	graph := model.GraphSpec{
		Tables: map[string]model.GraphTables{
			"events":    {TableRef: model.GraphTablesTableRef{Name: "events"}},
			"reference": {TableRef: model.GraphTablesTableRef{Name: "reference"}},
		},
		Relations: []model.GraphRelation{{
			Name:               "events-reference",
			Source:             model.GraphRelationSource{Table: "events", Column: "event_id"},
			Destination:        model.GraphRelationDestination{Table: "reference", Column: "event_id"},
			MissingDestination: "Error",
		}},
	}
	if err := step(ctx, "event-graph", graph, c.CreateGraph, c.GetGraph); err != nil {
		return err
	}
	query := model.PredictionQuerySpec{
		GraphRef: model.PredictionQueryGraphRef{Name: "event-graph"},
		Pql:      "PREDICT events.reading FOR EACH events.event_id",
	}
	if err := step(ctx, "predict-reading", query, c.CreatePredictionQuery, c.GetPredictionQuery); err != nil {
		return err
	}

	resources := model.ResourceRequirements{
		Requests: map[string]string{"cpu": "250m", "memory": "512Mi", "ephemeral-storage": "512Mi"},
		Limits:   map[string]string{"cpu": "1", "memory": "2Gi", "ephemeral-storage": "2Gi"},
	}
	snapshot := model.SnapshotPreparationSpec{
		GraphRef: model.SnapshotPreparationGraphRef{Name: "event-graph"},
		Coverage: model.SnapshotPreparationCoverage{CompleteThrough: "2026-02-01T00:00:00Z"},
		Tables: map[string]model.SnapshotPreparationTables{
			"events":    {SnapshotTemplate: &model.SnapshotPreparationTablesSnapshotTemplate{}},
			"reference": {SnapshotTemplate: &model.SnapshotPreparationTablesSnapshotTemplate{}},
		},
		Execution: &model.SnapshotPreparationExecution{MaxConcurrentTableBuilds: model.Ptr(uint32(1)), TableResources: &resources, GraphResources: &resources},
	}
	preview, err := c.PreviewSnapshotPreparation(ctx, "event-data", snapshot)
	if err != nil {
		return err
	}
	fmt.Println("Advisory preview:", preview.Status.GetFields()["aliasValidation"].GetStringValue())
	return step(ctx, "event-data", snapshot, c.CreateSnapshotPreparation, c.GetSnapshotPreparation)
}

func step[T model.Spec](ctx context.Context, name string, spec T,
	create func(context.Context, string, T) (*sdk.Resource, error),
	get func(context.Context, string) (*sdk.Resource, error)) error {
	resource, err := create(ctx, name, spec)
	if err != nil {
		return err
	}
	return wait(ctx, resource, get)
}

func wait(ctx context.Context, created *sdk.Resource, get func(context.Context, string) (*sdk.Resource, error), conditions ...string) error {
	fmt.Println("Waiting for", created.Name, created.Uid)
	for {
		current, err := get(ctx, created.Name)
		if err != nil {
			return err
		}
		if current.Uid != created.Uid || current.DeletionTimestamp != "" {
			return fmt.Errorf("%s replaced or deleting", created.Name)
		}
		status := current.Status.GetFields()
		generation := float64(current.Generation)
		if generation > 0 && status["observedGeneration"].GetNumberValue() == generation {
			phase := status["phase"].GetStringValue()
			if phase == "Failed" || phase == "Cancelled" || phase == "Deleting" {
				return fmt.Errorf("%s entered %s", created.Name, phase)
			}
			if len(conditions) == 0 && phase == "Ready" {
				return nil
			}
			if len(conditions) > 0 {
				ready := map[string]bool{}
				for _, item := range status["conditions"].GetListValue().GetValues() {
					fields := item.GetStructValue().GetFields()
					ready[fields["type"].GetStringValue()] = fields["status"].GetStringValue() == "True" && fields["observedGeneration"].GetNumberValue() == generation
				}
				if !slices.ContainsFunc(conditions, func(name string) bool { return !ready[name] }) {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
}
