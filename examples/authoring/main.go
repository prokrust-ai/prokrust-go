// Command authoring creates a Synthetic connection and prepares a graph
// snapshot in a disposable workspace. It leaves the resources in place.
package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"slices"
	"time"

	sdk "github.com/prokrust-ai/prokrust-go"
)

//go:embed synthetic.json
var fixture []byte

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
	var specs map[string]map[string]any
	if err := json.Unmarshal(fixture, &specs); err != nil {
		return err
	}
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
	if kind == nil || version == "" {
		return errors.New("enable Synthetic with a connection type and default selector")
	}
	config, err := json.Marshal(specs["fixture"])
	if err != nil {
		return err
	}
	conn, err := c.CreateSourceConnection(ctx, kind, "fixture", config)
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
	if len(page.Entries) != 1 || !page.Entries[0].Selectable || page.Entries[0].Selector.SchemaVersion != version {
		return errors.New("expected one selectable Synthetic source with the default schema")
	}
	selector := page.Entries[0].Selector
	if _, err = c.InspectConnectorSource(ctx, kind, conn, selector); err != nil {
		return err
	}
	var configObject map[string]any
	if err := json.Unmarshal(selector.ConfigJSON, &configObject); err != nil {
		return err
	}
	if configObject["dataset"] != "events" {
		return errors.New("expected the Synthetic events dataset")
	}
	for _, name := range []string{"events", "reference"} {
		specs[name]["source"] = map[string]any{
			"connectionRef": map[string]string{"apiVersion": kind.ApiVersion, "kind": kind.Kind, "name": conn.Name},
			"selector":      map[string]any{"schemaVersion": version, "config": configObject},
		}
	}
	for _, step := range []struct {
		name   string
		create func(context.Context, string, map[string]any) (*sdk.Resource, error)
		get    func(context.Context, string) (*sdk.Resource, error)
	}{
		{"events", c.CreateTable, c.Tables.Get},
		{"reference", c.CreateTable, c.Tables.Get},
		{"event-graph", c.CreateGraph, c.GetGraph},
		{"predict-reading", c.CreatePredictionQuery, c.GetPredictionQuery},
		{"event-data", c.CreateSnapshotPreparation, c.GetSnapshotPreparation},
	} {
		if step.name == "event-data" {
			preview, err := c.PreviewSnapshotPreparation(ctx, step.name, specs[step.name])
			if err != nil {
				return err
			}
			fmt.Println("Advisory preview:", preview.Status.GetFields()["aliasValidation"].GetStringValue())
		}
		resource, err := step.create(ctx, step.name, specs[step.name])
		if err != nil {
			return err
		}
		if err := wait(ctx, resource, step.get); err != nil {
			return err
		}
	}
	return nil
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
