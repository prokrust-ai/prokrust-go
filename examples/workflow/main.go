// Command workflow creates one training and one prediction run in a prepared
// Synthetic workspace, verifies the training report and prints five scored rows.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	prokrust "github.com/prokrust-ai/prokrust-go"
	"google.golang.org/protobuf/encoding/protojson"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	c, err := prokrust.New(prokrust.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  prokrust.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	query, err := c.GetPredictionQuery(ctx, "predict-reading")
	if err != nil {
		return err
	}
	preparation, err := c.GetSnapshotPreparation(ctx, "event-data")
	if err != nil {
		return err
	}
	for _, resource := range []*prokrust.Resource{query, preparation} {
		status := resource.Status.GetFields()
		if resource.Generation <= 0 || status["observedGeneration"].GetNumberValue() != float64(resource.Generation) ||
			status["phase"].GetStringValue() != "Ready" || resource.DeletionTimestamp != "" {
			return fmt.Errorf("%s must be Ready for its current generation", resource.Name)
		}
	}

	source := map[string]any{"kind": "SnapshotPreparation", "name": preparation.Name}
	resources := map[string]any{
		"requests": map[string]string{"cpu": "250m", "memory": "512Mi", "ephemeral-storage": "512Mi"},
		"limits":   map[string]string{"cpu": "500m", "memory": "2Gi", "ephemeral-storage": "2Gi"},
	}
	train, err := c.Training.Create(ctx, "event-model", map[string]any{
		"queryRef":            map[string]string{"name": query.Name},
		"graphSnapshotSource": source,
		"split":               map[string]any{"type": "HashRatio", "train": 0.7, "validation": 0.15, "test": 0.15},
		"model": map[string]any{
			"family": "HeteroCountTimeV2", "hiddenDimension": 4, "layers": 1, "fanout": []int{2},
			"temporalStrategy": "Last", "validationMetric": "Mae", "dropout": 0,
			"learningRate": 0.01, "batchSize": 16, "maxEpochs": 2, "earlyStoppingPatience": 1,
		},
		"seed": "42", "evaluationMode": "Full", "cpuWorkers": 1, "resources": resources,
	})
	if err != nil {
		return err
	}
	fmt.Println("TrainingRun", train.Name, train.Uid)
	train, err = c.Training.Wait(ctx, train)
	if err != nil {
		return err
	}
	report, err := c.Training.Report(ctx, train)
	if err != nil {
		return err
	}
	var metrics map[string]json.RawMessage
	if err := report.Decode(&metrics); err != nil {
		return err
	}
	fmt.Println("Verified report for", report.TrainingRunUID, report.ReportDigest)
	predict, err := c.Prediction.Create(ctx, "event-scores", map[string]any{
		"modelSource":         map[string]string{"kind": "TrainingRun", "name": train.Name},
		"graphSnapshotSource": source, "population": "AllEligible",
		"output": map[string]any{"format": "Parquet", "partitionCount": 1}, "resources": resources,
	})
	if err != nil {
		return err
	}
	fmt.Println("PredictionRun", predict.Name, predict.Uid)
	predict, err = c.Prediction.Wait(ctx, predict)
	if err != nil {
		return err
	}
	files, err := c.Prediction.Files(ctx, predict, 0, 1)
	if err != nil {
		return err
	}
	if len(files.Files) == 0 {
		return fmt.Errorf("prediction published no files")
	}
	preview, err := c.Prediction.Preview(ctx, predict, files.ManifestDigest, files.Files[0].Index, 0, 5)
	if err != nil {
		return err
	}
	fmt.Println(protojson.Format(preview))
	return nil
}
