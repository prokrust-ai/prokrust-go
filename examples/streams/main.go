// Command streams inspects an existing prediction run without creating resources.
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	sdk "github.com/prokrust-ai/prokrust-go"
)

func main() {
	if err := inspect(); err != nil {
		log.Fatal(err)
	}
}

func inspect() error {
	client, err := sdk.New(sdk.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  sdk.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	run, err := client.Prediction.Get(ctx, os.Getenv("PROKRUST_PREDICTION_RUN"))
	if err != nil {
		return err
	}
	for event, err := range client.WatchPredictionRun(ctx, run) {
		if err != nil {
			return err
		}
		fmt.Println("Snapshot:", event.Resource.Name, event.Resource.Uid)
		break // Only the initial observation is needed. This closes the stream.
	}
	targets, err := client.ListPredictionRunLogTargets(ctx, run)
	if err != nil {
		return err
	}
	if len(targets) > 0 {
		count := 0
		for _, err := range client.StreamPredictionRunLogs(ctx, run, targets[0], 10, false) {
			if err != nil {
				return err
			}
			count++ // Avoid printing potentially sensitive log content.
		}
		fmt.Println("Log lines read:", count)
	}
	page, err := client.Prediction.Files(ctx, run, 0, 1)
	if err != nil {
		return err
	}
	if len(page.Files) == 0 {
		return fmt.Errorf("no published files")
	}
	data, err := client.DownloadPredictionRunFile(ctx, run, page.ManifestDigest, page.Files[0])
	if err != nil {
		return err
	}
	fmt.Println("Verified file bytes:", len(data))
	return nil
}
