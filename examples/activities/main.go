// Command activities inspects at most one graph without submitting any work.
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
	c, err := sdk.New(sdk.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  sdk.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	page, err := c.ListActivities(ctx, nil, nil, sdk.ActivityPage{Size: 20})
	if err != nil {
		log.Fatal(err)
	}
	for _, root := range page.Roots {
		if root.ResourceRef == nil || root.UnavailableReason != "" {
			continue
		}
		graph, err := c.GetActivity(ctx, root.ResourceRef, sdk.ActivityPage{Size: 50})
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("%s nodes=%d edges=%d more=%t incomplete=%t\n", root.ResourceRef.Kind, len(graph.Nodes), len(graph.Edges), graph.NextPageToken != "", graph.Incomplete)
		return
	}
	fmt.Println("No readable activity in the first page.")
}
