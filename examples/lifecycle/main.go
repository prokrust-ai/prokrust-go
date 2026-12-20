// Command lifecycle reviews a prediction query. It never submits a deletion.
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
	client, err := sdk.New(sdk.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  sdk.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	query, err := client.GetPredictionQuery(ctx, os.Getenv("PROKRUST_QUERY"))
	if err != nil {
		log.Fatal(err)
	}
	review, err := client.ReviewDeletion(ctx, "PredictionQuery", query)
	if err != nil {
		log.Fatal(err)
	}
	r := review.Resource
	fmt.Printf("%s/%s uid=%s version=%s\n", r.Namespace, r.Name, r.Uid, r.ResourceVersion)
	fmt.Printf("Ordinary deletion allowed=%t permissionsKnown=%t reason=%q\n", review.Allowed, review.PermissionsKnown, review.Reason)
	fmt.Printf("Managed=%t finalizers=%q retention=%q\n", review.Managed, review.Finalizers, review.RetentionNotice)
	if cascade := review.QueryCascade; cascade != nil {
		fmt.Printf("Cascade allowed=%t permissionsKnown=%t active=%d reason=%q\n", cascade.Allowed, cascade.PermissionsKnown, cascade.ActiveCount, cascade.Reason)
		for _, child := range cascade.Children {
			fmt.Printf("Child %s/%s uid=%s\n", child.Kind, child.Name, child.Uid)
		}
		for _, blocker := range cascade.Blockers {
			fmt.Printf("Blocker %s/%s uid=%s\n", blocker.Kind, blocker.Name, blocker.Uid)
		}
	}
}
