package prokrust_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	prokrust "github.com/prokrust-ai/prokrust-go"
)

func ExampleClient() {
	client, err := prokrust.New(prokrust.Config{
		Origin:    os.Getenv("PROKRUST_URL"),
		Namespace: os.Getenv("PROKRUST_NAMESPACE"),
		KSAToken:  prokrust.TokenFile(os.Getenv("PROKRUST_TOKEN_FILE")),
	})
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for table, err := range client.Tables.All(ctx, 25) {
		if err != nil {
			log.Fatal(err)
		}
		fmt.Println(table.Name, table.Uid)
	}
}
