package sdk_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/anaregdesign/whistle/sdks/go"
)

func ExampleClient_Publish() {
	client, err := sdk.NewClient(nil, "https://whistle.example", os.Getenv("PUBLISH_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Preserve every field in the application's outbox for a safe retry.
	result, err := client.Publish(ctx, &sdk.Message{
		Topic: "jobs", Id: "mail-a", Type: "mail.send", Data: []byte("mail-a"),
	})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(result.PublicationId, result.Duplicate)
}

func ExampleClient_GetEvent() {
	reader, err := sdk.NewClient(nil, "https://whistle.example", os.Getenv("HISTORY_TOKEN"))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	event, err := reader.GetEvent(ctx, sdk.ByPublicationID(os.Getenv("PUBLICATION_ID")))
	if err != nil {
		log.Fatal(err)
	}
	for _, status := range event.Subscriptions {
		fmt.Println(status.Subscription, status.State, status.Cycle, status.Attempt)
	}
}
