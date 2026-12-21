package sdk_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	sdk "github.com/anaregdesign/whistle/sdks/go"
)

func applicationClient(certFile, keyFile string) (*sdk.Client, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{cert},
	}}
	return sdk.NewClient(&http.Client{Transport: transport}, "https://whistle.example", "flint")
}

func ExampleClient_Publish() {
	client, err := applicationClient("publisher.pem", "publisher-key.pem")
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
	reader, err := applicationClient("reader.pem", "reader-key.pem")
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
