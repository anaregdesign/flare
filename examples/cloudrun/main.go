// Command cloudrun accepts Whistle pushes behind Cloud Run IAM and requests
// execution of one operator-selected Cloud Run Job.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"time"

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"github.com/anaregdesign/whistle/sdks/go"
)

type dispatcher struct {
	topic, subscription, job, container string
	identity                            auth.TokenProvider
	client                              *http.Client
}

func main() {
	d := dispatcher{
		topic: os.Getenv("WHISTLE_TOPIC"), subscription: os.Getenv("WHISTLE_SUBSCRIPTION"),
		job: os.Getenv("JOB_NAME"), container: os.Getenv("JOB_CONTAINER"),
		client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
	}
	// Only run behind the Cloud Run Invoker IAM check described in README.md.
	if os.Getenv("K_SERVICE") == "" || os.Getenv("PORT") == "" || d.topic == "" || d.subscription == "" ||
		!regexp.MustCompile(`^projects/[a-z0-9-]+/locations/[a-z0-9-]+/jobs/[a-z0-9-]+$`).MatchString(d.job) ||
		!regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`).MatchString(d.container) {
		log.Fatal("configure a private Cloud Run service, subscription and target Job")
	}
	creds, err := credentials.DetectDefault(&credentials.DetectOptions{Scopes: []string{"https://www.googleapis.com/auth/cloud-platform"}})
	if err != nil {
		log.Fatal("cannot load the receiver's Google credentials")
	}
	d.identity = creds
	mux := http.NewServeMux()
	mux.HandleFunc("POST /dispatch", d.dispatch)
	srv := http.Server{Addr: "0.0.0.0:" + os.Getenv("PORT"), Handler: mux, ReadTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second}
	log.Fatal(srv.ListenAndServe())
}

// Cloud Run authenticates the caller before forwarding to this handler.
func (d dispatcher) dispatch(w http.ResponseWriter, r *http.Request) {
	delivery, err := sdk.DecodePush(r.Body)
	if err != nil || delivery.Subscription != d.subscription || delivery.Message.Topic != d.topic {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	// Leave time to send the response before Whistle's HTTP timeout.
	ctx, cancel := context.WithDeadline(r.Context(), time.UnixMilli(delivery.PushDeadline).Add(-100*time.Millisecond))
	defer cancel()
	ctx, stop := context.WithTimeout(ctx, 8*time.Second)
	defer stop()
	if ctx.Err() != nil || !d.run(ctx, delivery.PublicationId) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// The operation was accepted. Monitor Job completion separately.
	w.WriteHeader(http.StatusNoContent)
}

func (d dispatcher) run(ctx context.Context, publicationID string) bool {
	token, err := d.identity.Token(ctx)
	if err != nil || token == nil || token.Value == "" {
		return false
	}
	// Never let a producer choose the Job, arguments, credentials or environment keys.
	body, err := json.Marshal(map[string]any{"overrides": map[string]any{"containerOverrides": []any{
		map[string]any{"name": d.container, "env": []map[string]string{
			{"name": "WHISTLE_PUBLICATION_ID", "value": publicationID},
			{"name": "WHISTLE_SUBSCRIPTION", "value": d.subscription},
		}},
	}}})
	if err != nil {
		return false
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://run.googleapis.com/v2/"+d.job+":run", bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+token.Value)
	req.Header.Set("Content-Type", "application/json")
	res, err := d.client.Do(req)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		return false
	}
	var operation struct {
		Name  string
		Error json.RawMessage
	}
	const limit = 1 << 20
	raw, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
	return err == nil && len(raw) <= limit && json.Unmarshal(raw, &operation) == nil && operation.Name != "" && len(operation.Error) == 0
}
