// Command mail publishes opaque mail references or delivers them to a local
// SMTP test sink. Run one receiver per private jobs directory.
package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"log"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"

	sdk "github.com/anaregdesign/whistle/sdks/go"
)

var jobID = regexp.MustCompile(`^mail-[A-Za-z0-9_-]{1,59}$`)

func main() {
	if err := run(); err != nil && !errors.Is(err, context.Canceled) {
		// Sender and transport errors can contain private material.
		log.Fatal("mail example failed, check configuration and delivery history")
	}
}

func setting(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func local(addr string) bool {
	v, err := netip.ParseAddrPort(addr)
	return err == nil && v.Addr().IsLoopback() && v.Port() != 0
}

func newMailClient() (*sdk.Client, error) {
	ca, err := os.ReadFile(os.Getenv("MAIL_CA_FILE"))
	if err != nil {
		return nil, err
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("invalid Whistle CA")
	}
	pair, err := tls.LoadX509KeyPair(os.Getenv("MAIL_CERT_FILE"), os.Getenv("MAIL_KEY_FILE"))
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{
		MinVersion: tls.VersionTLS13, RootCAs: roots, Certificates: []tls.Certificate{pair},
	}}
	return sdk.NewClient(&http.Client{Transport: transport}, setting("WHISTLE_URL", "https://127.0.0.1:8080"), os.Getenv("WHISTLE_NAMESPACE"))
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mode := os.Getenv("MAIL_MODE")
	topic := setting("WHISTLE_TOPIC", "jobs")
	if mode == "publish" {
		id := os.Getenv("MAIL_JOB_ID")
		if !jobID.MatchString(id) {
			return errors.New("invalid mail reference")
		}
		client, err := newMailClient()
		if err != nil {
			return err
		}
		call, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		pub, err := client.Publish(call, &sdk.Message{Topic: topic, Id: id, Data: []byte(id), Type: "mail.send", Source: "mail-example"})
		if err == nil {
			log.Printf("publication %s, duplicate %t", pub.PublicationId, pub.Duplicate)
		}
		return err
	}
	dir, err := os.OpenRoot(os.Getenv("MAIL_JOB_DIR"))
	if err != nil {
		return err
	}
	defer dir.Close()
	w := &worker{topic: topic, subscription: setting("WHISTLE_SUBSCRIPTION", "mail"), dir: dir, smtp: setting("MAIL_SMTP_ADDR", "127.0.0.1:1025")}
	if !local(w.smtp) {
		return errors.New("local SMTP test sink required")
	}
	switch mode {
	case "pull":
		c, err := newMailClient()
		if err != nil {
			return err
		}
		done := make(chan error, 2)
		for _, lane := range []sdk.Lane{sdk.LaneNormal, sdk.LaneRedrive} {
			go func() { done <- w.pull(ctx, c, lane) }()
		}
		err = <-done
		stop()
		<-done
		return err
	case "push":
		raw, err := os.ReadFile(os.Getenv("MAIL_PUSH_TOKEN_FILE"))
		if err != nil {
			return err
		}
		token := strings.TrimSpace(string(raw))
		if len(token) < 32 || len(token) > 4096 {
			return errors.New("invalid token length")
		}

		addr := setting("MAIL_PUSH_ADDR", "127.0.0.1:8090")
		if !local(addr) {
			return errors.New("loopback Push endpoint required")
		}
		server := &http.Server{Addr: addr, Handler: w.push(token), ReadTimeout: 5 * time.Second, WriteTimeout: 15 * time.Second}
		done := make(chan error, 1)
		go func() { done <- server.ListenAndServe() }()
		select {
		case err := <-done:
			return err
		case <-ctx.Done():
			drain, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			return server.Shutdown(drain)
		}
	default:
		return errors.New("set MAIL_MODE to publish, pull or push")
	}
}

func (w *worker) pull(ctx context.Context, client *sdk.Client, lane sdk.Lane) error {
	consumer := "mail-" + rand.Text()
	for {
		poll, cancel := context.WithTimeout(ctx, 20*time.Second)
		p, err := client.Pull(poll, w.subscription, lane, 0, consumer)
		cancel()
		if err != nil {
			return err
		}
		if p.Delivery == nil {
			continue
		}
		outcome := w.deliver(ctx, p.Delivery)
		decide, finish := context.WithTimeout(ctx, 5*time.Second)
		switch {
		case outcome == nil:
			_, err = client.Ack(decide, p.Receipt)
		case errors.Is(outcome, errInvalid):
			_, err = client.Nack(decide, p.Receipt, sdk.ReasonInvalidData)
		default:
			_, err = client.Nack(decide, p.Receipt, sdk.ReasonDependencyFailure)
		}
		finish()
		if err != nil {
			return err
		}
	}
}

func (w *worker) push(token string) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /mail", func(out http.ResponseWriter, r *http.Request) {
		if len(r.Header.Values("Authorization")) != 1 || subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
			out.WriteHeader(http.StatusUnauthorized)
			return
		}
		d, err := sdk.DecodePush(r.Body)
		if err != nil {
			out.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := w.deliver(r.Context(), d); err != nil {
			out.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		out.WriteHeader(http.StatusNoContent)
	})
	return mux
}
