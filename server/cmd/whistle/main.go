// Command whistle serves the Pub/Sub API and configured Push subscriptions.
package main

import (
	"context"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anaregdesign/hitch/sdk"
	"github.com/anaregdesign/whistle/server/internal/broker"
	"github.com/anaregdesign/whistle/server/internal/config"
	"github.com/anaregdesign/whistle/server/internal/connectapi"
	"github.com/anaregdesign/whistle/server/internal/hitchstore"
	"github.com/anaregdesign/whistle/server/internal/metrics"
	"github.com/anaregdesign/whistle/server/internal/storage"
)

func main() {
	if err := run(); err != nil {
		slog.Error("whistle stopped", "error", err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) != 1 {
		return errors.New("whistle accepts no command-line arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	c, err := config.Load()
	if err != nil {
		return err
	}
	client, err := sdk.NewDirectClient(c.Hitch)
	if err != nil {
		return err
	}
	defer client.Close()
	space, err := client.Keyspace(c.Keyspace)
	if err != nil {
		return err
	}
	var store storage.Store = hitchstore.New(space, c.PolicyDigest)
	m := metrics.New(c.MetricsToken)
	if m != nil {
		store = m.Store(store)
	}
	b, err := broker.New(ctx, store, c.Topics)
	if err != nil {
		return err
	}

	if m != nil {
		b.EnableMetrics(m.Registry)
	}
	listener, err := net.Listen("tcp", c.Address)
	if err != nil {
		return err
	}
	defer listener.Close()
	srv := &http.Server{
		Handler:           connectapi.Handler(b, client.Ping, m),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 35 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16384,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	if c.Cert != "" {
		cert, err := tls.LoadX509KeyPair(c.Cert, c.Key)
		if err != nil {
			return err
		}
		srv.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}
	}
	done := make(chan struct{})
	go func() { defer close(done); b.Run(ctx) }()
	failed := make(chan error, 1)
	go func() {
		if srv.TLSConfig != nil {
			failed <- srv.ServeTLS(listener, "", "")
		} else {
			failed <- srv.Serve(listener)
		}
	}()
	slog.Info("whistle listening", "address", listener.Addr().String())
	select {
	case <-ctx.Done():
	case err = <-failed:
		stop()
	}
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if shutdownErr := srv.Shutdown(drain); shutdownErr != nil {
		return shutdownErr
	}
	select {
	case <-done:
		return err
	case <-drain.Done():
		return drain.Err()
	}
}
