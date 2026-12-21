// Command whistle serves the Pub/Sub API and configured Push subscriptions.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/anaregdesign/whistle/server/hosting"
)

func addProbes(mux *http.ServeMux, ready func(context.Context) bool) {
	// ServeMux's GET patterns also handle HEAD. Ready observes worker exit
	// and drain even when the storage check was already in progress.
	mux.HandleFunc("GET /livez", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if ctx.Err() != nil || !ready(ctx) || ctx.Err() != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
}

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
	c, err := hosting.LoadServer(os.LookupEnv)
	if err != nil {
		return err
	}
	runtime, err := hosting.Open(ctx, c.Config)
	if err != nil {
		return err
	}
	defer runtime.Close()
	mux := http.NewServeMux()
	mux.Handle(runtime.Handler())
	addProbes(mux, runtime.Ready)
	if metrics := runtime.Metrics(); metrics != nil {
		mux.Handle("GET /metrics", metrics)
	}
	listener, err := net.Listen("tcp", c.Address)
	if err != nil {
		return err
	}
	defer listener.Close()
	srv := &http.Server{
		Handler: mux, TLSConfig: c.TLS,
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second,
		WriteTimeout: 35 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16384,
	}
	done := make(chan error, 1)
	go func() { done <- runtime.RunWorkers(ctx) }()
	failed := make(chan error, 1)
	go func() {
		failed <- srv.ServeTLS(listener, "", "")
	}()
	slog.Info("whistle listening", "address", listener.Addr().String())
	select {
	case <-ctx.Done():
	case err = <-failed:
	case workerErr := <-done:
		done = nil
		if ctx.Err() == nil {
			err = errors.Join(errors.New("Whistle workers stopped unexpectedly"), workerErr)
		}
	}
	runtime.Drain()
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if shutdownErr := srv.Shutdown(drain); shutdownErr != nil {
		return errors.Join(err, shutdownErr, srv.Close())
	}
	if done == nil {
		return err
	}
	select {
	case workerErr := <-done:
		if ctx.Err() != nil && errors.Is(workerErr, context.Canceled) {
			return err
		}
		return errors.Join(err, workerErr)
	case <-drain.Done():
		return errors.Join(err, drain.Err())
	}
}
