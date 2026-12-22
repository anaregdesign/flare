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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/anaregdesign/whistle/server/hosting"
	"github.com/anaregdesign/whistle/server/internal/health"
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
	var active atomic.Bool
	cfg := health.Config{Active: active.Load, Check: runtime.Ready}
	return health.Run(ctx, c.HealthAddress, cfg, func(ctx context.Context) error {
		return serve(ctx, listener, srv, runtime, &active)
	})
}

func serve(ctx context.Context, listener net.Listener, srv *http.Server, runtime *hosting.Runtime, active *atomic.Bool) error {
	var err error
	done := make(chan error, 1)
	active.Store(true)
	go func() {
		workerErr := runtime.RunWorkers(ctx)
		active.Store(false)
		done <- workerErr
	}()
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
	active.Store(false)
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
