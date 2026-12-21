package hosting_test

import (
	"context"
	"errors"
	"net/http"
	"os"
	"time"

	"github.com/anaregdesign/camp/workerpool"
	"github.com/anaregdesign/whistle/server/hosting"
)

// The host owns the listener, signal context and HTTP shutdown. Its TLS
// configuration verifies client certificates against configured roots.
func Example() {
	serve := func(ctx context.Context, srv *http.Server) error {
		cfg, err := hosting.Load(os.LookupEnv)
		if err != nil {
			return err
		}
		rt, err := hosting.Open(ctx, cfg)
		if err != nil {
			return err
		}
		defer rt.Close()
		mux := http.NewServeMux()
		mux.Handle(rt.Handler())
		if metrics := rt.Metrics(); metrics != nil {
			mux.Handle("GET /whistle/metrics", metrics)
		}
		srv.Handler = mux
		pool, err := workerpool.New(workerpool.DefaultLimits())
		if err != nil {
			return err
		}
		if err := rt.RegisterWorkers(pool); err != nil {
			return err
		}
		// Register other products before activating this host-owned pool.
		worker := make(chan error, 1)
		go func() { worker <- pool.Run(ctx) }()
		listener := make(chan error, 1)
		go func() { listener <- srv.ListenAndServeTLS("", "") }()
		select {
		case <-ctx.Done():
		case err = <-listener:
		case result := <-worker:
			if ctx.Err() == nil {
				err = errors.Join(errors.New("unexpected worker exit"), result)
			}
		}
		rt.Drain()
		pool.Drain()
		<-pool.Done()
		timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if shutdownErr := srv.Shutdown(timeout); shutdownErr != nil {
			return errors.Join(err, shutdownErr, srv.Close())
		}
		return err
	}
	_ = serve // Supply the host's TLS configuration and signal context.
}
