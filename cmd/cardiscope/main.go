// SPDX-License-Identifier: Apache-2.0

// Command cardiscope runs the Prometheus remote-write metric preview and
// drop-rule workbench.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/rknightion/cardiscope/internal/api"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/session"
	"github.com/rknightion/cardiscope/internal/version"
	"github.com/rknightion/cardiscope/internal/web"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "cardiscope: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	return runServer(ctx, args, getenv, stdout, stderr, nil)
}

func runServer(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
	onListening func(addr string),
) error {
	cfg, err := config.Parse(args, getenv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			config.WriteUsage(stderr)
			return nil
		}
		return err
	}
	if cfg.ShowVersion {
		_, err := fmt.Fprintln(stdout, version.String())
		return err
	}

	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{
		Level: cfg.SlogLevel(),
	}))

	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Listen, err)
	}

	boundAddr := ln.Addr().String()
	readiness := selfobs.NewReadiness()
	var store *session.Store
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{
		ActiveSeries: func() int64 {
			if store == nil {
				return 0
			}
			return store.ActiveSeries()
		},
		ActiveSessions: func() int {
			if store == nil {
				return 0
			}
			return store.ActiveSessions()
		},
	})
	store = session.NewStore(session.StoreOptions{
		Config:   cfg,
		Observer: metrics,
		Logger:   logger,
	})
	store.Start(ctx)
	defer store.Close()

	handler := buildRouter(cfg, boundAddr, readiness, metrics, store, logger)

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	if !cfg.AuthEnabled() {
		if host, _, splitErr := net.SplitHostPort(cfg.Listen); splitErr == nil && config.IsLoopbackHost(host) {
			printLoopbackBanner(stdout, boundAddr)
		}
	}
	logger.Info("cardiscope listening", "addr", boundAddr, "version", version.Version, "auth_enabled", cfg.AuthEnabled())

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(ln)
	}()

	if onListening != nil {
		onListening(boundAddr)
	}

	select {
	case <-ctx.Done():
		readiness.SetDraining()
		if cfg.ShutdownDrainDelay > 0 {
			logger.Info("draining before shutdown", "delay", cfg.ShutdownDrainDelay.String())
			drainTimer := time.NewTimer(cfg.ShutdownDrainDelay)
			select {
			case <-drainTimer.C:
			case serveErr := <-errCh:
				drainTimer.Stop()
				if errors.Is(serveErr, http.ErrServerClosed) {
					return nil
				}
				return serveErr
			}
			drainTimer.Stop()
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), config.ShutdownTimeout)
		defer cancel()
		return srv.Shutdown(shutdownCtx)

	case serveErr := <-errCh:
		if errors.Is(serveErr, http.ErrServerClosed) {
			return nil
		}
		return serveErr
	}
}

func buildRouter(
	cfg config.Config,
	boundAddr string,
	readiness *selfobs.Readiness,
	metrics *selfobs.Metrics,
	store *session.Store,
	logger *slog.Logger,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", selfobs.HandleHealthz(version.Version))
	mux.HandleFunc("GET /readyz", selfobs.HandleReadyz(readiness))
	mux.Handle("GET /metrics", store.MetricsGuard(metrics.HandleMetrics()))

	pipe := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	limiter := ingest.NewLimiter()
	var obs selfobs.Observer = metrics
	if metrics == nil {
		obs = selfobs.NopObserver{}
	}

	ingestHandler := ingest.NewHandler(ingest.Options{
		Readiness: readiness,
		Observer:  obs,
		Pipeline:  pipe,
		Resolver:  store,
		Limiter:   limiter,
		Logger:    logger,
	})
	mux.Handle("/api/v1/write", ingestHandler)

	apiHandler := api.NewHandler(api.Options{
		Store:     store,
		Limiter:   limiter,
		Pipeline:  pipe,
		Readiness: readiness,
		Observer:  obs,
		Logger:    logger,
	})
	mux.Handle("/api/v1/", session.CSRF(apiHandler))
	mux.Handle("/", web.NewHandler(web.Options{
		ListenAddr:  boundAddr,
		AuthChecker: store.IsUIAuthenticated,
	}))

	var h http.Handler = mux
	if !cfg.AuthEnabled() {
		h = session.HostGuard(cfg.AllowedHosts, h)
	}
	return web.SecurityHeaders(h)
}

func printLoopbackBanner(w io.Writer, boundAddr string) {
	_, _ = fmt.Fprintf(w, `cardiscope listening on http://%s

Point Grafana Alloy at this instance:

  prometheus.remote_write "cardiscope" {
    endpoint {
      url              = "http://%s/api/v1/write"
      protobuf_message = "io.prometheus.write.v2.Request"
    }
  }
`, boundAddr, boundAddr)
}
