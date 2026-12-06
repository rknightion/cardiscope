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
	"github.com/rknightion/cardiscope/internal/forward"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/query"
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

type serverOptions struct {
	onListening       func(addr string)
	tlsReloadInterval time.Duration
}

func runServer(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
	onListening func(addr string),
) error {
	return runServerWithOptions(ctx, args, getenv, stdout, stderr, serverOptions{
		onListening: onListening,
	})
}

func runServerWithOptions(
	ctx context.Context,
	args []string,
	getenv func(string) string,
	stdout, stderr io.Writer,
	opts serverOptions,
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

	readiness := selfobs.NewReadiness()
	var (
		store        *session.Store
		histMgr      *history.Manager
		queryEngine  *query.Engine
		certReloader *tlsReloader
		fwd          *forward.RemoteWriteForwarder
	)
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
		HistoryDiskUsedBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().DiskUsedBytes
		},
		HistoryDiskCapBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().DiskCapBytes
		},
		HistoryActiveBufferBytes: func() int64 {
			if histMgr == nil {
				return 0
			}
			return histMgr.Stats().ActiveBufferBytes
		},
		HistoryQueriesInflight: func() int {
			if queryEngine == nil {
				return 0
			}
			return queryEngine.Inflight()
		},
		TLSCertExpiryUnixSeconds: func() int64 {
			if certReloader == nil {
				return 0
			}
			return certReloader.ExpiryUnixSeconds()
		},
		ForwardInflight: func() int {
			if fwd == nil {
				return 0
			}
			return fwd.Inflight()
		},
	})

	// Validate and load native TLS certificate and private key BEFORE touching
	// -data-dir or opening a listening socket so bad PEM paths fail closed cleanly.
	if cfg.TLSEnabled() {
		if opts.tlsReloadInterval > 0 {
			certReloader, err = newTLSReloaderWithOptions(
				cfg.TLSCertFile,
				cfg.TLSKeyFile,
				opts.tlsReloadInterval,
				metrics.ObserveTLSCertReload,
				logger,
				nil,
			)
		} else {
			certReloader, err = newTLSReloader(
				cfg.TLSCertFile,
				cfg.TLSKeyFile,
				metrics.ObserveTLSCertReload,
				logger,
			)
		}
		if err != nil {
			cfg.ZeroForwardSecrets()
			return err
		}
	}

	// Construct the downstream forwarder and zero all downstream secret fields
	// on cfg BEFORE initialising history or session stores so no other
	// subsystem retains copies of downstream credentials.
	if cfg.ForwardEnabled() {
		fwd, err = forward.New(forward.Options{
			TargetURL:     cfg.ForwardURL,
			Protocol:      cfg.ForwardProtocol,
			Timeout:       config.ForwardTimeout,
			BearerToken:   cfg.ResolvedForwardBearerToken,
			BasicAuthUser: cfg.ForwardBasicAuthUser,
			BasicAuthPass: cfg.ResolvedForwardBasicAuthPass,
			CAPEM:         cfg.ResolvedForwardCAPEM,
			Observer:      metrics,
			Logger:        logger,
		})
		if err != nil {
			cfg.ZeroForwardSecrets()
			return err
		}
		defer fwd.Close()
	}
	cfg.ZeroForwardSecrets()

	// Initialise history scratch storage BEFORE binding sockets so invalid,
	// unwritable, locked, or foreign explicit -data-dir values fail closed
	// before any port is opened. Register histMgr.Close() before store.Close()
	// so LIFO closes sessions first and wipes scratch data on exit or bind failure.
	histMgr, err = history.NewManager(history.ManagerOptions{
		Config:   cfg,
		Observer: metrics,
		Logger:   logger,
	})
	if err != nil {
		return err
	}
	defer func() { _ = histMgr.Close() }()

	lc := net.ListenConfig{}
	ln, err := lc.Listen(ctx, "tcp", cfg.Listen)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", cfg.Listen, err)
	}

	boundAddr := ln.Addr().String()
	store = session.NewStore(session.StoreOptions{
		Config:   cfg,
		History:  histMgr,
		Observer: metrics,
		Logger:   logger,
	})
	store.Start(ctx)
	defer store.Close()

	queryEngine = query.NewEngine(metrics)
	defer func() { _ = queryEngine.Close() }()

	handler := buildRouter(cfg, boundAddr, readiness, metrics, store, histMgr, queryEngine, fwd, logger)

	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()

	srv := &http.Server{
		Handler:           handler,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	scheme := "http"
	if certReloader != nil {
		scheme = "https"
		srv.TLSConfig = certReloader.TLSConfig()
		certReloader.Start(ctx)
		defer certReloader.Close()
	}

	if !cfg.AuthEnabled() {
		if host, _, splitErr := net.SplitHostPort(cfg.Listen); splitErr == nil && config.IsLoopbackHost(host) {
			printLoopbackBanner(stdout, scheme, boundAddr)
		}
	}
	logAttrs := []any{
		"addr", boundAddr,
		"scheme", scheme,
		"tls_enabled", cfg.TLSEnabled(),
		"version", version.Version,
		"auth_enabled", cfg.AuthEnabled(),
		"history_enabled", histMgr.Enabled(),
		"forward_enabled", cfg.ForwardEnabled(),
	}
	if cfg.ForwardEnabled() {
		logAttrs = append(logAttrs,
			"forward_target", cfg.SanitisedForwardURL(),
			"forward_protocol", cfg.ForwardProtocol,
		)
	}
	logger.Info("cardiscope listening", logAttrs...)

	errCh := make(chan error, 1)
	go func() {
		if certReloader != nil {
			errCh <- srv.ServeTLS(ln, "", "")
			return
		}
		errCh <- srv.Serve(ln)
	}()

	if opts.onListening != nil {
		opts.onListening(boundAddr)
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
		cancelBase()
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
	histMgr *history.Manager,
	queryEngine *query.Engine,
	fwd *forward.RemoteWriteForwarder,
	logger *slog.Logger,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", selfobs.HandleHealthz(version.Version))
	mux.HandleFunc("GET /readyz", selfobs.HandleReadyz(readiness))
	mux.Handle("GET /metrics", store.MetricsGuard(metrics.HandleMetrics()))

	previewPipeline := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	ingestPipeline := previewPipeline
	if fwd != nil {
		ingestPipeline = &pipeline.Pipeline{
			Mode:      pipeline.ModeEnforce,
			Forwarder: fwd,
		}
	}

	limiter := ingest.NewLimiter()
	var obs selfobs.Observer = metrics
	if metrics == nil {
		obs = selfobs.NopObserver{}
	}
	historyEnabled := histMgr.Enabled()

	ingestHandler := ingest.NewHandler(ingest.Options{
		Readiness:     readiness,
		Observer:      obs,
		Pipeline:      ingestPipeline,
		Resolver:      store,
		Limiter:       limiter,
		Logger:        logger,
		RetainSamples: historyEnabled || cfg.ForwardEnabled(),
	})
	mux.Handle("/api/v1/write", ingestHandler)

	var fwdStatus api.ForwardingStatus
	if cfg.ForwardEnabled() {
		fwdStatus = api.ForwardingStatus{
			Configured: true,
			Mode:       "preview",
			Protocol:   cfg.ForwardProtocol,
		}
	}

	apiHandler := api.NewHandler(api.Options{
		Store:         store,
		History:       histMgr,
		Query:         queryEngine,
		Limiter:       limiter,
		Pipeline:      previewPipeline,
		Readiness:     readiness,
		Observer:      obs,
		Logger:        logger,
		RetainSamples: historyEnabled,
		Forwarding:    fwdStatus,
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

func printLoopbackBanner(w io.Writer, scheme, boundAddr string) {
	_, _ = fmt.Fprintf(w, `cardiscope listening on %s://%s

Point Grafana Alloy at this instance:

  prometheus.remote_write "cardiscope" {
    endpoint {
      url              = "%s://%s/api/v1/write"
      protobuf_message = "io.prometheus.write.v2.Request"
    }
  }
`, scheme, boundAddr, scheme, boundAddr)
}
