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
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime/debug"
	"sync"
	"syscall"
	"time"

	"github.com/rknightion/cardiscope/internal/api"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/forward"
	"github.com/rknightion/cardiscope/internal/history"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/query"
	"github.com/rknightion/cardiscope/internal/scrape"
	"github.com/rknightion/cardiscope/internal/selfobs"
	"github.com/rknightion/cardiscope/internal/version"
	"github.com/rknightion/cardiscope/internal/web"
	"github.com/rknightion/cardiscope/internal/workspace"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Args[1:], os.Getenv, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "cardiscope: %v\n", err)
		os.Exit(1)
	}
}

// memLimitBytesPerMillionSeries is the GOMEMLIMIT a workspace needs per
// 1,000,000 series: 1600 MiB in a 2 GiB container at the 1M default, as sized
// in docs/design.md (Unified Process-Wide Memory Budget, #117).
const memLimitBytesPerMillionSeries int64 = 1600 << 20

// memoryLimitWarning returns the GOMEMLIMIT suggested for maxSeries and
// whether limit falls below it. An unset limit (math.MaxInt64) never warns.
// It does not read cgroup limits.
func memoryLimitWarning(limit int64, maxSeries int) (suggested int64, warn bool) {
	suggested = memLimitBytesPerMillionSeries * int64(maxSeries) / 1_000_000
	return suggested, limit < suggested
}

func run(ctx context.Context, args []string, getenv func(string) string, stdout, stderr io.Writer) error {
	return runServer(ctx, args, getenv, stdout, stderr, nil)
}

type serverOptions struct {
	onListening             func(addr string)
	tlsReloadInterval       time.Duration
	authTokenReloadInterval time.Duration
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

	if limit := debug.SetMemoryLimit(-1); limit != math.MaxInt64 {
		if suggested, warn := memoryLimitWarning(limit, cfg.MaxSeriesGlobal); warn {
			logger.Warn("GOMEMLIMIT is below the memory the -max-series cap is sized for; raise the container limit and GOMEMLIMIT or lower -max-series",
				"gomemlimit_bytes", limit,
				"suggested_bytes", suggested,
				"max_series", cfg.MaxSeriesGlobal)
		}
	}

	// Validate active scrape allowlist and IP policy BEFORE opening scratch
	// history files or listening sockets so invalid rules fail closed early.
	var scrapePolicy *scrape.Policy
	if cfg.ScrapeEnabled {
		scrapePolicy, err = scrape.ParsePolicy(cfg.ScrapeAllowHosts, cfg.ScrapeAllowPrivate)
		if err != nil {
			cfg.ZeroForwardSecrets()
			return err
		}
	} else if len(cfg.ScrapeAllowHosts) > 0 || cfg.ScrapeAllowPrivate {
		logger.Warn("active scraping is disabled; ignoring configured scrape allowlist or private-IP flags")
	}

	readiness := selfobs.NewReadiness()
	var (
		ws           *workspace.Workspace
		histMgr      *history.Manager
		queryEngine  *query.Engine
		certReloader *tlsReloader
		fwd          *forward.RemoteWriteForwarder
		scrapeMgr    *scrape.Manager
	)
	metrics := selfobs.NewMetrics(selfobs.MetricsOptions{
		ActiveSeries: func() int64 {
			if ws == nil {
				return 0
			}
			return ws.ActiveSeries()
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
		ScrapeTargetsActive: func() int {
			if scrapeMgr == nil {
				return 0
			}
			return scrapeMgr.ActiveTargets()
		},
		ScrapeInflight: func() int {
			if scrapeMgr == nil {
				return 0
			}
			return scrapeMgr.Inflight()
		},
		CatalogueOverflowRecords: func() map[string]uint64 {
			if ws == nil {
				return nil
			}
			return ws.Catalogue.OverflowRecordsByReason()
		},
		CatalogueOverflowMetrics: func() int {
			if ws == nil {
				return 0
			}
			return ws.Catalogue.OverflowMetricsAtSweep()
		},
		CatalogueOverflowSketches: func() int {
			if ws == nil {
				return 0
			}
			return ws.Catalogue.OverflowSketchesInUse()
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
	// on cfg BEFORE initialising history or the workspace so no other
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
	// before any port is opened. Register histMgr.Close() before ws.Close()
	// so LIFO closes the workspace first and wipes scratch data on exit or bind failure.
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

	previewPipeline := &pipeline.Pipeline{
		Mode:      pipeline.ModePredictOnly,
		Evaluator: pipeline.NopEvaluator{},
		Forwarder: pipeline.NopForwarder{},
	}
	limiter := ingest.NewLimiter()
	retainSamples := histMgr.Enabled()

	var lifecycleHook workspace.LifecycleHook
	if cfg.ScrapeEnabled {
		// Active scraping always runs on previewPipeline (ModePredictOnly / NopForwarder)
		// so scraped exposition batches never forward downstream even when the
		// workspace has enforce_forwarding enabled (docs/design.md Sections 12 & 13).
		scrapeMgr = scrape.NewManager(scrape.ManagerOptions{
			Policy:         scrapePolicy,
			Limiter:        limiter,
			Pipeline:       previewPipeline,
			Readiness:      readiness,
			Observer:       metrics,
			ScrapeObserver: metrics,
			UserAgent:      "cardiscope/" + version.Version,
			Logger:         logger,
			RetainSamples:  retainSamples,
		})
		lifecycleHook = scrapeMgr
	}

	boundAddr := ln.Addr().String()
	ws = workspace.New(workspace.Options{
		Config:                  cfg,
		History:                 histMgr,
		LifecycleHook:           lifecycleHook,
		Observer:                metrics,
		Logger:                  logger,
		AuthTokenReloadInterval: opts.authTokenReloadInterval,
	})
	ws.Start(ctx)
	defer ws.Close()

	queryEngine = query.NewEngine(metrics)
	defer func() { _ = queryEngine.Close() }()

	// Registered last so LIFO shutdown runs scrapeMgr.Close() immediately after
	// srv.Shutdown, before queryEngine.Close(), ws.Close(), histMgr.Close(), and fwd.Close().
	if scrapeMgr != nil {
		defer scrapeMgr.Close()
	}

	handler := buildRouter(cfg, boundAddr, readiness, metrics, ws, histMgr, queryEngine, fwd, previewPipeline, limiter, scrapeMgr, logger)

	baseCtx, cancelBase := context.WithCancel(context.Background())
	defer cancelBase()

	newConns := &newConnTracker{}
	srv := &http.Server{
		ConnState:         newConns.track,
		Handler:           handler,
		BaseContext:       func(net.Listener) context.Context { return baseCtx },
		ErrorLog:          slog.NewLogLogger(logger.Handler(), slog.LevelWarn),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	// Shutdown closes the listeners, then runs this hook.
	srv.RegisterOnShutdown(newConns.closeAll)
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
		"scrape_enabled", cfg.ScrapeEnabled,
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

// newConnTracker records connections that have not yet delivered a request
// (http.StateNew). net/http's Shutdown treats such a connection as busy until
// it is about five seconds old, which an unused spare dial or a browser
// preconnect never outgrows within config.ShutdownTimeout, so shutdown fails
// with a deadline error. Once Shutdown has started, the server drops any
// request it reads on a StateNew connection without answering it, so closing
// these connections at shutdown loses nothing a client would have received.
type newConnTracker struct {
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func (t *newConnTracker) track(c net.Conn, state http.ConnState) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if state == http.StateNew {
		if t.conns == nil {
			t.conns = make(map[net.Conn]struct{})
		}
		t.conns[c] = struct{}{}
		return
	}
	delete(t.conns, c)
}

func (t *newConnTracker) closeAll() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for c := range t.conns {
		_ = c.Close()
		delete(t.conns, c)
	}
}

func buildRouter(
	cfg config.Config,
	boundAddr string,
	readiness *selfobs.Readiness,
	metrics *selfobs.Metrics,
	ws *workspace.Workspace,
	histMgr *history.Manager,
	queryEngine *query.Engine,
	fwd *forward.RemoteWriteForwarder,
	previewPipeline *pipeline.Pipeline,
	limiter *ingest.Limiter,
	scrapeMgr *scrape.Manager,
	logger *slog.Logger,
) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", selfobs.HandleHealthz(version.Version))
	mux.HandleFunc("GET /readyz", selfobs.HandleReadyz(readiness))
	mux.Handle("GET /metrics", ws.MetricsGuard(metrics.HandleMetrics()))

	if previewPipeline == nil {
		previewPipeline = &pipeline.Pipeline{
			Mode:      pipeline.ModePredictOnly,
			Evaluator: pipeline.NopEvaluator{},
			Forwarder: pipeline.NopForwarder{},
		}
	}
	ingestPipeline := previewPipeline
	if fwd != nil {
		ingestPipeline = &pipeline.Pipeline{
			Mode:      pipeline.ModeEnforce,
			Forwarder: fwd,
		}
	}
	if limiter == nil {
		limiter = ingest.NewLimiter()
	}
	var obs selfobs.Observer = metrics
	if metrics == nil {
		obs = selfobs.NopObserver{}
	}
	historyEnabled := histMgr.Enabled()

	ingestHandler := ingest.NewHandler(ingest.Options{
		Readiness:     readiness,
		Observer:      obs,
		Pipeline:      ingestPipeline,
		Resolver:      ws,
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
		Workspace:        ws,
		History:          histMgr,
		Query:            queryEngine,
		Scraper:          scrapeMgr,
		Limiter:          limiter,
		Pipeline:         previewPipeline,
		Readiness:        readiness,
		Observer:         obs,
		Logger:           logger,
		RetainSamples:    historyEnabled,
		Forwarding:       fwdStatus,
		MaxSeries:        cfg.MaxSeriesGlobal,
		SnapshotMaxBytes: cfg.SnapshotMaxBytes,
	})
	mux.Handle("/api/v1/", workspace.CSRF(apiHandler))
	mux.Handle("/", web.NewHandler(web.Options{
		ListenAddr:  boundAddr,
		AuthChecker: ws.IsUIAuthenticated,
	}))

	var h http.Handler = mux
	if !cfg.AuthEnabled() {
		h = workspace.HostGuard(cfg.AllowedHosts, h)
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
