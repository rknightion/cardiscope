// SPDX-License-Identifier: Apache-2.0

// Package web serves the embedded server-rendered web UI, its static embedded
// CSS/JS assets with content-hash cache busting, and the HTTP security headers
// middleware.
package web

import (
	"bytes"
	"crypto/sha256"
	"embed"
	"encoding/binary"
	"encoding/hex"
	"html/template"
	"net/http"
	"strings"

	"github.com/rknightion/cardiscope/internal/version"
)

// ContentSecurityPolicy is the strict CSP applied across all UI, probe, and
// API responses without 'unsafe-inline'.
const ContentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; font-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"

const immutableCacheControl = "public, max-age=31536000, immutable"

// Embed templates and routed static assets only. Licences for uPlot,
// Phosphor and the bundled fonts ship with images and archives but are
// never embedded or served over HTTP.
//
//go:embed index.html.tmpl login.html.tmpl assets/app.css assets/*.js assets/vendor/uplot.min.css assets/vendor/uplot.iife.min.js assets/fonts/*.woff2
var embeddedFiles embed.FS

// appModuleFiles lists the frontend JS modules embedded and loaded in exact
// execution order after charts.js (and core.js -> app.js on the login page).
var appModuleFiles = []string{
	"assets/core.js",
	"assets/workspace.js",
	"assets/overflow.js",
	"assets/overview.js",
	"assets/metric-detail.js",
	"assets/explore.js",
	"assets/labels.js",
	"assets/rules.js",
	"assets/output.js",
	"assets/ingest-modals.js",
	"assets/app.js",
}

type staticAsset struct {
	route       string
	contentType string
	body        []byte
}

var (
	indexTmpl    = template.Must(template.ParseFS(embeddedFiles, "index.html.tmpl"))
	loginTmpl    = template.Must(template.ParseFS(embeddedFiles, "login.html.tmpl"))
	appCSSBody   = mustReadEmbedded("assets/app.css")
	staticAssets = buildStaticAssets()
	assetHash    = computeStaticAssetsHash(staticAssets)
)

func buildStaticAssets() []staticAsset {
	assets := []staticAsset{
		{route: "/assets/app.css", contentType: "text/css; charset=utf-8", body: appCSSBody},
		{route: "/assets/vendor/uplot.min.css", contentType: "text/css; charset=utf-8", body: mustReadEmbedded("assets/vendor/uplot.min.css")},
		{route: "/assets/vendor/uplot.iife.min.js", contentType: "text/javascript; charset=utf-8", body: mustReadEmbedded("assets/vendor/uplot.iife.min.js")},
		{route: "/assets/charts.js", contentType: "text/javascript; charset=utf-8", body: mustReadEmbedded("assets/charts.js")},
	}
	for _, name := range appModuleFiles {
		route := "/assets/" + strings.TrimPrefix(name, "assets/")
		assets = append(assets, staticAsset{
			route:       route,
			contentType: "text/javascript; charset=utf-8",
			body:        mustReadEmbedded(name),
		})
	}
	// Keep previous font URLs for browsers holding the immutable v2 stylesheet.
	assets = append(assets,
		staticAsset{route: "/assets/fonts/HankenGrotesk-Variable.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/HankenGrotesk-Variable.woff2")},
		staticAsset{route: "/assets/fonts/JetBrainsMono-Regular.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/JetBrainsMono-Regular.woff2")},
		staticAsset{route: "/assets/fonts/JetBrainsMono-SemiBold.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/JetBrainsMono-SemiBold.woff2")},
		staticAsset{route: "/assets/fonts/space-grotesk-latin-ext.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/space-grotesk-latin-ext.woff2")},
		staticAsset{route: "/assets/fonts/space-grotesk-latin.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/space-grotesk-latin.woff2")},
		staticAsset{route: "/assets/fonts/space-grotesk-vietnamese.woff2", contentType: "font/woff2", body: mustReadEmbedded("assets/fonts/space-grotesk-vietnamese.woff2")},
	)
	return assets
}

func computeStaticAssetsHash(assets []staticAsset) string {
	parts := make([][]byte, len(assets))
	for i, a := range assets {
		parts[i] = a.body
	}
	return computeAssetHash(parts...)
}

func mustReadEmbedded(name string) []byte {
	b, err := embeddedFiles.ReadFile(name)
	if err != nil {
		panic("web: read embedded asset " + name + ": " + err.Error())
	}
	return b
}

func computeAssetHash(parts ...[]byte) string {
	h := sha256.New()
	var lenBuf [8]byte
	for _, p := range parts {
		binary.LittleEndian.PutUint64(lenBuf[:], uint64(len(p)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(p)
	}
	sum := h.Sum(nil)
	return hex.EncodeToString(sum[:4])
}

type pageData struct {
	Version    string
	ListenAddr string
	Scheme     string
	AssetHash  string
}

// Options configures the embedded web UI handler.
type Options struct {
	ListenAddr  string
	AuthChecker func(*http.Request) bool
}

// NewHandler returns the HTTP handler for the embedded web UI and its static
// assets (/assets/app.css, /assets/app.js, /assets/charts.js, vendored uPlot
// CSS/JS, and self-hosted .woff2 fonts). Probes (/healthz and /readyz) are
// served by internal/selfobs, and callers wrap the top-level router with
// SecurityHeaders.
func NewHandler(opts Options) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", handleIndex(opts))
	for _, asset := range staticAssets {
		mux.HandleFunc("GET "+asset.route, handleStaticAsset(asset.contentType, asset.body))
	}
	return mux
}

// SecurityHeaders applies strict security response headers around next.
func SecurityHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Content-Security-Policy", ContentSecurityPolicy)
		next.ServeHTTP(w, r)
	})
}

func handleIndex(opts Options) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var (
			tmpl *template.Template
			data pageData
		)
		if opts.AuthChecker != nil && !opts.AuthChecker(r) {
			tmpl = loginTmpl
			data = pageData{
				Version:   version.String(),
				AssetHash: assetHash,
			}
		} else {
			scheme := "http"
			if r.TLS != nil {
				scheme = "https"
			}
			tmpl = indexTmpl
			data = pageData{
				Version:    version.String(),
				ListenAddr: opts.ListenAddr,
				Scheme:     scheme,
				AssetHash:  assetHash,
			}
		}
		var buf bytes.Buffer
		if err := tmpl.Execute(&buf, data); err != nil {
			http.Error(w, "internal render error", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
	}
}

func handleStaticAsset(contentType string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType)
		w.Header().Set("Cache-Control", immutableCacheControl)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(body)
	}
}
