// SPDX-License-Identifier: Apache-2.0

package api

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/snapshot"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// Snapshot routes (#18, docs/design.md Section 15).
const (
	routeSnapshotExport = "/api/v1/workspace/snapshot"
	routeSnapshotImport = "/api/v1/workspace/import"

	// snapshotIdleTimeout is how far ahead a snapshot transfer's read or
	// write deadline is moved after each snapshotDeadlineStep bytes, and
	// snapshotDeadlineCeiling how long after the request started no deadline
	// is moved past. The server's own 30s ReadTimeout and WriteTimeout run
	// from the end of the request headers, which a large transfer outlasts.
	snapshotIdleTimeout     = 30 * time.Second
	snapshotDeadlineStep    = 1 << 20
	snapshotDeadlineCeiling = 10 * time.Minute

	msgReadOnly        = "workspace holds an imported snapshot; reset it to receive data"
	msgImporting       = "a snapshot import is in progress"
	msgIntervalTargets = "remove interval scrape targets before importing a snapshot"
	msgSnapshotBusy    = "another snapshot export or import is running"
	msgUnchanged       = "snapshot rejected; workspace unchanged"
	msgEmptied         = "snapshot rejected; workspace reset and empty"
)

// SnapshotInfo describes the imported snapshot a read-only workspace holds.
type SnapshotInfo struct {
	CapturedAt time.Time `json:"captured_at"`
	ExportedAt time.Time `json:"exported_at"`
	ImportedAt time.Time `json:"imported_at"`
	// SourceVersion is the exporting cardiscope's version: at most 64 bytes
	// of printable ASCII.
	SourceVersion string `json:"source_version"`
	FormatVersion int    `json:"format_version"`
}

// ImportResponse is returned by POST /api/v1/workspace/import.
type ImportResponse struct {
	Workspace WorkspaceSummary `json:"workspace"`
	Series    int64            `json:"series"`
	Metrics   int              `json:"metrics"`
}

// snapshotLimits are the snapshot routes' size caps and transfer deadlines;
// tests shrink them.
type snapshotLimits struct {
	maxCompressed   int64 // import request body
	maxDecompressed int64 // export sizing pass
	idle            time.Duration
	step            int64
	ceiling         time.Duration
	importFn        func(context.Context, *workspace.Workspace, io.Reader, workspace.ImportOptions) (workspace.ImportResult, error)
}

func defaultSnapshotLimits() snapshotLimits {
	return snapshotLimits{
		maxCompressed:   snapshot.MaxCompressedBytes,
		maxDecompressed: snapshot.MaxDecompressedBytes,
		idle:            snapshotIdleTimeout,
		step:            snapshotDeadlineStep,
		ceiling:         snapshotDeadlineCeiling,
		importFn: func(ctx context.Context, ws *workspace.Workspace, body io.Reader, opts workspace.ImportOptions) (workspace.ImportResult, error) {
			return ws.Import(ctx, body, opts)
		},
	}
}

// snapshotOp is one export or import, for its counter and log line. The log
// line carries the route, counts, byte sizes, duration, and fixed outcome and
// reason codes, never file content or the query string.
type snapshotOp struct {
	h            *Handler
	op, route    string
	start        time.Time
	series       int64
	metrics      int64
	compressed   int64
	decompressed int64
	reason       string
	line         int64
}

func (h *Handler) newSnapshotOp(op, route string) *snapshotOp {
	return &snapshotOp{h: h, op: op, route: route, start: time.Now()}
}

func (o *snapshotOp) finish(outcome string) {
	o.h.snapshotObserver.ObserveSnapshotOperation(o.op, outcome)
	level := slog.LevelInfo
	if outcome == "error" {
		level = slog.LevelError
	}
	attrs := []any{
		"route", o.route,
		"outcome", outcome,
		"series", o.series,
		"metrics", o.metrics,
		"compressed_bytes", o.compressed,
		"decompressed_bytes", o.decompressed,
		"duration_ms", time.Since(o.start).Milliseconds(),
	}
	if o.reason != "" {
		attrs = append(attrs, "reason", o.reason, "line", o.line)
	}
	o.h.logger.Log(context.Background(), level, "snapshot "+o.op, attrs...)
}

// acquireSnapshot claims the process-wide snapshot operation slot without
// waiting, or writes 429 limit_exceeded.
func (h *Handler) acquireSnapshot(w http.ResponseWriter, r *http.Request) bool {
	if err := h.snapshotSem.Acquire(r.Context(), 0); err != nil {
		w.Header().Set("Retry-After", "1")
		writeError(w, http.StatusTooManyRequests, "limit_exceeded", msgSnapshotBusy)
		return false
	}
	return true
}

// transferDeadlines moves a snapshot transfer's connection deadlines to idle
// from now, never past start + ceiling. http.ResponseController reaches the
// connection through the original ResponseWriter; a writer it cannot reach
// (httptest.ResponseRecorder) leaves the server's own timeouts in place.
type transferDeadlines struct {
	rc    *http.ResponseController
	idle  time.Duration
	limit time.Time
}

func (h *Handler) newTransferDeadlines(w http.ResponseWriter, start time.Time) *transferDeadlines {
	return &transferDeadlines{rc: http.NewResponseController(w), idle: h.snap.idle, limit: start.Add(h.snap.ceiling)}
}

func (d *transferDeadlines) next() time.Time {
	if t := time.Now().Add(d.idle); t.Before(d.limit) {
		return t
	}
	return d.limit
}

func (d *transferDeadlines) moveRead()  { _ = d.rc.SetReadDeadline(d.next()) }
func (d *transferDeadlines) moveWrite() { _ = d.rc.SetWriteDeadline(d.next()) }

// importBody reads the request body, moving the read and write deadlines
// before each read once step bytes have arrived since the last move, so an
// upload that keeps arriving outlives the server's ReadTimeout and one that
// stalls for idle is dropped. It never moves a deadline after the body ends:
// net/http then clears the read deadline for its own background read.
type importBody struct {
	r     io.Reader
	dl    *transferDeadlines
	step  int64
	since int64
	n     int64
	ended bool
	err   error // the first error other than io.EOF the body returned
}

func (b *importBody) Read(p []byte) (int, error) {
	if !b.ended && b.since >= b.step {
		b.dl.moveRead()
		b.dl.moveWrite()
		b.since = 0
	}
	n, err := b.r.Read(p)
	b.n += int64(n)
	b.since += int64(n)
	if err != nil {
		b.ended = true
		if !errors.Is(err, io.EOF) && b.err == nil {
			b.err = err
		}
	}
	return n, err
}

// exportWriter streams the compressed snapshot to the response. It sends the
// download headers with the first byte, so a refusal before then can still
// answer with an error, and writes at most step bytes at a time, flushing and
// moving the write deadline after each step: a reader that keeps reading
// outlives the server's WriteTimeout and one that stalls for idle is dropped.
type exportWriter struct {
	w     http.ResponseWriter
	dl    *transferDeadlines
	step  int64
	since int64
	n     int64
	err   error // the first error writing to the response
}

func (e *exportWriter) Write(p []byte) (int, error) {
	if e.err != nil {
		return 0, e.err
	}
	if e.n == 0 && len(p) > 0 {
		hdr := e.w.Header()
		hdr.Set("Content-Type", "application/gzip")
		hdr.Set("Content-Disposition", `attachment; filename="`+snapshot.FileName+`"`)
		e.w.WriteHeader(http.StatusOK)
	}
	written := 0
	for len(p) > 0 {
		if e.since >= e.step {
			if err := e.dl.rc.Flush(); err != nil {
				e.err = err
				return written, err
			}
			e.dl.moveWrite()
			e.since = 0
		}
		k, err := e.w.Write(p[:min(int64(len(p)), e.step-e.since)])
		written += k
		e.n += int64(k)
		e.since += int64(k)
		p = p[k:]
		if err != nil {
			e.err = err
			return written, err
		}
	}
	return written, nil
}

// routeSnapshotExport serves GET /api/v1/workspace/snapshot: the workspace's
// captured series, metric table, ingest state, and rules as a
// cardiscope-snapshot.v1.ndjson.gz download.
func (h *Handler) routeSnapshotExport(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	ws, p, ok := h.authenticatePrincipal(w, r)
	if !ok {
		return
	}
	// The export returns every captured value and costs seconds of CPU, so a
	// cross-site page must not start one with the browser's credential.
	if (p.ViaCookie || !ws.AuthEnabled()) && !checkPromSameOrigin(r) {
		writeError(w, http.StatusForbidden, "forbidden", "cross-origin snapshot export rejected")
		return
	}
	op := h.newSnapshotOp("export", routeSnapshotExport)
	if ws.State() == workspace.StateImporting {
		writeError(w, http.StatusConflict, "conflict", msgImporting)
		op.finish("conflict")
		return
	}
	if !h.acquireSnapshot(w, r) {
		op.finish("limit")
		return
	}
	defer h.snapshotSem.Release()
	// Only an import changes the state to importing, and it holds the slot.
	if ws.State() == workspace.StateImporting {
		writeError(w, http.StatusConflict, "conflict", msgImporting)
		op.finish("conflict")
		return
	}

	ruleSet, _ := ws.Rules()
	opts := snapshot.WriteOptions{
		Rules:                ruleSet,
		IncludedDPM:          ws.IncludedDPM(),
		Now:                  h.now().UTC(),
		MaxDecompressedBytes: h.snap.maxDecompressed,
	}
	if info := ws.Snapshot(); info != nil {
		opts.CapturedAt = info.CapturedAt
	}
	dl := h.newTransferDeadlines(w, op.start)
	dl.moveWrite()
	ew := &exportWriter{w: w, dl: dl, step: h.snap.step}
	stats, err := snapshot.Write(r.Context(), ew, ws.Catalogue, opts)
	op.series, op.metrics, op.decompressed, op.compressed = stats.Series, stats.Metrics, stats.DecompressedBytes, ew.n
	if err == nil {
		if ferr := dl.rc.Flush(); ferr != nil && !errors.Is(ferr, http.ErrNotSupported) {
			err = ferr
			ew.err = ferr
		}
	}
	if err == nil {
		op.finish("ok")
		return
	}

	outcome := "error"
	switch {
	case errors.Is(err, snapshot.ErrTooLarge):
		outcome = "too_large"
	case ew.err != nil || r.Context().Err() != nil:
		outcome = "canceled" //nolint:misspell // selfobs outcome contract
	}
	if ew.n == 0 {
		switch outcome {
		case "too_large":
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "snapshot exceeds the decompressed size limit")
		case "canceled": //nolint:misspell // selfobs outcome contract
			writeError(w, statusClientClosedRequest, "snapshot_canceled", "request canceled") //nolint:misspell // cardiscope API wire contract
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to export snapshot")
		}
		op.finish(outcome)
		return
	}
	// Part of the file is sent. Abort the connection so the client sees a
	// failed transfer rather than a complete response holding a truncated
	// file (which import would reject anyway).
	op.finish(outcome)
	panic(http.ErrAbortHandler)
}

// routeSnapshotImport serves POST /api/v1/workspace/import: it replaces the
// workspace's data with the uploaded snapshot and leaves it read-only until
// the next reset.
func (h *Handler) routeSnapshotImport(w http.ResponseWriter, r *http.Request) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	ws, ok := h.authenticate(w, r)
	if !ok {
		return
	}
	op := h.newSnapshotOp("import", routeSnapshotImport)
	// An HTML form cannot send application/gzip, which with workspace.CSRF
	// keeps a cross-site page from replacing the workspace.
	if mt, _, err := mime.ParseMediaType(strings.TrimSpace(r.Header.Get("Content-Type"))); err != nil || mt != "application/gzip" {
		writeError(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "Content-Type must be application/gzip")
		op.finish("invalid")
		return
	}
	opts, msg := parseImportQuery(r.URL.Query())
	if msg != "" {
		writeError(w, http.StatusBadRequest, "invalid_request", msg)
		op.finish("invalid")
		return
	}
	if r.ContentLength > h.snap.maxCompressed {
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", msgUnchanged+": the file exceeds the compressed size limit")
		op.finish("too_large")
		return
	}
	if !h.acquireSnapshot(w, r) {
		op.finish("limit")
		return
	}
	defer h.snapshotSem.Release()
	// A fast answer; Workspace.Import checks again under its lock.
	if ws.IntervalTargets() > 0 {
		writeError(w, http.StatusConflict, "conflict", msgIntervalTargets)
		op.finish("conflict")
		return
	}

	dl := h.newTransferDeadlines(w, op.start)
	dl.moveRead()
	dl.moveWrite()
	body := &importBody{r: http.MaxBytesReader(w, r.Body, h.snap.maxCompressed), dl: dl, step: h.snap.step}
	res, err := h.snap.importFn(r.Context(), ws, body, opts)
	op.compressed = body.n
	// The write deadline runs from the last record; a deadline already
	// passed (a stalled peer) stays passed.
	dl.moveWrite()
	if err != nil {
		h.writeImportError(w, r, op, body, err)
		return
	}
	op.series, op.metrics, op.decompressed = res.Series, res.Metrics, res.DecompressedBytes
	writeJSON(w, http.StatusOK, ImportResponse{
		Workspace: buildWorkspaceSummary(ws),
		Series:    res.Series,
		Metrics:   int(res.Metrics),
	})
	op.finish("ok")
}

// parseImportQuery reads rules=keep|replace (required) and an optional
// included_dpm, returning a fixed message for a bad value.
func parseImportQuery(q url.Values) (workspace.ImportOptions, string) {
	rv := q["rules"]
	if len(rv) != 1 || (rv[0] != string(workspace.ImportRulesKeep) && rv[0] != string(workspace.ImportRulesReplace)) {
		return workspace.ImportOptions{}, "rules must be keep or replace"
	}
	opts := workspace.ImportOptions{Rules: workspace.ImportRules(rv[0])}
	if dv, ok := q["included_dpm"]; ok {
		v, err := strconv.ParseFloat(dv[0], 64)
		if len(dv) != 1 || err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < workspace.MinIncludedDPM || v > workspace.MaxIncludedDPM {
			return workspace.ImportOptions{}, "included_dpm must be between 0.01 and 1000.0"
		}
		opts.IncludedDPM = &v
	}
	return opts, ""
}

// writeImportError maps an import failure to a fixed status, code, and
// message that says whether the workspace was reset. A malformed file gets
// one field error naming the record field and "<reason> at line <n>"; nothing
// from the file, the error chain's text, or the query string is echoed.
func (h *Handler) writeImportError(w http.ResponseWriter, r *http.Request, op *snapshotOp, body *importBody, err error) {
	state := msgUnchanged
	var ie *workspace.ImportError
	if errors.As(err, &ie) {
		state = msgEmptied
	}
	var (
		maxErr *http.MaxBytesError
		se     *snapshot.Error
	)
	isSnapErr := errors.As(err, &se)
	if isSnapErr {
		op.reason, op.line = se.Reason, se.Line
	}
	switch {
	case errors.Is(err, workspace.ErrIntervalTargets):
		writeError(w, http.StatusConflict, "conflict", msgIntervalTargets)
		op.finish("conflict")
	case errors.Is(err, workspace.ErrImporting):
		writeError(w, http.StatusConflict, "conflict", msgImporting)
		op.finish("conflict")
	case errors.As(err, &maxErr):
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", state+": the file exceeds the compressed size limit")
		op.finish("too_large")
	case isSnapErr && se.TooLarge():
		writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", state+": the decompressed file exceeds its size limit")
		op.finish("too_large")
	case isSnapErr:
		field := se.Field
		if field == "" {
			field = "file"
		}
		writeJSON(w, http.StatusUnprocessableEntity, ValidationErrorResponse{
			Error:       ErrorBody{Code: "validation_failed", Message: state},
			FieldErrors: []FieldError{{Field: field, Message: snapshotReasonMessage(se)}},
		})
		op.finish("invalid")
	case r.Context().Err() != nil:
		writeError(w, statusClientClosedRequest, "snapshot_canceled", state+": request canceled") //nolint:misspell // cardiscope API wire contract
		op.finish("canceled")                                                                     //nolint:misspell // selfobs outcome contract
	case body.err != nil:
		writeError(w, http.StatusBadRequest, "invalid_request", state+": failed to read request body")
		op.finish("canceled") //nolint:misspell // selfobs outcome contract
	case errors.Is(err, workspace.ErrInvalidImportRules), errors.Is(err, workspace.ErrInvalidIncludedDPM):
		writeError(w, http.StatusBadRequest, "invalid_request", state)
		op.finish("invalid")
	default:
		writeError(w, http.StatusInternalServerError, "internal_error", state)
		op.finish("error")
	}
}

// snapshotReasonMessage is "<reason>", then " at line <n>" when the failure
// is tied to a line, then the catalogue cap that refused a record or the flag
// that bounds the series count.
func snapshotReasonMessage(se *snapshot.Error) string {
	msg := se.Reason
	if se.Line > 0 {
		msg += " at line " + strconv.FormatInt(se.Line, 10)
	}
	switch {
	case se.Reason == snapshot.ReasonExceedsSeriesCap:
		msg += ": the file holds more series than -max-series"
	case se.CapReason != "":
		msg += ": " + se.CapReason
	}
	return msg
}

// newSnapshotSemaphore is the one process-wide snapshot operation slot.
func newSnapshotSemaphore() *limit.CountSemaphore { return limit.NewCountSemaphore(1) }
