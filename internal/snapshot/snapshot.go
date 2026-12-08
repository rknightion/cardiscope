// SPDX-License-Identifier: Apache-2.0

// Package snapshot reads and writes catalogue snapshot files (#18): a
// gzip-compressed stream of newline-delimited JSON records holding every
// captured series' full label set, the metric table, the workspace ingest
// state, and the rule set, so another cardiscope can load them into a
// catalogue, freeze it, and give the same predictions the source gave.
//
// Snapshot files hold raw metric names, label names, label values, help and
// unit text. Nothing in this package logs, and every error it returns carries
// only a fixed reason code, a record field path, a line number, and (for a
// capacity refusal) a fixed catalogue cap reason, never file content.
package snapshot

import (
	"errors"
	"strconv"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

const (
	// Format is the fixed header.format value.
	Format = "cardiscope.catalogue-snapshot"
	// Version is the only format version this package reads and writes.
	Version = 1
	// FileName is the fixed download name of a version 1 snapshot.
	FileName = "cardiscope-snapshot.v1.ndjson.gz"

	// MaxCompressedBytes caps an import request body. The HTTP layer enforces
	// it with http.MaxBytesReader; this package does not see the compressed
	// size.
	MaxCompressedBytes int64 = 256 << 20
	// MaxDecompressedBytes is the default cap on the decompressed stream on
	// import and the sizing pass on export when WriteOptions or LoadOptions
	// leaves MaxDecompressedBytes zero.
	MaxDecompressedBytes int64 = config.DefaultSnapshotMaxBytes
	// MaxLineBytes caps one record, excluding its newline. The largest legal
	// series line is under 3.5 MiB.
	MaxLineBytes = 4 << 20
	// MaxSourceVersionBytes caps header.cardiscope_version, which must be
	// printable ASCII.
	MaxSourceVersionBytes = 64

	// loadBatchSeries and loadBatchBytes bound one admission batch.
	loadBatchSeries = 1000
	loadBatchBytes  = 4 << 20

	// minIncludedDPM and maxIncludedDPM mirror workspace.MinIncludedDPM and
	// workspace.MaxIncludedDPM, which this package cannot import (the
	// workspace imports it); a test keeps them equal.
	minIncludedDPM = 0.01
	maxIncludedDPM = 1000.0
)

// Reason codes. Each Error carries exactly one.
const (
	ReasonNotGzip            = "not_gzip"
	ReasonCorrupt            = "corrupt_or_truncated"
	ReasonTooLarge           = "too_large"
	ReasonUnsupportedFormat  = "unsupported_format"
	ReasonUnsupportedVersion = "unsupported_version"
	ReasonUnknownRecordType  = "unknown_record_type"
	ReasonOutOfOrder         = "record_out_of_order"
	ReasonMissingEnd         = "missing_end"
	ReasonDataAfterEnd       = "data_after_end"
	ReasonLineTooLong        = "line_too_long"
	ReasonInvalidUTF8        = "invalid_utf8"
	ReasonInvalidRecord      = "invalid_record"
	ReasonInvalidHeader      = "invalid_header"
	ReasonInvalidLabel       = "invalid_label"
	ReasonTooManyLabels      = "too_many_labels"
	ReasonMissingMetricName  = "missing_metric_name"
	ReasonDuplicateSeries    = "duplicate_series"
	ReasonInvalidMetric      = "invalid_metric"
	ReasonDuplicateMetric    = "duplicate_metric"
	ReasonMissingMetric      = "missing_metric_record"
	ReasonMetadataNotStored  = "metadata_not_stored"
	ReasonCountMismatch      = "count_mismatch"
	ReasonInvalidRules       = "invalid_rules"
	ReasonExceedsSeriesCap   = "exceeds_series_cap"
	ReasonExceedsCapacity    = "exceeds_capacity"
)

// Error is a rejected snapshot. Its fields and message never hold file
// content: Field is a record field path such as "series.labels", Line the
// 1-based line of the record (0 when the failure is not tied to one), and
// CapReason the catalogue cap that refused a record for ReasonExceedsCapacity
// (for example "series_limit" or "metric_series_limit").
type Error struct {
	Reason    string
	Field     string
	Line      int64
	CapReason string
}

func (e *Error) Error() string {
	msg := "snapshot: " + e.Reason
	if e.Field != "" {
		msg += " (" + e.Field + ")"
	}
	if e.Line > 0 {
		msg += " at line " + strconv.FormatInt(e.Line, 10)
	}
	if e.CapReason != "" {
		msg += ": " + e.CapReason
	}
	return msg
}

// TooLarge reports whether the stream exceeded the decompressed size cap
// (an HTTP 413 rather than a 422).
func (e *Error) TooLarge() bool { return e.Reason == ReasonTooLarge }

// ErrTooLarge is returned by Write when the catalogue's snapshot would exceed
// the decompressed size cap, before any byte is written, or, when the live
// catalogue grows past it during the write, part-way through; the partial
// output then has no end record or gzip trailer, so Load rejects it.
var ErrTooLarge = errors.New("snapshot: exceeds the decompressed size cap")

// Header is the first record of a snapshot.
type Header struct {
	Type                string      `json:"type"`
	Format              string      `json:"format"`
	Version             int         `json:"version"`
	CardiscopeVersion   string      `json:"cardiscope_version"`
	ExportedAt          time.Time   `json:"exported_at"`
	CapturedAt          time.Time   `json:"captured_at"`
	Series              int64       `json:"series"`
	ActiveWindowSeconds int64       `json:"active_window_seconds"`
	IncludedDPM         float64     `json:"included_dpm"`
	DPMKnown            bool        `json:"dpm_known"`
	Ingest              IngestState `json:"ingest"`
}

// IngestState is the source workspace's ingest state at export.
type IngestState struct {
	CapReached                bool   `json:"cap_reached"`
	CapReason                 string `json:"cap_reason"`
	OverflowEstimatedSeries   int64  `json:"overflow_estimated_series"`
	OutOfOrderSamples         uint64 `json:"out_of_order_samples"`
	DuplicateTimestampSamples uint64 `json:"duplicate_timestamp_samples"`
}

// metricRecord is one row of the source metric table. The #19 per-metric
// overflow state carried is OverflowSamples only: the overflowing flag,
// sketch estimate, and reason are live, time-windowed state that a frozen
// catalogue does not report.
type metricRecord struct {
	Type                      string   `json:"type"`
	Name                      string   `json:"name"`
	MetricType                string   `json:"metric_type"`
	Help                      string   `json:"help"`
	Unit                      string   `json:"unit"`
	ActiveSeries              int64    `json:"active_series"`
	EstimatedDPM              *float64 `json:"estimated_dpm"`
	HasNativeHistogram        bool     `json:"has_native_histogram"`
	OutOfOrderSamples         uint64   `json:"out_of_order_samples"`
	DuplicateTimestampSamples uint64   `json:"duplicate_timestamp_samples"`
	OverflowSamples           uint64   `json:"overflow_samples"`
}

type endRecord struct {
	Type    string `json:"type"`
	Series  int64  `json:"series"`
	Metrics int64  `json:"metrics"`
}

const (
	typeHeader = "header"
	typeRules  = "rules"
	typeSeries = "series"
	typeMetric = "metric"
	typeEnd    = "end"
)

// capReasons lists the workspace cap reasons a header may carry.
var capReasons = map[string]bool{
	"series_limit":     true,
	"label_pair_limit": true,
	"label_name_limit": true,
	"string_memory":    true,
	"metric_limit":     true,
}

// refusalOrder is the order in which Load names a refused series' reason:
// the workspace cap reasons, then the per-metric (#19) limit.
var refusalOrder = [...]string{"series_limit", "label_pair_limit", "label_name_limit", "string_memory", "metric_limit", "metric_series_limit"}

// validSourceVersion reports whether v is 1-64 bytes of printable ASCII.
func validSourceVersion(v string) bool {
	if v == "" || len(v) > MaxSourceVersionBytes {
		return false
	}
	for i := range len(v) {
		if v[i] < 0x20 || v[i] > 0x7e {
			return false
		}
	}
	return true
}
