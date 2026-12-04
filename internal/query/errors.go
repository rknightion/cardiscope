// SPDX-License-Identifier: Apache-2.0

// Package query implements cardiscope's embedded PromQL query engine, before
// and after rule overlay, and rolling history series pagination over
// internal/history without exposing Prometheus library types to callers.
package query

import (
	"context"
	"errors"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/parser"

	"github.com/rknightion/cardiscope/internal/limit"
)

// Typed sentinel errors classifying query failures without exposing raw query
// text, label values, metric names, or regular expressions.
var (
	ErrBadData           = errors.New("invalid query request")
	ErrLimitExceeded     = errors.New("query limit exceeded")
	ErrTooManyConcurrent = errors.New("too many concurrent queries")
	ErrTimeout           = errors.New("query timed out")
	ErrCanceled          = errors.New("query cancelled")
	ErrHistoryDisabled   = errors.New("metric history is disabled")
	ErrExecution         = errors.New("query execution failed")
)

// Error pairs a typed sentinel classification with a static, content-free
// message suitable for HTTP responses and structured logs.
type Error struct {
	Kind    error
	Message string
}

// Error returns the static content-free error message.
func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Kind != nil {
		return e.Kind.Error()
	}
	return ErrExecution.Error()
}

// Unwrap returns the sentinel Kind so callers can match with errors.Is.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Kind
}

func newError(kind error, msg string) *Error {
	return &Error{Kind: kind, Message: msg}
}

// mapError classifies any internal or upstream PromQL error strictly by Go
// type or sentinel into a static, content-free *Error. Upstream error strings
// are never forwarded because promql runtime errors can interpolate raw label
// values or query fragments.
func mapError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}

	var qe *Error
	if errors.As(err, &qe) {
		return qe
	}

	// promql.ErrStorage does not implement Unwrap(); unpack it explicitly.
	var storageErr promql.ErrStorage
	if errors.As(err, &storageErr) && storageErr.Err != nil {
		return mapError(ctx, storageErr.Err)
	}

	switch {
	case errors.Is(err, ErrBadData):
		return newError(ErrBadData, ErrBadData.Error())
	case errors.Is(err, ErrLimitExceeded):
		return newError(ErrLimitExceeded, ErrLimitExceeded.Error())
	case errors.Is(err, ErrTooManyConcurrent):
		return newError(ErrTooManyConcurrent, ErrTooManyConcurrent.Error())
	case errors.Is(err, ErrTimeout):
		return newError(ErrTimeout, ErrTimeout.Error())
	case errors.Is(err, ErrCanceled):
		return newError(ErrCanceled, ErrCanceled.Error())
	case errors.Is(err, ErrHistoryDisabled):
		return newError(ErrHistoryDisabled, ErrHistoryDisabled.Error())
	case errors.Is(err, ErrExecution):
		return newError(ErrExecution, ErrExecution.Error())
	}

	if errors.Is(err, limit.ErrPoolExhausted) || errors.Is(err, limit.ErrPoolLimitExceeded) {
		return newError(ErrLimitExceeded, "query memory limit exceeded")
	}

	var eqTimeout promql.ErrQueryTimeout
	if errors.As(err, &eqTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return newError(ErrTimeout, "query timed out")
	}

	var eqCanceled promql.ErrQueryCanceled
	if errors.As(err, &eqCanceled) || errors.Is(err, context.Canceled) {
		return newError(ErrCanceled, "query cancelled")
	}

	// Check query context state in case a downstream error occurred as a result
	// of timeout or cancellation.
	if ctx != nil {
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return newError(ErrTimeout, "query timed out")
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return newError(ErrCanceled, "query cancelled")
		}
	}

	var tooManySamples promql.ErrTooManySamples
	var tooManySeries promql.ErrTooManySeries
	var tooManySamplesRead promql.ErrTooManySamplesRead
	if errors.As(err, &tooManySamples) || errors.As(err, &tooManySeries) || errors.As(err, &tooManySamplesRead) {
		return newError(ErrLimitExceeded, "query sample limit exceeded")
	}

	var parseErrs parser.ParseErrors
	var parseErr *parser.ParseErr
	var limitAbove promql.ErrLimitAboveCeiling
	if errors.As(err, &parseErrs) || errors.As(err, &parseErr) || errors.As(err, &limitAbove) {
		return newError(ErrBadData, "invalid query expression")
	}

	return newError(ErrExecution, "query execution failed")
}

// outcomeForError maps an error to the low-cardinality selfobs outcome label:
// {"ok", "bad_data", "limit", "timeout", "canceled", "error"}.
func outcomeForError(err error) string {
	if err == nil {
		return "ok"
	}
	switch {
	case errors.Is(err, ErrBadData):
		return "bad_data"
	case errors.Is(err, ErrLimitExceeded), errors.Is(err, ErrTooManyConcurrent):
		return "limit"
	case errors.Is(err, ErrTimeout):
		return "timeout"
	case errors.Is(err, ErrCanceled):
		return "canceled" //nolint:misspell // Prometheus/selfobs low-cardinality outcome contract
	default:
		return "error"
	}
}
