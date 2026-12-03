// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"
)

func TestRunVersionFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), []string{"-version"}, &stdout, &stderr); err != nil {
		t.Fatalf("run(-version) error = %v", err)
	}
	if strings.TrimSpace(stdout.String()) == "" {
		t.Error("expected version output on stdout")
	}
}

func TestRunGracefulShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	var stdout, stderr bytes.Buffer
	if err := run(ctx, []string{"-listen", "127.0.0.1:0"}, &stdout, &stderr); err != nil {
		t.Fatalf("run(-listen 127.0.0.1:0) error = %v", err)
	}
	if !strings.Contains(stderr.String(), "cardiscope listening") {
		t.Errorf("expected startup log on stderr, got %q", stderr.String())
	}
}
