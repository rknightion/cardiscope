// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package history

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestUnwritableDirsAndParentPermissionsUnix(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-bit unwritable tests require non-root euid")
	}

	t.Run("unwritable explicit data-dir fails closed", func(t *testing.T) {
		roDir := t.TempDir()
		if err := os.Chmod(roDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roDir, 0o700) })

		m, err := NewManager(ManagerOptions{Config: enabledConfig(roDir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed on unwritable explicit -data-dir")
		}
		if !strings.Contains(err.Error(), "unwritable") || !strings.Contains(err.Error(), "-history-retention=0s") {
			t.Fatalf("unexpected error message: %v", err)
		}

		// Also test missing child inside an unwritable parent.
		missingChild := filepath.Join(roDir, "child")
		m2, err := NewManager(ManagerOptions{Config: enabledConfig(missingChild)})
		if err == nil {
			_ = m2.Close()
			t.Fatalf("expected fail closed on missing explicit -data-dir inside unwritable parent")
		}
		if !strings.Contains(err.Error(), "unwritable") {
			t.Fatalf("unexpected error message: %v", err)
		}
	})

	t.Run("unwritable default temp dir degrades gracefully to disabled", func(t *testing.T) {
		roTmp := t.TempDir()
		if err := os.Chmod(roTmp, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(roTmp, 0o700) })
		t.Setenv("TMPDIR", roTmp)

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		obs := newRecordingObserver()

		m, err := NewManager(ManagerOptions{
			Config:   enabledConfig(""),
			Observer: obs,
			Logger:   logger,
		})
		if err != nil {
			t.Fatalf("expected graceful degradation on unwritable default TMPDIR, got error: %v", err)
		}
		if m.Enabled() {
			t.Fatalf("expected Enabled()=false")
		}
		if m.DegradedError() != degradedReasonDirUnwritable {
			t.Fatalf("DegradedError() = %q, want %q", m.DegradedError(), degradedReasonDirUnwritable)
		}
		if m.Stats() != (ManagerStats{}) {
			t.Fatalf("expected zero Stats() in degraded mode, got %+v", m.Stats())
		}
		if obs.diskErrorCount("init") != 1 {
			t.Fatalf("expected ObserveDiskError(init) count=1, got %d", obs.diskErrorCount("init"))
		}
		logText := logBuf.String()
		if !strings.Contains(logText, "-data-dir") || !strings.Contains(logText, "-history-retention=0s") {
			t.Fatalf("expected content-free warning naming -data-dir and -history-retention=0s, got: %s", logText)
		}
		if strings.Contains(logText, roTmp) {
			t.Fatalf("warning log leaked raw filesystem path: %s", logText)
		}
	})

	t.Run("wrong-permission 0777 parent fails closed", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)
		parentDir := filepath.Join(tmp, fmt.Sprintf("cardiscope-uid-%d", os.Geteuid()))
		if err := os.Mkdir(parentDir, 0o700); err != nil {
			t.Fatal(err)
		}
		// Explicitly Chmod after Mkdir to override umask.
		if err := os.Chmod(parentDir, 0o777); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(parentDir, 0o700) })

		m, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed on 0777 scratch parent directory")
		}
		if !errors.Is(err, errUnsafeScratchDir) {
			t.Fatalf("expected errUnsafeScratchDir, got: %v", err)
		}
	})

	t.Run("symlink parent cardiscope-uid-<euid> fails closed", func(t *testing.T) {
		tmp := t.TempDir()
		target := t.TempDir()
		decoy := filepath.Join(target, "keep.txt")
		if err := os.WriteFile(decoy, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("TMPDIR", tmp)
		parentLink := filepath.Join(tmp, fmt.Sprintf("cardiscope-uid-%d", os.Geteuid()))
		if err := os.Symlink(target, parentLink); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed when scratch parent is a symlink")
		}
		if !errors.Is(err, errUnsafeScratchDir) {
			t.Fatalf("expected errUnsafeScratchDir, got: %v", err)
		}
		if got, err := os.ReadFile(decoy); err != nil || string(got) != "untouched" {
			t.Fatalf("symlink parent target altered: err=%v content=%q", err, got)
		}
	})

	t.Run("explicit 0755 mountpoint allowed with 0700 sessions and 0600 metadata", func(t *testing.T) {
		mountDir := t.TempDir()
		if err := os.Chmod(mountDir, 0o755); err != nil {
			t.Fatal(err)
		}
		m, err := NewManager(ManagerOptions{Config: enabledConfig(mountDir)})
		if err != nil {
			t.Fatalf("NewManager on 0755 mountpoint failed: %v", err)
		}
		defer func() { _ = m.Close() }()

		if fi, err := os.Lstat(filepath.Join(mountDir, workspaceDirname)); err != nil || fi.Mode().Perm() != 0o700 {
			t.Fatalf("sessions/ mode = %v (err=%v), want 0700", fi.Mode().Perm(), err)
		}
		if fi, err := os.Lstat(filepath.Join(mountDir, lockFilename)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("lockfile mode = %v (err=%v), want 0600", fi.Mode().Perm(), err)
		}
		if fi, err := os.Lstat(filepath.Join(mountDir, sentinelFilename)); err != nil || fi.Mode().Perm() != 0o600 {
			t.Fatalf("sentinel mode = %v (err=%v), want 0600", fi.Mode().Perm(), err)
		}
	})

	t.Run("read-only 0500 existing default parent degrades gracefully", func(t *testing.T) {
		tmp := t.TempDir()
		t.Setenv("TMPDIR", tmp)
		parentDir := filepath.Join(tmp, fmt.Sprintf("cardiscope-uid-%d", os.Geteuid()))
		if err := os.Mkdir(parentDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(parentDir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(parentDir, 0o700) })

		obs := newRecordingObserver()
		m, err := NewManager(ManagerOptions{Config: enabledConfig(""), Observer: obs})
		if err != nil {
			t.Fatalf("expected graceful degradation on 0500 parent dir, got error: %v", err)
		}
		if m.Enabled() || m.DegradedError() != degradedReasonDirUnwritable {
			t.Fatalf("expected disabled/dir_unwritable, got enabled=%v degraded=%q", m.Enabled(), m.DegradedError())
		}
		if obs.diskErrorCount("init") != 1 {
			t.Fatalf("expected ObserveDiskError(init) once, got %d", obs.diskErrorCount("init"))
		}
	})
}

func TestClassifyDiskErrorUnix(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{name: "ENOSPC", err: unix.ENOSPC, want: degradedReasonDiskFull},
		{name: "wrapped ENOSPC", err: fmt.Errorf("write spool: %w", unix.ENOSPC), want: degradedReasonDiskFull},
		{name: "EDQUOT", err: unix.EDQUOT, want: degradedReasonDiskFull},
		{name: "EIO", err: unix.EIO, want: degradedReasonIOError},
		{name: "wrapped EIO", err: fmt.Errorf("read segment: %w", unix.EIO), want: degradedReasonIOError},
		{name: "other", err: errors.New("other error"), want: ""},
	}
	for _, tc := range cases {
		if got := classifyDiskError(tc.err); got != tc.want {
			t.Errorf("%s: classifyDiskError(%v) = %q, want %q", tc.name, tc.err, got, tc.want)
		}
	}
}

// Regression test for Codex P2 Finding 3: if removing a dead sibling's
// sessions/ fails mid-sweep (or during Manager.Close()), BOTH .cardiscope-scratch
// and .cardiscope.lock must stay intact so a later startup sweep retries and
// finishes removing the directory once permissions/disk recover.
func TestDeadSiblingPreservesMarkersOnIncompleteCleanupUnix(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission-bit unremovable-subdir tests require non-root euid")
	}

	t.Run("sweep preserves markers on failed sessions removal then succeeds on retry", func(t *testing.T) {
		isolateDefaultTempEnv(t)
		parentDir, err := defaultScratchParentDir()
		if err != nil {
			t.Fatal(err)
		}
		if err := ensureDefaultScratchParent(parentDir); err != nil {
			t.Fatal(err)
		}

		deadDir := filepath.Join(parentDir, "run-dead-stuck")
		lockedSubdir := filepath.Join(deadDir, workspaceDirname, "locked")
		if err := os.MkdirAll(lockedSubdir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(lockedSubdir, "seg.csg"), []byte("stuck"), 0o600); err != nil {
			t.Fatal(err)
		}
		lockPath := filepath.Join(deadDir, lockFilename)
		if err := os.WriteFile(lockPath, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		sentinelPath := filepath.Join(deadDir, sentinelFilename)
		sentinelBytes := []byte(`{"magic":"cardiscope-scratch-v1","pid":654321}`)
		if err := os.WriteFile(sentinelPath, sentinelBytes, 0o600); err != nil {
			t.Fatal(err)
		}

		// Make lockedSubdir read-only so unlinking seg.csg fails with EACCES.
		if err := os.Chmod(lockedSubdir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(lockedSubdir, 0o700) })

		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))

		m1, err := NewManager(ManagerOptions{Config: enabledConfig(""), Logger: logger})
		if err != nil {
			t.Fatalf("m1 NewManager: %v", err)
		}

		// Both recovery markers must still be intact because sessions/ removal failed.
		if got, err := os.ReadFile(sentinelPath); err != nil || string(got) != string(sentinelBytes) {
			_ = m1.Close()
			t.Fatalf("sentinel was deleted despite incomplete sweep: err=%v content=%q", err, got)
		}
		if _, err := os.Lstat(lockPath); err != nil {
			_ = m1.Close()
			t.Fatalf("lockfile was deleted despite incomplete sweep: err=%v", err)
		}
		if strings.Contains(logBuf.String(), deadDir) {
			_ = m1.Close()
			t.Fatalf("warning log leaked raw sibling path: %s", logBuf.String())
		}
		if err := m1.Close(); err != nil {
			t.Fatalf("m1.Close(): %v", err)
		}

		// Restore permissions: next Manager startup must now retry and completely sweep deadDir.
		if err := os.Chmod(lockedSubdir, 0o700); err != nil {
			t.Fatal(err)
		}
		m2, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err != nil {
			t.Fatalf("m2 NewManager: %v", err)
		}
		defer func() { _ = m2.Close() }()

		if _, err := os.Lstat(deadDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected deadDir completely swept on retry, err=%v", err)
		}
	})

	t.Run("Close preserves markers on failed sessions removal so next startup sweeps it", func(t *testing.T) {
		isolateDefaultTempEnv(t)
		m1, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err != nil {
			t.Fatalf("m1 NewManager: %v", err)
		}
		runDir := m1.rootDir
		lockedSubdir := filepath.Join(runDir, workspaceDirname, "locked")
		if err := os.MkdirAll(lockedSubdir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(lockedSubdir, "seg.csg"), []byte("stuck"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(lockedSubdir, 0o500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(lockedSubdir, 0o700) })

		if err := m1.Close(); err == nil {
			t.Fatalf("expected m1.Close() to report sessions/ removal error")
		}
		// Both markers must remain intact so next startup can reclaim runDir.
		if _, err := os.Lstat(filepath.Join(runDir, sentinelFilename)); err != nil {
			t.Fatalf("Close() deleted sentinel despite sessions/ removal failure: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(runDir, lockFilename)); err != nil {
			t.Fatalf("Close() deleted lockfile despite sessions/ removal failure: %v", err)
		}

		if err := os.Chmod(lockedSubdir, 0o700); err != nil {
			t.Fatal(err)
		}
		m2, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err != nil {
			t.Fatalf("m2 NewManager: %v", err)
		}
		defer func() { _ = m2.Close() }()

		if _, err := os.Lstat(runDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected failed-Close runDir to be swept by next Manager startup, err=%v", err)
		}
	})
}
