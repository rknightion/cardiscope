// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/config"
)

type recordingObserver struct {
	mu         sync.Mutex
	diskErrors map[string]int
}

func newRecordingObserver() *recordingObserver {
	return &recordingObserver{diskErrors: make(map[string]int)}
}

func (r *recordingObserver) ObserveSegmentSealed(string)          {}
func (r *recordingObserver) ObserveEviction(string, uint64)       {}
func (r *recordingObserver) ObserveSamplesDropped(string, uint64) {}

func (r *recordingObserver) ObserveDiskError(op string) {
	r.mu.Lock()
	r.diskErrors[op]++
	r.mu.Unlock()
}

func (r *recordingObserver) diskErrorCount(op string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.diskErrors[op]
}

func enabledConfig(dataDir string) config.Config {
	cfg := config.Defaults()
	cfg.HistoryRetention = time.Hour
	cfg.DataDir = dataDir
	return cfg
}

func setFakeStatFS(t *testing.T, fn func(string) (fsStats, error)) {
	t.Helper()
	prev := statFSFn
	statFSFn = fn
	t.Cleanup(func() {
		statFSFn = prev
	})
}

func setFakeLockFile(t *testing.T, fn func(*os.File) error) {
	t.Helper()
	prev := lockFileExclusiveNBFn
	lockFileExclusiveNBFn = fn
	t.Cleanup(func() {
		lockFileExclusiveNBFn = prev
	})
}

func setFakeWriteSentinelTmp(t *testing.T, fn func(*os.Root, []byte) error) {
	t.Helper()
	prev := writeSentinelTmpFn
	writeSentinelTmpFn = fn
	t.Cleanup(func() {
		writeSentinelTmpFn = prev
	})
}

func isolateDefaultTempEnv(t *testing.T) string {
	t.Helper()
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	t.Setenv("LOCALAPPDATA", tmp)
	t.Setenv("XDG_CACHE_HOME", tmp)
	return tmp
}

func TestNewManagerRetentionZeroCreatesNothing(t *testing.T) {
	tmp := isolateDefaultTempEnv(t)

	cfg := config.Defaults()
	cfg.HistoryRetention = 0
	cfg.DataDir = ""

	m, err := NewManager(ManagerOptions{Config: cfg})
	if err != nil {
		t.Fatalf("NewManager(retention=0s, default dir) unexpected error: %v", err)
	}
	if m.Enabled() {
		t.Fatalf("expected Enabled()=false when retention=0s")
	}
	if m.DegradedError() != "" {
		t.Fatalf("expected empty DegradedError(), got %q", m.DegradedError())
	}
	if got := m.Stats(); got != (ManagerStats{}) {
		t.Fatalf("expected zero ManagerStats, got %+v", got)
	}
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", tmp, err)
	}
	if len(entries) != 0 {
		t.Fatalf("expected zero files/dirs created in TMPDIR, found %d", len(entries))
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close(): %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("second Close(): %v", err)
	}

	// Explicit DataDir with retention=0s must also create nothing.
	explicitMissing := filepath.Join(tmp, "should-not-exist")
	cfg.DataDir = explicitMissing
	m2, err := NewManager(ManagerOptions{Config: cfg})
	if err != nil {
		t.Fatalf("NewManager(retention=0s, explicit dir) unexpected error: %v", err)
	}
	if m2.Enabled() {
		t.Fatalf("expected Enabled()=false for explicit dir with retention=0s")
	}
	if _, statErr := os.Lstat(explicitMissing); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected explicit dir not to be created when retention=0s, statErr=%v", statErr)
	}
}

func TestExplicitDataDirForeignFilesFailClosedUntouched(t *testing.T) {
	t.Run("foreign files without sentinel", func(t *testing.T) {
		dir := t.TempDir()
		precious := filepath.Join(dir, "precious.txt")
		keepDir := filepath.Join(dir, "keep")
		keepFile := filepath.Join(keepDir, "a.txt")
		if err := os.WriteFile(precious, []byte("do not delete"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(keepDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(keepFile, []byte("keep me"), 0o600); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected NewManager to fail closed on foreign non-empty -data-dir")
		}
		if !errors.Is(err, errUnsafeScratchDir) {
			t.Fatalf("expected errUnsafeScratchDir, got: %v", err)
		}

		gotPrecious, err := os.ReadFile(precious)
		if err != nil || string(gotPrecious) != "do not delete" {
			t.Fatalf("precious.txt altered or missing: err=%v content=%q", err, gotPrecious)
		}
		gotKeep, err := os.ReadFile(keepFile)
		if err != nil || string(gotKeep) != "keep me" {
			t.Fatalf("keep/a.txt altered or missing: err=%v content=%q", err, gotKeep)
		}
		if _, err := os.Lstat(filepath.Join(dir, lockFilename)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stray %s left behind after fail-closed abort: err=%v", lockFilename, err)
		}
	})

	t.Run("invalid sentinel magic fails closed", func(t *testing.T) {
		dir := t.TempDir()
		precious := filepath.Join(dir, "precious.txt")
		if err := os.WriteFile(precious, []byte("untouched"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, sentinelFilename), []byte(`{"magic":"wrong-v0","pid":1}`), 0o600); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed on invalid sentinel magic")
		}
		got, err := os.ReadFile(precious)
		if err != nil || string(got) != "untouched" {
			t.Fatalf("precious.txt altered: err=%v content=%q", err, got)
		}
		if _, err := os.Lstat(filepath.Join(dir, lockFilename)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stray %s left behind after invalid sentinel abort: err=%v", lockFilename, err)
		}
	})

	t.Run("non-empty sessions without sentinel fails closed", func(t *testing.T) {
		dir := t.TempDir()
		sessDir := filepath.Join(dir, sessionsDirname)
		foreign := filepath.Join(sessDir, "user-file.txt")
		if err := os.Mkdir(sessDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(foreign, []byte("foreign session data"), 0o600); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed when non-empty sessions/ exists without valid sentinel")
		}
		got, err := os.ReadFile(foreign)
		if err != nil || string(got) != "foreign session data" {
			t.Fatalf("foreign sessions/ file altered: err=%v content=%q", err, got)
		}
	})

	t.Run("foreign dir with pre-existing lockfile preserves lockfile on abort", func(t *testing.T) {
		dir := t.TempDir()
		precious := filepath.Join(dir, "precious.txt")
		preLock := filepath.Join(dir, lockFilename)
		if err := os.WriteFile(precious, []byte("keep"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(preLock, []byte("existing-lock"), 0o600); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed on foreign dir with pre-existing lockfile")
		}
		gotLock, err := os.ReadFile(preLock)
		if err != nil || string(gotLock) != "existing-lock" {
			t.Fatalf("pre-existing lockfile was deleted or modified: err=%v content=%q", err, gotLock)
		}
	})
}

func TestExplicitDataDirSymlinkFailsClosedUntouched(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "real-target")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatal(err)
	}
	decoy := filepath.Join(target, "decoy.txt")
	if err := os.WriteFile(decoy, []byte("precious target"), 0o600); err != nil {
		t.Fatal(err)
	}

	link := filepath.Join(base, "symlink-data-dir")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	for _, candidate := range []string{link, link + string(os.PathSeparator)} {
		m, err := NewManager(ManagerOptions{Config: enabledConfig(candidate)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected NewManager(%q) to reject symlink -data-dir", candidate)
		}
		if !errors.Is(err, errUnsafeScratchDir) {
			t.Fatalf("expected errUnsafeScratchDir for %q, got: %v", candidate, err)
		}
	}

	got, err := os.ReadFile(decoy)
	if err != nil || string(got) != "precious target" {
		t.Fatalf("symlink target was touched: err=%v content=%q", err, got)
	}
}

func TestExplicitDataDirValidSentinelWipesSessionsWithoutFollowingSymlinks(t *testing.T) {
	outside := t.TempDir()
	externalFile := filepath.Join(outside, "external.txt")
	if err := os.WriteFile(externalFile, []byte("must survive"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("symlink inside sessions", func(t *testing.T) {
		dataDir := t.TempDir()
		sentinelBytes, err := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 99999})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dataDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		sessDir := filepath.Join(dataDir, sessionsDirname)
		if err := os.Mkdir(sessDir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(sessDir, "stale.csg"), []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(sessDir, "escape")); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err != nil {
			t.Fatalf("NewManager(explicit valid sentinel): %v", err)
		}
		if !m.Enabled() {
			t.Fatalf("expected Enabled()=true")
		}

		entries, err := os.ReadDir(sessDir)
		if err != nil {
			t.Fatalf("ReadDir(sessions): %v", err)
		}
		if len(entries) != 0 {
			t.Fatalf("expected sessions/ to be wiped clean, found %d entries", len(entries))
		}

		// External target behind symlink must survive untouched.
		got, err := os.ReadFile(externalFile)
		if err != nil || string(got) != "must survive" {
			t.Fatalf("external symlink target was harmed: err=%v content=%q", err, got)
		}

		// Write a live file into sessions/, then verify Close() wipes sessions/
		// while leaving dataDir itself intact and reusable.
		if err := os.WriteFile(filepath.Join(sessDir, "live.csg"), []byte("live"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close(): %v", err)
		}
		if err := m.Close(); err != nil {
			t.Fatalf("second Close(): %v", err)
		}

		if _, err := os.Lstat(sessDir); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected sessions/ wiped on Close, err=%v", err)
		}
		if fi, err := os.Lstat(dataDir); err != nil || !fi.IsDir() {
			t.Fatalf("expected explicit dataDir intact after Close, err=%v", err)
		}

		// Restarting on the same explicit dataDir must succeed cleanly.
		m2, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err != nil {
			t.Fatalf("reopening explicit dataDir after clean Close: %v", err)
		}
		if err := m2.Close(); err != nil {
			t.Fatalf("m2.Close(): %v", err)
		}
	})

	t.Run("sessions dir itself is a symlink", func(t *testing.T) {
		dataDir := t.TempDir()
		sentinelBytes, _ := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 99999})
		if err := os.WriteFile(filepath.Join(dataDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, filepath.Join(dataDir, sessionsDirname)); err != nil {
			t.Fatal(err)
		}

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err != nil {
			t.Fatalf("NewManager when sessions is symlink: %v", err)
		}
		defer func() { _ = m.Close() }()

		fi, err := os.Lstat(filepath.Join(dataDir, sessionsDirname))
		if err != nil {
			t.Fatalf("Lstat(sessions): %v", err)
		}
		if fi.Mode()&os.ModeSymlink != 0 || !fi.IsDir() {
			t.Fatalf("expected real sessions/ dir after wipe, mode=%v", fi.Mode())
		}
		got, err := os.ReadFile(externalFile)
		if err != nil || string(got) != "must survive" {
			t.Fatalf("external target harmed when sessions itself was symlink: err=%v content=%q", err, got)
		}
	})
}

func TestExplicitDataDirLockContentionFailsFast(t *testing.T) {
	dir := t.TempDir()

	m1, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
	if err != nil {
		t.Fatalf("m1 NewManager: %v", err)
	}
	lockPath := filepath.Join(dir, lockFilename)
	lockInfoBefore, err := os.Lstat(lockPath)
	if err != nil {
		t.Fatalf("Lstat(%s): %v", lockPath, err)
	}
	marker := filepath.Join(dir, sessionsDirname, "active.marker")
	if err := os.WriteFile(marker, []byte("m1-alive"), 0o600); err != nil {
		t.Fatal(err)
	}

	m2, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
	if err == nil {
		_ = m2.Close()
		t.Fatalf("expected second Manager on locked -data-dir to fail fast")
	}
	if !errors.Is(err, errLockContended) {
		t.Fatalf("expected errLockContended, got: %v", err)
	}

	// Lockfile must remain on disk with the exact same inode.
	lockInfoAfter, err := os.Lstat(lockPath)
	if err != nil {
		t.Fatalf("lockfile missing after contended startup: %v", err)
	}
	if !os.SameFile(lockInfoBefore, lockInfoAfter) {
		t.Fatalf("lockfile inode changed after contended startup")
	}

	// m1's sessions/ must remain completely intact.
	got, err := os.ReadFile(marker)
	if err != nil || string(got) != "m1-alive" {
		t.Fatalf("m1 marker disturbed by contended startup: err=%v content=%q", err, got)
	}

	if err := m1.Close(); err != nil {
		t.Fatalf("m1.Close(): %v", err)
	}

	m3, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
	if err != nil {
		t.Fatalf("m3 NewManager after m1 close: %v", err)
	}
	if err := m3.Close(); err != nil {
		t.Fatalf("m3.Close(): %v", err)
	}
}

// Regression test for Finding 1: if process A creates .cardiscope.lock with
// O_CREATE|O_EXCL (createdLock == true) and process B locks that inode before
// process A calls lockFileExclusiveNB, process A must NEVER unlink .cardiscope.lock.
func TestExplicitDataDirLockRaceNeverUnlinksLiveLockInode(t *testing.T) {
	dir := t.TempDir()
	lockPath := filepath.Join(dir, lockFilename)

	var peerLock *os.File
	var peerLockInfo os.FileInfo
	t.Cleanup(func() {
		if peerLock != nil {
			_ = unlockFile(peerLock)
			_ = peerLock.Close()
		}
	})

	setFakeLockFile(t, func(f *os.File) error {
		// Simulate process B opening and acquiring the exclusive lock on the
		// newly created .cardiscope.lock right before process A locks it.
		var err error
		peerLock, err = os.OpenFile(lockPath, os.O_RDWR, 0o600)
		if err != nil {
			t.Fatalf("peer open lockfile: %v", err)
		}
		if err := lockFileExclusiveNB(peerLock); err != nil {
			t.Fatalf("peer lockFileExclusiveNB: %v", err)
		}
		peerLockInfo, err = os.Lstat(lockPath)
		if err != nil {
			t.Fatalf("peer Lstat lockfile: %v", err)
		}
		return lockFileExclusiveNB(f)
	})

	m, err := NewManager(ManagerOptions{Config: enabledConfig(dir)})
	if err == nil {
		_ = m.Close()
		t.Fatalf("expected NewManager to fail with errLockContended")
	}
	if !errors.Is(err, errLockContended) {
		t.Fatalf("expected errLockContended, got: %v", err)
	}

	afterInfo, err := os.Lstat(lockPath)
	if err != nil {
		t.Fatalf("live peer lockfile was unlinked on contention failure: %v", err)
	}
	if !os.SameFile(peerLockInfo, afterInfo) {
		t.Fatalf("lockfile inode changed after contention failure")
	}
}

// Regression test for Finding 2: sweepOneSibling must pre-check sentinel
// presence before opening or locking .cardiscope.lock so a starting or closing
// sibling without a sentinel never experiences lock contention.
func TestSweepOneSiblingSkipsNoSentinelWithoutContendingOnLock(t *testing.T) {
	isolateDefaultTempEnv(t)
	parentDir, err := defaultScratchParentDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := ensureDefaultScratchParent(parentDir); err != nil {
		t.Fatal(err)
	}

	noSentinelDir := filepath.Join(parentDir, "run-starting-no-sentinel")
	if err := os.Mkdir(noSentinelDir, 0o700); err != nil {
		t.Fatal(err)
	}
	noSentinelLock := filepath.Join(noSentinelDir, lockFilename)
	if err := os.WriteFile(noSentinelLock, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	var lockCalls atomic.Int32
	setFakeLockFile(t, func(f *os.File) error {
		lockCalls.Add(1)
		return lockFileExclusiveNB(f)
	})

	sweepDeadSiblings(parentDir, "run-self", nil)

	if got := lockCalls.Load(); got != 0 {
		t.Fatalf("sweepDeadSiblings attempted %d lock(s) on sentinel-less sibling, want 0", got)
	}
	if _, err := os.Lstat(noSentinelLock); err != nil {
		t.Fatalf("sentinel-less sibling lockfile was disturbed: %v", err)
	}

	// Verify a dead sibling WITH a valid sentinel is still locked and swept.
	deadDir := filepath.Join(parentDir, "run-dead-with-sentinel")
	if err := os.Mkdir(deadDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(deadDir, lockFilename), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	sentinelBytes, _ := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 99999})
	if err := os.WriteFile(filepath.Join(deadDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	sweepDeadSiblings(parentDir, "run-self", nil)

	if got := lockCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 lock attempt for dead sibling with sentinel, got %d", got)
	}
	if _, err := os.Lstat(deadDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dead sibling with sentinel to be removed, err=%v", err)
	}
	if _, err := os.Lstat(noSentinelLock); err != nil {
		t.Fatalf("sentinel-less sibling lockfile disturbed during second sweep: %v", err)
	}
}

func TestConcurrentDefaultManagersInSameProcess(t *testing.T) {
	isolateDefaultTempEnv(t)

	uuidRe := regexp.MustCompile(`^run-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

	m1, err := NewManager(ManagerOptions{Config: enabledConfig("")})
	if err != nil {
		t.Fatalf("m1 NewManager: %v", err)
	}
	if !uuidRe.MatchString(m1.runDirName) {
		t.Fatalf("runDirName %q does not match RFC 9562 UUIDv4 format", m1.runDirName)
	}
	m1Marker := filepath.Join(m1.rootDir, sessionsDirname, "m1.dat")
	if err := os.WriteFile(m1Marker, []byte("m1"), 0o600); err != nil {
		t.Fatal(err)
	}

	m2, err := NewManager(ManagerOptions{Config: enabledConfig("")})
	if err != nil {
		_ = m1.Close()
		t.Fatalf("m2 NewManager: %v", err)
	}
	if m1.runDirName == m2.runDirName {
		t.Fatalf("concurrent managers collided on runDirName %q", m1.runDirName)
	}
	m2Marker := filepath.Join(m2.rootDir, sessionsDirname, "m2.dat")
	if err := os.WriteFile(m2Marker, []byte("m2"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Starting m2 must not have touched m1.
	if got, err := os.ReadFile(m1Marker); err != nil || string(got) != "m1" {
		t.Fatalf("m1 marker harmed by m2 startup: err=%v content=%q", err, got)
	}

	// Closing m1 must remove m1's run dir without touching m2.
	if err := m1.Close(); err != nil {
		t.Fatalf("m1.Close(): %v", err)
	}
	if _, err := os.Lstat(m1.rootDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected m1 runDir removed after Close, err=%v", err)
	}
	if got, err := os.ReadFile(m2Marker); err != nil || string(got) != "m2" {
		t.Fatalf("m2 marker harmed by m1 Close: err=%v content=%q", err, got)
	}

	// Closing m2 must leave zero entries in parent dir.
	parentDir := m2.parentDir
	if err := m2.Close(); err != nil {
		t.Fatalf("m2.Close(): %v", err)
	}
	if _, err := os.Lstat(m2.rootDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected m2 runDir removed after Close, err=%v", err)
	}
	remaining, err := os.ReadDir(parentDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", parentDir, err)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected zero leftover entries in %s, found %d", parentDir, len(remaining))
	}
}

func TestHelperLiveManagerProcess(t *testing.T) {
	if os.Getenv("CARDISCOPE_TEST_LIVE_MANAGER") != "1" {
		return
	}
	m, err := NewManager(ManagerOptions{Config: enabledConfig("")})
	if err != nil {
		t.Fatalf("child NewManager: %v", err)
	}
	marker := filepath.Join(m.rootDir, sessionsDirname, "alive.marker")
	if err := os.WriteFile(marker, []byte("child-alive"), 0o600); err != nil {
		_ = m.Close()
		t.Fatalf("child write marker: %v", err)
	}

	// Announce run directory name to parent process.
	_, _ = os.Stdout.WriteString("READY:" + m.runDirName + "\n")

	// Wait for parent to close stdin before shutting down cleanly.
	_, _ = io.ReadAll(os.Stdin)
	if err := m.Close(); err != nil {
		t.Fatalf("child Close: %v", err)
	}
}

func TestTwoProcessLiveManagerAndDeadSiblingSweep(t *testing.T) {
	sharedTmp := isolateDefaultTempEnv(t)

	outside := t.TempDir()
	externalFile := filepath.Join(outside, "external.txt")
	if err := os.WriteFile(externalFile, []byte("external-safe"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Spawn OS process A holding a live Manager in sharedTmp.
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperLiveManagerProcess$")
	cmd.Env = append(os.Environ(),
		"CARDISCOPE_TEST_LIVE_MANAGER=1",
		"TMPDIR="+sharedTmp,
		"LOCALAPPDATA="+sharedTmp,
		"XDG_CACHE_HOME="+sharedTmp,
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		t.Fatalf("start child process: %v", err)
	}
	childDone := false
	t.Cleanup(func() {
		if !childDone {
			_ = stdinPipe.Close()
			_ = cmd.Wait()
		}
	})

	scanner := bufio.NewScanner(stdoutPipe)
	var childRunName string
	for scanner.Scan() {
		line := scanner.Text()
		if rest, ok := strings.CutPrefix(line, "READY:"); ok {
			childRunName = strings.TrimSpace(rest)
			break
		}
	}
	if childRunName == "" {
		_ = stdinPipe.Close()
		_ = cmd.Wait()
		childDone = true
		t.Fatalf("child process did not emit READY line; stderr=%s", stderrBuf.String())
	}

	parentDir, err := defaultScratchParentDir()
	if err != nil {
		t.Fatal(err)
	}

	// 1. Simulated crashed dead sibling: unlocked .cardiscope.lock + valid sentinel + sessions/seg.csg + escape symlink.
	deadRunName := "run-dead0000-0000-4000-8000-000000000001"
	deadRunDir := filepath.Join(parentDir, deadRunName)
	if err := os.MkdirAll(filepath.Join(deadRunDir, sessionsDirname), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(deadRunDir, lockFilename), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	sentinelBytes, _ := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 123456})
	if err := os.WriteFile(filepath.Join(deadRunDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(deadRunDir, sessionsDirname, "seg.csg"), []byte("dead-segment"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(deadRunDir, sessionsDirname, "escape")); err != nil {
		t.Fatal(err)
	}

	// 2. Foreign directory without run- prefix.
	foreignDir := filepath.Join(parentDir, "other-dir")
	if err := os.Mkdir(foreignDir, 0o700); err != nil {
		t.Fatal(err)
	}
	foreignFile := filepath.Join(foreignDir, "keep.txt")
	if err := os.WriteFile(foreignFile, []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 3. Unlocked run-no-sentinel directory (has lockfile, NO sentinel).
	noSentinelDir := filepath.Join(parentDir, "run-no-sentinel")
	if err := os.Mkdir(noSentinelDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(noSentinelDir, lockFilename), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	noSentinelFile := filepath.Join(noSentinelDir, "keep.txt")
	if err := os.WriteFile(noSentinelFile, []byte("no-sentinel"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 4. Unlocked run-no-lock directory (has valid sentinel, NO lockfile).
	noLockDir := filepath.Join(parentDir, "run-no-lock")
	if err := os.Mkdir(noLockDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(noLockDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	noLockFile := filepath.Join(noLockDir, "keep.txt")
	if err := os.WriteFile(noLockFile, []byte("no-lock"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Start process B's Manager in the same sharedTmp: must sweep dead sibling
	// while leaving live process A, foreign dir, no-sentinel, and no-lock untouched.
	mB, err := NewManager(ManagerOptions{Config: enabledConfig("")})
	if err != nil {
		t.Fatalf("process B NewManager: %v", err)
	}
	defer func() { _ = mB.Close() }()

	if _, err := os.Lstat(deadRunDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected dead sibling %s to be swept, err=%v", deadRunDir, err)
	}
	if got, err := os.ReadFile(externalFile); err != nil || string(got) != "external-safe" {
		t.Fatalf("dead sibling sweep followed symlink outside root: err=%v content=%q", err, got)
	}

	childMarker := filepath.Join(parentDir, childRunName, sessionsDirname, "alive.marker")
	if got, err := os.ReadFile(childMarker); err != nil || string(got) != "child-alive" {
		t.Fatalf("live process A directory was harmed: err=%v content=%q", err, got)
	}
	if got, err := os.ReadFile(foreignFile); err != nil || string(got) != "foreign" {
		t.Fatalf("foreign other-dir was harmed: err=%v content=%q", err, got)
	}
	if got, err := os.ReadFile(noSentinelFile); err != nil || string(got) != "no-sentinel" {
		t.Fatalf("run-no-sentinel was harmed: err=%v content=%q", err, got)
	}
	if got, err := os.ReadFile(noLockFile); err != nil || string(got) != "no-lock" {
		t.Fatalf("run-no-lock was harmed: err=%v content=%q", err, got)
	}

	// Signal process A to shut down cleanly and verify it removes its run-<uuid>.
	if err := stdinPipe.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		childDone = true
		t.Fatalf("child process exited with error: %v; stderr=%s", err, stderrBuf.String())
	}
	childDone = true

	if _, err := os.Lstat(filepath.Join(parentDir, childRunName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected child process A to remove its run dir on clean shutdown, err=%v", err)
	}
}

func TestFreeSpaceAndTmpfsClamping(t *testing.T) {
	const (
		mib = 1 << 20
		gib = 1 << 30
	)

	t.Run("unset cap on tmpfs clamps to 64 MiB when half free exceeds 64 MiB", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 200 * mib, isTmpfs: true}, nil
		})
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		cfg := enabledConfig(t.TempDir())
		cfg.HistoryMaxDiskSet = false

		m, err := NewManager(ManagerOptions{Config: cfg, Logger: logger})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		if got := m.Stats().DiskCapBytes; got != config.HistoryTmpfsDefaultCapBytes {
			t.Fatalf("DiskCapBytes = %d, want %d", got, config.HistoryTmpfsDefaultCapBytes)
		}
		if !strings.Contains(logBuf.String(), "tmpfs") {
			t.Fatalf("expected tmpfs warning log, got: %s", logBuf.String())
		}
	})

	t.Run("unset cap on smaller tmpfs clamps to 50% of free space", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 100 * mib, isTmpfs: true}, nil
		})
		cfg := enabledConfig(t.TempDir())
		cfg.HistoryMaxDiskSet = false

		m, err := NewManager(ManagerOptions{Config: cfg})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		if got := m.Stats().DiskCapBytes; got != 50*mib {
			t.Fatalf("DiskCapBytes = %d, want %d", got, 50*mib)
		}
	})

	t.Run("unset cap on tiny tmpfs with default dir degrades to dir_unwritable", func(t *testing.T) {
		isolateDefaultTempEnv(t)
		setFakeStatFS(t, func(string) (fsStats, error) {
			// 20 MiB free -> 50% is 10 MiB < 16 MiB minimum for default dir.
			return fsStats{freeBytes: 20 * mib, isTmpfs: true}, nil
		})
		obs := newRecordingObserver()
		cfg := enabledConfig("")
		cfg.HistoryMaxDiskSet = false

		m, err := NewManager(ManagerOptions{Config: cfg, Observer: obs})
		if err != nil {
			t.Fatalf("expected graceful degradation, got error: %v", err)
		}
		if m.Enabled() {
			t.Fatalf("expected Enabled()=false")
		}
		if m.DegradedError() != degradedReasonDirUnwritable {
			t.Fatalf("DegradedError() = %q, want %q", m.DegradedError(), degradedReasonDirUnwritable)
		}
		if obs.diskErrorCount("init") != 1 {
			t.Fatalf("expected ObserveDiskError(init) once, got %d", obs.diskErrorCount("init"))
		}
	})

	t.Run("explicit cap on tmpfs uses 80% free clamp instead of 64 MiB tmpfs cap", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 200 * mib, isTmpfs: true}, nil
		})
		cfg := enabledConfig(t.TempDir())
		cfg.HistoryMaxDiskBytes = 1 * gib
		cfg.HistoryMaxDiskSet = true

		m, err := NewManager(ManagerOptions{Config: cfg})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		want := int64(160 * mib) // 80% of 200 MiB
		if got := m.Stats().DiskCapBytes; got != want {
			t.Fatalf("DiskCapBytes = %d, want %d", got, want)
		}
	})

	t.Run("non-tmpfs clamps 10 GiB default down to 80% of free space", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 1 * gib, isTmpfs: false}, nil
		})
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, nil))
		cfg := enabledConfig(t.TempDir())

		m, err := NewManager(ManagerOptions{Config: cfg, Logger: logger})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		want := int64((uint64(1*gib)/5)*4 + ((uint64(1*gib)%5)*4)/5)
		if got := m.Stats().DiskCapBytes; got != want {
			t.Fatalf("DiskCapBytes = %d, want %d", got, want)
		}
		if !strings.Contains(logBuf.String(), "80%") {
			t.Fatalf("expected 80%% clamp warning log, got: %s", logBuf.String())
		}
	})

	t.Run("non-tmpfs keeps full 10 GiB when 80% free exceeds configured cap", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 50 * gib, isTmpfs: false}, nil
		})
		cfg := enabledConfig(t.TempDir())

		m, err := NewManager(ManagerOptions{Config: cfg})
		if err != nil {
			t.Fatalf("NewManager: %v", err)
		}
		defer func() { _ = m.Close() }()

		if got := m.Stats().DiskCapBytes; got != config.DefaultHistoryMaxDiskBytes {
			t.Fatalf("DiskCapBytes = %d, want %d", got, config.DefaultHistoryMaxDiskBytes)
		}
	})

	t.Run("explicit data-dir with less than 64 MiB free fails closed", func(t *testing.T) {
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 63 * mib, isTmpfs: false}, nil
		})
		m, err := NewManager(ManagerOptions{Config: enabledConfig(t.TempDir())})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected fail closed for explicit -data-dir with < 64 MiB free")
		}
		if !strings.Contains(err.Error(), "64 MiB") || !strings.Contains(err.Error(), "-history-retention=0s") {
			t.Fatalf("unexpected error message: %v", err)
		}
	})

	t.Run("default temp dir with less than 16 MiB free degrades gracefully", func(t *testing.T) {
		isolateDefaultTempEnv(t)
		setFakeStatFS(t, func(string) (fsStats, error) {
			return fsStats{freeBytes: 15 * mib, isTmpfs: false}, nil
		})
		obs := newRecordingObserver()
		m, err := NewManager(ManagerOptions{Config: enabledConfig(""), Observer: obs})
		if err != nil {
			t.Fatalf("expected graceful degradation, got error: %v", err)
		}
		if m.Enabled() || m.DegradedError() != degradedReasonDirUnwritable {
			t.Fatalf("expected disabled/dir_unwritable, got enabled=%v degraded=%q", m.Enabled(), m.DegradedError())
		}
		if obs.diskErrorCount("init") != 1 {
			t.Fatalf("expected ObserveDiskError(init) once, got %d", obs.diskErrorCount("init"))
		}
	})
}

// Regression test for Codex P2 Finding 1: dead runs (default mode) and prior
// crashed sessions/ (explicit mode) must be reclaimed BEFORE statFS makes the
// low-space degrade/fail-closed decision.
func TestDeadRunsReclaimedBeforeFreeSpaceDecision(t *testing.T) {
	const (
		mib = 1 << 20
		gib = 1 << 30
	)

	t.Run("default mode sweeps dead sibling before statFS", func(t *testing.T) {
		isolateDefaultTempEnv(t)
		parentDir, err := defaultScratchParentDir()
		if err != nil {
			t.Fatal(err)
		}
		if err := ensureDefaultScratchParent(parentDir); err != nil {
			t.Fatal(err)
		}

		deadDir := filepath.Join(parentDir, "run-dead-filled-disk")
		if err := os.MkdirAll(filepath.Join(deadDir, sessionsDirname), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(deadDir, lockFilename), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		sentinelBytes, _ := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 88888})
		if err := os.WriteFile(filepath.Join(deadDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(deadDir, sessionsDirname, "huge.csg"), []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}

		setFakeStatFS(t, func(string) (fsStats, error) {
			// Simulate < 16 MiB free while dead sibling still exists, and 2 GiB
			// free once dead sibling has been swept.
			if _, statErr := os.Lstat(deadDir); statErr == nil {
				return fsStats{freeBytes: 4 * mib, isTmpfs: false}, nil
			}
			return fsStats{freeBytes: 2 * gib, isTmpfs: false}, nil
		})

		m, err := NewManager(ManagerOptions{Config: enabledConfig("")})
		if err != nil {
			t.Fatalf("NewManager failed: %v", err)
		}
		defer func() { _ = m.Close() }()

		if !m.Enabled() || m.DegradedError() != "" {
			t.Fatalf("expected enabled manager after pre-statfs dead-sibling sweep, got enabled=%v degraded=%q",
				m.Enabled(), m.DegradedError())
		}
		if _, statErr := os.Lstat(deadDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected dead sibling swept, statErr=%v", statErr)
		}
		if m.Stats().DiskCapBytes <= 0 {
			t.Fatalf("expected positive DiskCapBytes, got %d", m.Stats().DiskCapBytes)
		}
	})

	t.Run("explicit data-dir wipes prior sessions before statFS", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dataDir, lockFilename), nil, 0o600); err != nil {
			t.Fatal(err)
		}
		sentinelBytes, _ := json.Marshal(scratchSentinel{Magic: sentinelMagic, PID: 77777})
		if err := os.WriteFile(filepath.Join(dataDir, sentinelFilename), sentinelBytes, 0o600); err != nil {
			t.Fatal(err)
		}
		staleSeg := filepath.Join(dataDir, sessionsDirname, "huge.csg")
		if err := os.MkdirAll(filepath.Dir(staleSeg), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(staleSeg, []byte("stale"), 0o600); err != nil {
			t.Fatal(err)
		}

		setFakeStatFS(t, func(string) (fsStats, error) {
			// Simulate < 64 MiB free while stale sessions/ file still exists,
			// and 2 GiB free once sessions/ is wiped.
			if _, statErr := os.Lstat(staleSeg); statErr == nil {
				return fsStats{freeBytes: 10 * mib, isTmpfs: false}, nil
			}
			return fsStats{freeBytes: 2 * gib, isTmpfs: false}, nil
		})

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err != nil {
			t.Fatalf("expected explicit data-dir to recover after wiping sessions/, got error: %v", err)
		}
		defer func() { _ = m.Close() }()

		if !m.Enabled() {
			t.Fatalf("expected Enabled()=true")
		}
		if _, statErr := os.Lstat(staleSeg); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected stale segment wiped, statErr=%v", statErr)
		}
	})
}

// Regression test for Codex P2 Finding 2: writeSentinel must atomically
// replace .cardiscope-scratch via a temp file + Rename so a write failure
// never truncates an existing valid sentinel and leaves zero .tmp leftovers.
func TestWriteSentinelAtomicNoTruncation(t *testing.T) {
	dataDir := t.TempDir()
	origSentinel := `{"magic":"cardiscope-scratch-v1","pid":424242}`
	sentinelPath := filepath.Join(dataDir, sentinelFilename)
	tmpPath := filepath.Join(dataDir, sentinelTmpFilename)
	if err := os.WriteFile(sentinelPath, []byte(origSentinel), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("simulated temp write failure preserves existing valid sentinel", func(t *testing.T) {
		setFakeWriteSentinelTmp(t, func(root *os.Root, _ []byte) error {
			// Write partial junk to temp file, then fail (simulating ENOSPC).
			_ = root.WriteFile(sentinelTmpFilename, []byte(`{"magic":`), 0o600)
			return errors.New("simulated sentinel tmp write failure")
		})

		m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err == nil {
			_ = m.Close()
			t.Fatalf("expected NewManager to fail on simulated sentinel write failure")
		}

		// Original valid sentinel must remain completely intact and un-truncated.
		got, readErr := os.ReadFile(sentinelPath)
		if readErr != nil || string(got) != origSentinel {
			t.Fatalf("existing valid sentinel corrupted/truncated: err=%v content=%q, want %q", readErr, got, origSentinel)
		}
		if _, statErr := os.Lstat(tmpPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("leftover %s not cleaned up after failure: err=%v", sentinelTmpFilename, statErr)
		}
	})

	t.Run("normal refresh atomically updates sentinel with no tmp leftover", func(t *testing.T) {
		m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
		if err != nil {
			t.Fatalf("NewManager after recovery: %v", err)
		}
		defer func() { _ = m.Close() }()

		got, err := os.ReadFile(sentinelPath)
		if err != nil {
			t.Fatalf("ReadFile(sentinel): %v", err)
		}
		var s scratchSentinel
		if err := json.Unmarshal(got, &s); err != nil {
			t.Fatalf("Unmarshal sentinel %q: %v", got, err)
		}
		if s.Magic != sentinelMagic || s.PID != os.Getpid() {
			t.Fatalf("refreshed sentinel = %+v, want magic=%q pid=%d", s, sentinelMagic, os.Getpid())
		}
		if _, statErr := os.Lstat(tmpPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("leftover %s after atomic rename: err=%v", sentinelTmpFilename, statErr)
		}
	})
}

func TestFileRefLifecycleAndLiveRefs(t *testing.T) {
	dataDir := t.TempDir()
	m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = m.Close() }()

	relPath := filepath.Join(sessionsDirname, "seg-0001.csg")
	if err := m.root.WriteFile(relPath, []byte("segment-bytes"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}

	var liveRefs atomic.Int64
	var zeroLiveCalls atomic.Int32
	ref := m.newScratchFileRef(relPath, "sess-1", &liveRefs, func() {
		zeroLiveCalls.Add(1)
	})
	if liveRefs.Load() != 1 {
		t.Fatalf("liveRefs = %d, want 1", liveRefs.Load())
	}

	// Reserve rounds up to 4 KiB blocks.
	if got := ref.Reserve(1); got != 4096 {
		t.Fatalf("Reserve(1) = %d, want 4096", got)
	}
	if got := ref.Reserve(4097); got != 8192 {
		t.Fatalf("Reserve(4097) = %d, want 8192", got)
	}
	if got := m.budget.GlobalReserved(); got != 12288 {
		t.Fatalf("GlobalReserved() = %d, want 12288", got)
	}
	if got := m.budget.SessionTotal("sess-1"); got != 12288 {
		t.Fatalf("SessionTotal() = %d, want 12288", got)
	}

	// Reconcile converts reservation into actual on-disk bytes.
	ref.Reconcile(-12288, 3000)
	if m.budget.GlobalReserved() != 0 || m.budget.GlobalUsed() != 3000 {
		t.Fatalf("after Reconcile: reserved=%d used=%d, want 0/3000", m.budget.GlobalReserved(), m.budget.GlobalUsed())
	}
	if m.Stats().DiskUsedBytes != 3000 {
		t.Fatalf("Stats().DiskUsedBytes = %d, want 3000", m.Stats().DiskUsedBytes)
	}

	// Acquire reader ref, then MarkDeleted: file must NOT unlink while refs > 0.
	if !ref.Acquire() {
		t.Fatalf("Acquire() returned false on live fileRef")
	}
	if err := ref.MarkDeleted(); err != nil {
		t.Fatalf("MarkDeleted(): %v", err)
	}
	if ref.Acquire() {
		t.Fatalf("Acquire() must return false after MarkDeleted()")
	}
	if _, err := m.root.Stat(relPath); err != nil {
		t.Fatalf("file unlinked prematurely while refs=2: %v", err)
	}
	if m.budget.GlobalUsed() != 3000 {
		t.Fatalf("budget deducted prematurely while refs=2: used=%d", m.budget.GlobalUsed())
	}

	// First Release drops refs to 1: still alive on disk.
	if err := ref.Release(); err != nil {
		t.Fatalf("first Release(): %v", err)
	}
	if _, err := m.root.Stat(relPath); err != nil {
		t.Fatalf("file unlinked prematurely while refs=1: %v", err)
	}
	if zeroLiveCalls.Load() != 0 {
		t.Fatalf("onZeroLive called prematurely")
	}

	// Final Release drops refs to 0: unlinks file, deducts budget, triggers onZeroLive.
	if err := ref.Release(); err != nil {
		t.Fatalf("final Release(): %v", err)
	}
	if _, err := m.root.Stat(relPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected file unlinked after final Release, err=%v", err)
	}
	if m.budget.GlobalUsed() != 0 || m.budget.GlobalTotal() != 0 || m.Stats().DiskUsedBytes != 0 {
		t.Fatalf("expected 0 disk usage after unlink, got used=%d total=%d stats=%+v",
			m.budget.GlobalUsed(), m.budget.GlobalTotal(), m.Stats())
	}
	if liveRefs.Load() != 0 || zeroLiveCalls.Load() != 1 {
		t.Fatalf("expected liveRefs=0 and zeroLiveCalls=1, got %d / %d", liveRefs.Load(), zeroLiveCalls.Load())
	}

	// Extra Release is a safe no-op.
	if err := ref.Release(); err != nil {
		t.Fatalf("redundant Release(): %v", err)
	}
	if zeroLiveCalls.Load() != 1 {
		t.Fatalf("onZeroLive invoked more than once: %d", zeroLiveCalls.Load())
	}
}

// Regression test for Finding 3: over-decrementing reserved or used bytes on
// one fileRef must clamp to that fileRef's own balance and never steal another
// fileRef's bytes from the shared session or global diskBudget.
func TestFileRefOverDecrementDoesNotStealSiblingBudget(t *testing.T) {
	dataDir := t.TempDir()
	m, err := NewManager(ManagerOptions{Config: enabledConfig(dataDir)})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = m.Close() }()

	relA := filepath.Join(sessionsDirname, "file-a.csg")
	relB := filepath.Join(sessionsDirname, "file-b.csg")
	if err := m.root.WriteFile(relA, []byte("aaaa"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.root.WriteFile(relB, []byte("bbbb"), 0o600); err != nil {
		t.Fatal(err)
	}

	const sid = "sess-shared"
	fileA := m.newScratchFileRef(relA, sid, nil, nil)
	fileB := m.newScratchFileRef(relB, sid, nil, nil)

	if got := fileA.Reserve(4096); got != 4096 {
		t.Fatalf("fileA.Reserve(4096) = %d, want 4096", got)
	}
	if got := fileB.Reserve(4096); got != 4096 {
		t.Fatalf("fileB.Reserve(4096) = %d, want 4096", got)
	}
	fileA.Reconcile(0, 1000)
	fileB.Reconcile(0, 2000)

	if m.budget.GlobalReserved() != 8192 || m.budget.GlobalUsed() != 3000 {
		t.Fatalf("initial totals = reserved:%d used:%d, want 8192/3000",
			m.budget.GlobalReserved(), m.budget.GlobalUsed())
	}

	// Over-decrement both reserved (-8192 when fileA only owns 4096) and used
	// (-5000 when fileA only owns 1000). fileB's 4096 reserved and 2000 used
	// must remain completely intact.
	fileA.Reconcile(-8192, -5000)

	if m.budget.GlobalReserved() != 4096 {
		t.Fatalf("GlobalReserved() after over-decrement = %d, want 4096 (fileB stolen!)", m.budget.GlobalReserved())
	}
	if m.budget.GlobalUsed() != 2000 {
		t.Fatalf("GlobalUsed() after over-decrement = %d, want 2000 (fileB stolen!)", m.budget.GlobalUsed())
	}
	if m.budget.SessionUsed(sid) != 2000 || m.budget.SessionTotal(sid) != 6096 {
		t.Fatalf("session totals after over-decrement = used:%d total:%d, want 2000/6096",
			m.budget.SessionUsed(sid), m.budget.SessionTotal(sid))
	}

	// Cleanly mark and release both files; final balance must be exact 0.
	if err := fileA.MarkDeleted(); err != nil {
		t.Fatal(err)
	}
	if err := fileA.Release(); err != nil {
		t.Fatal(err)
	}
	if m.budget.GlobalReserved() != 4096 || m.budget.GlobalUsed() != 2000 {
		t.Fatalf("after releasing fileA: reserved=%d used=%d, want 4096/2000",
			m.budget.GlobalReserved(), m.budget.GlobalUsed())
	}
	if err := fileB.MarkDeleted(); err != nil {
		t.Fatal(err)
	}
	if err := fileB.Release(); err != nil {
		t.Fatal(err)
	}
	if m.budget.GlobalReserved() != 0 || m.budget.GlobalUsed() != 0 || m.budget.GlobalTotal() != 0 {
		t.Fatalf("after releasing fileB: reserved=%d used=%d total=%d, want 0/0/0",
			m.budget.GlobalReserved(), m.budget.GlobalUsed(), m.budget.GlobalTotal())
	}
}

func TestDiskBudgetConcurrentAccountingRace(t *testing.T) {
	b := newDiskBudget(100_000)

	// Boundary checks for align4K, NearCap (90%), OverCap (>100%), and clamp-at-zero.
	if align4K(-10) != 0 || align4K(0) != 0 || align4K(1) != 4096 || align4K(4096) != 4096 || align4K(4097) != 8192 {
		t.Fatalf("unexpected align4K results")
	}
	b.Reconcile("edge", 0, 89_999)
	if b.NearCap() || b.OverCap() {
		t.Fatalf("expected 89_999/100_000 not NearCap and not OverCap")
	}
	b.Reconcile("edge", 0, 1) // 90_000 == 90%
	if !b.NearCap() || b.OverCap() {
		t.Fatalf("expected 90_000/100_000 NearCap=true OverCap=false")
	}
	b.Reconcile("edge", 0, 10_000) // 100_000 == 100%
	if !b.NearCap() || b.OverCap() {
		t.Fatalf("expected 100_000/100_000 OverCap=false")
	}
	b.Reconcile("edge", 0, 1) // 100_001 > 100%
	if !b.OverCap() {
		t.Fatalf("expected 100_001/100_000 OverCap=true")
	}
	// Over-releasing clamps safely at 0.
	b.ReleaseUsed("edge", 500_000)
	if b.GlobalUsed() != 0 || b.SessionUsed("edge") != 0 {
		t.Fatalf("expected clamp at zero, got global=%d session=%d", b.GlobalUsed(), b.SessionUsed("edge"))
	}

	// Concurrent stress test across 16 goroutines and 4 sessions under -race.
	sessions := []string{"sess-a", "sess-b", "sess-c", "sess-d"}
	const workers = 16
	const iters = 500

	var wg sync.WaitGroup
	wg.Add(workers)
	for w := range workers {
		sid := sessions[w%len(sessions)]
		go func(sessionID string, id int) {
			defer wg.Done()
			for i := range iters {
				req := int64((i%7)+1) * 1000
				res := b.Reserve(sessionID, req)
				if i%3 == 0 {
					// Simulate discarded temp allocation.
					b.ReleaseReserved(sessionID, res)
				} else {
					actual := int64((i%5)+1) * 777
					b.Reconcile(sessionID, -res, actual)
					_ = b.GlobalUsed()
					_ = b.GlobalReserved()
					_ = b.GlobalTotal()
					_ = b.SessionUsed(sessionID)
					_ = b.SessionTotal(sessionID)
					_ = b.NearCap()
					_ = b.OverCap()
					b.ReleaseUsed(sessionID, actual)
				}
			}
			_ = id
		}(sid, w)
	}
	wg.Wait()

	if b.GlobalUsed() != 0 || b.GlobalReserved() != 0 || b.GlobalTotal() != 0 {
		t.Fatalf("expected exact 0 final global balance, got used=%d reserved=%d total=%d",
			b.GlobalUsed(), b.GlobalReserved(), b.GlobalTotal())
	}
	for _, sid := range sessions {
		if b.SessionUsed(sid) != 0 || b.SessionTotal(sid) != 0 {
			t.Fatalf("expected exact 0 final balance for %s, got used=%d total=%d",
				sid, b.SessionUsed(sid), b.SessionTotal(sid))
		}
	}
}
