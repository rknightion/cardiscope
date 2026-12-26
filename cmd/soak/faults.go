// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptrace"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rknightion/cardiscope/internal/prw2"
)

// faultMaxSeries sizes each fault run's workspace for its 512 MiB container
// (GOMEMLIMIT=400MiB), as the README guidance does, so the 1M default's
// GOMEMLIMIT startup warning does not appear in fault runs.
const faultMaxSeries = "250000"

// hasTmpfsWarn reports whether one structured log line is a WARN about tmpfs.
func hasTmpfsWarn(stderr string) bool {
	for line := range strings.Lines(stderr) {
		if strings.Contains(line, `"level":"WARN"`) && strings.Contains(strings.ToLower(line), "tmpfs") {
			return true
		}
	}
	return false
}

// runFaultReadOnly executes Fault-Injection #1 from Testing Strategy #7:
// --read-only rootfs with no scratch mount (-data-dir unset): verifies startup
// succeeds in storage_mode: "disabled", /readyz returns 200,
// degraded_disk_error: "dir_unwritable", and POST /api/v1/write returns 204.
func runFaultReadOnly(ctx context.Context, image string) error {
	if err := ensureDockerImage(ctx, image); err != nil {
		return err
	}
	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}
	cname := fmt.Sprintf("cardiscope-fault-ro-%d", time.Now().UnixNano())
	rc, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		ReadOnly:   true,
		Env: []string{
			"GOMEMLIMIT=400MiB",
			"CARDISCOPE_AUTH_TOKEN=" + authToken,
		},
		Args: []string{"-listen", "0.0.0.0:8080", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, authToken)
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	readyErr := client.waitReady(readyCtx)
	cancel()

	readyStatus, _ := client.readyz(ctx)
	var sum summaryResp
	var sumErr error
	var writeStatus int
	var writeErr error
	{
		sum, _, sumErr = client.getSummary(ctx)
		body := prw2.EncodeSnappy([]prw2.Series{{
			Type: prw2.MetricTypeCounter,
			Labels: []prw2.LabelPair{
				{Name: "__name__", Value: "soak_ro_requests_total"},
				{Name: "job", Value: "fault-readonly"},
			},
			Samples: []prw2.FloatSample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
		}})
		writeStatus, writeErr = client.writePRW2(ctx, body)
	}

	checks := []criterionResult{
		{
			Name:   "Startup succeeds and GET /readyz returns 200",
			Passed: readyErr == nil && readyStatus == http.StatusOK,
			Detail: fmt.Sprintf("status=%d err=%v", readyStatus, readyErr),
		},
		{
			Name:   `Summary reports storage_mode == "disabled"`,
			Passed: sumErr == nil && sum.History.StorageMode == "disabled" && !sum.History.Enabled,
			Detail: fmt.Sprintf("storage_mode=%q enabled=%v err=%v", sum.History.StorageMode, sum.History.Enabled, sumErr),
		},
		{
			Name:   `Summary reports degraded_disk_error == "dir_unwritable"`,
			Passed: sumErr == nil && sum.History.DegradedDiskError == "dir_unwritable",
			Detail: fmt.Sprintf("degraded_disk_error=%q", sum.History.DegradedDiskError),
		},
		{
			Name:   "POST /api/v1/write returns 204",
			Passed: writeErr == nil && writeStatus == http.StatusNoContent,
			Detail: fmt.Sprintf("status=%d err=%v", writeStatus, writeErr),
		},
	}
	return finishFault("Fault #1: Read-Only Rootfs", checks)
}

// runFaultTmpfs executes Fault-Injection #2 from Testing Strategy #7:
// Linux tmpfs-backed /tmp with unset -history-max-disk-bytes: verifies startup
// WARN and automatic min(64 MiB, 50% free) cap clamping (zero cgroup OOMKill).
func runFaultTmpfs(ctx context.Context, image string) error {
	if err := ensureDockerImage(ctx, image); err != nil {
		return err
	}
	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}
	const tmpfsSizeBytes int64 = 100 * mib // 100 MiB -> 50% free (~50 MiB) < 64 MiB
	cname := fmt.Sprintf("cardiscope-fault-tmpfs-%d", time.Now().UnixNano())
	rc, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env: []string{
			"GOMEMLIMIT=400MiB",
			"CARDISCOPE_AUTH_TOKEN=" + authToken,
		},
		Tmpfs: []string{
			"/tmp:rw,noexec,nosuid,size=100m,uid=65532,gid=65532,mode=1777",
		},
		Args: []string{"-listen", "0.0.0.0:8080", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, authToken)
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	readyErr := client.waitReady(readyCtx)
	cancel()
	if readyErr != nil {
		_, stderr, _ := rc.logs(context.Background())
		return fmt.Errorf("%w\nstderr:\n%s", readyErr, stderr)
	}

	// Ingest a few thousand samples so history writes actively exercise the tmpfs cap.
	tsMs := time.Now().UnixMilli()
	batch := make([]prw2.Series, 1000)
	for i := range batch {
		batch[i] = prw2.Series{
			Type: prw2.MetricTypeCounter,
			Labels: []prw2.LabelPair{
				{Name: "__name__", Value: "soak_tmpfs_metric_total"},
				{Name: "job", Value: "fault-tmpfs"},
				{Name: "pod", Value: fmt.Sprintf("tmpfs-pod-%04d", i)},
			},
			Samples: []prw2.FloatSample{{Value: float64(i + 1), TimestampMs: tsMs}},
		}
	}
	status, writeErr := client.writePRW2(ctx, prw2.EncodeSnappy(batch))

	sum, _, sumErr := client.getSummary(ctx)
	snap, metricsErr := client.scrapeMetrics(ctx)
	_, stderr, _ := rc.logs(ctx)
	st, inspectErr := rc.inspect(ctx)

	hasWarn := hasTmpfsWarn(stderr)
	maxExpectedCap := min(int64(64*mib), tmpfsSizeBytes/2)
	capClamped := sumErr == nil && sum.History.DiskCapBytes > 0 && sum.History.DiskCapBytes <= maxExpectedCap
	metricsMatch := metricsErr == nil && snap.HistoryDiskCapBytes == sum.History.DiskCapBytes

	checks := []criterionResult{
		{
			Name:   "Startup emitted tmpfs WARN log",
			Passed: hasWarn,
			Detail: fmt.Sprintf("found_warn=%v", hasWarn),
		},
		{
			Name:   "Effective disk cap clamped to <= min(64 MiB, 50% free)",
			Passed: capClamped && metricsMatch,
			Detail: fmt.Sprintf("disk_cap_bytes=%d (%.2f MiB, limit=%.2f MiB) metrics_match=%v",
				sum.History.DiskCapBytes, float64(sum.History.DiskCapBytes)/mib, float64(maxExpectedCap)/mib, metricsMatch),
		},
		{
			Name:   "POST /api/v1/write succeeds (204) with zero OOMKill",
			Passed: writeErr == nil && status == http.StatusNoContent && inspectErr == nil && !st.OOMKilled && st.Running,
			Detail: fmt.Sprintf("write_status=%d oom=%v running=%v", status, st.OOMKilled, st.Running),
		},
	}
	return finishFault("Fault #2: Linux tmpfs Auto-Clamp", checks)
}

// runFaultENOSPC executes Fault-Injection #3 from Testing Strategy #7:
// Tight loopback ext4 filesystem (128 MiB image, ~110 MiB free for nonroot so
// startup's >= 64 MiB guard passes with -history-max-disk-bytes=67108864), then
// write an external filler file after startup so seals hit genuine ENOSPC,
// verifying emergency eviction, degraded_disk_error == "disk_full", zero OOM or
// write failures, and recovery after removing the filler + POST /api/v1/workspace/reset.
func runFaultENOSPC(ctx context.Context, image string) error {
	if err := ensureDockerImage(ctx, image); err != nil {
		return err
	}

	scratchDir, err := os.MkdirTemp("", "cardiscope-fault-enospc-*")
	if err != nil {
		return err
	}
	defer removeScratch(scratchDir)

	imgPath := filepath.Join(scratchDir, "loop.ext4")
	mntDir := filepath.Join(scratchDir, "mnt")
	if err := os.MkdirAll(mntDir, 0o750); err != nil {
		return err
	}

	// Create 128 MiB image and format ext4 with 0% reserved blocks so nonroot gets ~115+ MiB free.
	if err := os.WriteFile(imgPath, nil, 0o600); err != nil {
		return err
	}
	if err := os.Truncate(imgPath, 128*mib); err != nil {
		return err
	}
	// #nosec G204 -- controlled mkfs.ext4 on temp file
	if out, err := exec.CommandContext(ctx, "mkfs.ext4", "-F", "-m", "0", "-q", imgPath).CombinedOutput(); err != nil {
		return fmt.Errorf("mkfs.ext4 failed: %w: %s", err, strings.TrimSpace(string(out)))
	}
	// #nosec G204 -- controlled loopback mount in temp workspace
	if out, err := exec.CommandContext(ctx, "sudo", "-n", "mount", "-o", "loop", imgPath, mntDir).CombinedOutput(); err != nil {
		return fmt.Errorf("mount loopback ext4 failed (requires passwordless sudo mount): %w: %s", err, strings.TrimSpace(string(out)))
	}
	defer func() {
		// Unmount cleanly even on failure.
		// #nosec G204 -- controlled umount of temp mountpoint
		_ = exec.Command("sudo", "-n", "umount", "-l", mntDir).Run()
	}()

	dataDir := filepath.Join(mntDir, "data")
	// #nosec G204 -- controlled mkdir/chown inside mounted loopback ext4
	if out, err := exec.CommandContext(ctx, "sudo", "-n", "mkdir", "-m", "0700", "-p", dataDir).CombinedOutput(); err != nil {
		return fmt.Errorf("mkdir %s: %w: %s", dataDir, err, strings.TrimSpace(string(out)))
	}
	// #nosec G204 -- controlled chown to distroless nonroot uid/gid 65532
	if out, err := exec.CommandContext(ctx, "sudo", "-n", "chown", "65532:65532", dataDir).CombinedOutput(); err != nil {
		return fmt.Errorf("chown %s: %w: %s", dataDir, err, strings.TrimSpace(string(out)))
	}

	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	cname := fmt.Sprintf("cardiscope-fault-enospc-%d", time.Now().UnixNano())
	rc, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env: []string{
			"GOMEMLIMIT=400MiB",
			"CARDISCOPE_AUTH_TOKEN=" + authToken,
		},
		Volumes: []string{dataDir + ":/var/lib/cardiscope"},
		Args: []string{
			"-listen", "0.0.0.0:8080",
			"-data-dir", "/var/lib/cardiscope",
			"-history-retention", "24h",
			"-history-max-disk-bytes", "67108864", // 64 MiB
			"-max-series", faultMaxSeries,
		},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, authToken)
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	readyErr := client.waitReady(readyCtx)
	cancel()
	if readyErr != nil {
		_, stderr, _ := rc.logs(context.Background())
		return fmt.Errorf("%w\nstderr:\n%s", readyErr, stderr)
	}

	// Build a 60k-series template (~1.1 KiB labels/series) so a single round
	// writes > 64 MiB uncompressed into ActiveSpool, forcing immediate spool_size
	// rotation and sealing on the 64 MiB disk budget (effSpoolMax = 16 MiB for one workspace).
	pad := strings.Repeat("x", 512)
	templates := make([]prw2.Series, 60_000)
	for i := range templates {
		templates[i] = prw2.Series{
			Type: prw2.MetricTypeGauge,
			Labels: []prw2.LabelPair{
				{Name: "__name__", Value: "soak_enospc_series_value"},
				{Name: "job", Value: "fault-enospc"},
				{Name: "service", Value: fmt.Sprintf("enospc-svc-%02d", i%32)},
				{Name: "instance", Value: fmt.Sprintf("198.51.100.%d:8080", (i%250)+1)},
				{Name: "pod", Value: fmt.Sprintf("enospc-pod-%06d-payload-%08x", i, i*2654435761)},
				{Name: "namespace", Value: fmt.Sprintf("ns-%03d", i%64)},
				{Name: "container", Value: fmt.Sprintf("enospc-container-%04d", i%512)},
				{Name: "image", Value: "registry.example.com/platform/enospc-workload:v1.0.0-soak-" + pad},
				{Name: "soak_pad", Value: "shared-spool-padding-" + pad},
			},
		}
	}

	var write5xx, writeNon204 atomic.Uint64
	pushRound := func(round int) {
		tsMs := time.Now().UnixMilli()
		for start := 0; start < len(templates); start += 2000 {
			end := min(len(templates), start+2000)
			batch := make([]prw2.Series, end-start)
			for j := start; j < end; j++ {
				s := templates[j]
				// High-entropy float values resist XOR compression to exercise disk allocation quickly.
				s.Samples = []prw2.FloatSample{{
					Value:       float64((j*1103515245+round*12345)&0x7fffffff) / 1000.0,
					TimestampMs: tsMs,
				}}
				batch[j-start] = s
			}
			status, werr := client.writePRW2(ctx, prw2.EncodeSnappy(batch))
			if werr != nil || status >= 500 {
				write5xx.Add(1)
			} else if status != http.StatusNoContent {
				writeNon204.Add(1)
			}
			// Pace the writes so the 2000-series batches do not queue up.
			time.Sleep(15 * time.Millisecond)
		}
	}

	// Step 1: Ingest rounds until at least 1 segment seals cleanly on the loopback filesystem.
	sealedBefore := 0
	for r := range 10 {
		pushRound(r)
		waitUntil := time.Now().Add(5 * time.Second)
		for time.Now().Before(waitUntil) {
			sum, _, serr := client.getSummary(ctx)
			if serr == nil && sum.History.SegmentCount >= 1 {
				sealedBefore = sum.History.SegmentCount
				break
			}
			time.Sleep(150 * time.Millisecond)
		}
		if sealedBefore >= 1 {
			break
		}
	}

	// Step 2: Write an 80 MiB external filler file (plus consume remaining free space
	// down to < 512 KiB) outside dataDir on the same 128 MiB loopback ext4 volume so
	// subsequent spool/seal writes hit genuine kernel ENOSPC.
	fillerPath := filepath.Join(mntDir, "filler.bin")
	fillerExtraPath := filepath.Join(mntDir, "filler-extra.bin")
	// #nosec G204 -- controlled dd writing 80 MiB filler on temp loopback mount
	if out, err := exec.CommandContext(ctx, "sudo", "-n", "dd", "if=/dev/urandom", "of="+fillerPath, "bs=1M", "count=80", "status=none").CombinedOutput(); err != nil {
		return fmt.Errorf("write 80 MiB filler: %w: %s", err, strings.TrimSpace(string(out)))
	}
	// Top up remaining free blocks on the loopback FS until ENOSPC (ignoring dd's expected ENOSPC exit).
	// #nosec G204 -- controlled dd filling remaining loopback blocks to force genuine ENOSPC
	_ = exec.CommandContext(ctx, "sudo", "-n", "dd", "if=/dev/zero", "of="+fillerExtraPath, "bs=1M", "status=none").Run()

	// Step 3: Continue ingesting until cardiscope transitions to degraded_disk_error == "disk_full".
	sawDiskFull := false
	var degradedSum summaryResp
	for r := 100; r < 140; r++ {
		pushRound(r)
		time.Sleep(250 * time.Millisecond)
		sum, _, serr := client.getSummary(ctx)
		if serr == nil && sum.History.DegradedDiskError == "disk_full" {
			sawDiskFull = true
			degradedSum = sum
			break
		}
	}
	snapDegraded, _ := client.scrapeMetrics(ctx)

	// Step 4: Remove external filler files, call POST /api/v1/workspace/reset, and ingest fresh batches to verify recovery.
	// #nosec G204 -- controlled rm of temp filler files we created
	_ = exec.CommandContext(ctx, "sudo", "-n", "rm", "-f", fillerPath, fillerExtraPath).Run()
	resetErr := client.resetWorkspace(ctx)
	recovered := false
	var recoveredSum summaryResp
	for r := 200; r < 210; r++ {
		pushRound(r)
		time.Sleep(200 * time.Millisecond)
		sum, _, serr := client.getSummary(ctx)
		if serr == nil && sum.History.DegradedDiskError == "" {
			recovered = true
			recoveredSum = sum
			break
		}
	}

	st, inspectErr := rc.inspect(ctx)
	finalSnap, _ := client.scrapeMetrics(ctx)

	checks := []criterionResult{
		{
			Name:   "Startup passed >= 64 MiB guard and sealed initial segment(s)",
			Passed: sealedBefore >= 1,
			Detail: fmt.Sprintf("initial_segments=%d", sealedBefore),
		},
		{
			Name:   `Genuine ENOSPC triggered degraded_disk_error == "disk_full"`,
			Passed: sawDiskFull,
			Detail: fmt.Sprintf("degraded_disk_error=%q disk_errors_seal=%d evictions=%d",
				degradedSum.History.DegradedDiskError, snapDegraded.DiskErrors["seal"], degradedSum.History.DiskCapEvictionsTotal),
		},
		{
			Name:   "Zero OOMKills and zero POST /api/v1/write failures during ENOSPC",
			Passed: inspectErr == nil && !st.OOMKilled && st.Running && write5xx.Load() == 0 && writeNon204.Load() == 0 && finalSnap.Ingest5xxTotal == 0,
			Detail: fmt.Sprintf("oom=%v running=%v client_5xx=%d non204=%d server_5xx=%d",
				st.OOMKilled, st.Running, write5xx.Load(), writeNon204.Load(), finalSnap.Ingest5xxTotal),
		},
		{
			Name:   "Recovered cleanly after filler removal + POST /api/v1/workspace/reset",
			Passed: resetErr == nil && recovered && recoveredSum.History.DegradedDiskError == "",
			Detail: fmt.Sprintf("reset_err=%v recovered=%v final_degraded=%q",
				resetErr, recovered, recoveredSum.History.DegradedDiskError),
		},
	}
	return finishFault("Fault #3: Loopback ext4 ENOSPC Degradation & Recovery", checks)
}

// runFaultCrash executes Fault-Injection #4 from Testing Strategy #7:
// (a) SIGKILL active container, restart against same -data-dir, verify prior workspace/ wiped.
// (b) Default temp dir: SIGKILL active container, start new container, verify dead run-* swept.
// (c) Foreign file in -data-dir without .cardiscope-scratch: fail-closed exit, file intact.
func runFaultCrash(ctx context.Context, image string) error {
	if err := ensureDockerImage(ctx, image); err != nil {
		return err
	}
	scratchDir, err := os.MkdirTemp("", "cardiscope-fault-crash-*")
	if err != nil {
		return err
	}
	defer removeScratch(scratchDir)

	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	// --- Part A: Explicit -data-dir SIGKILL + restart wipe ---
	explicitDir := filepath.Join(scratchDir, "explicit")
	if err := prepareNonRootDir(ctx, explicitDir); err != nil {
		return err
	}
	rcA1, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       fmt.Sprintf("cardiscope-fault-crash-a1-%d", time.Now().UnixNano()),
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken},
		Volumes:    []string{explicitDir + ":/var/lib/cardiscope"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-data-dir", "/var/lib/cardiscope", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rcA1.remove()

	cA1 := newAPIClient(rcA1.baseURL, authToken)
	rCtx, rCancel := context.WithTimeout(ctx, 20*time.Second)
	err = cA1.waitReady(rCtx)
	rCancel()
	if err != nil {
		return err
	}
	_, _ = cA1.writePRW2(ctx, prw2.EncodeSnappy([]prw2.Series{{
		Type:    prw2.MetricTypeCounter,
		Labels:  []prw2.LabelPair{{Name: "__name__", Value: "soak_crash_a_total"}, {Name: "job", Value: "fault-crash"}},
		Samples: []prw2.FloatSample{{Value: 42, TimestampMs: time.Now().UnixMilli()}},
	}}))
	_ = rcA1.kill(ctx, "KILL")
	_, _ = rcA1.waitExit(ctx)
	rcA1.remove()

	entriesBeforeA := countDirEntriesElevated(ctx, filepath.Join(explicitDir, "workspace"))

	rcA2, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       fmt.Sprintf("cardiscope-fault-crash-a2-%d", time.Now().UnixNano()),
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken},
		Volumes:    []string{explicitDir + ":/var/lib/cardiscope"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-data-dir", "/var/lib/cardiscope", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rcA2.remove()
	cA2 := newAPIClient(rcA2.baseURL, authToken)
	rCtx2, rCancel2 := context.WithTimeout(ctx, 20*time.Second)
	errA2 := cA2.waitReady(rCtx2)
	rCancel2()
	entriesAfterA := countDirEntriesElevated(ctx, filepath.Join(explicitDir, "workspace"))
	rcA2.remove()

	// --- Part B: Default temp dir SIGKILL + dead run-* sibling sweep ---
	tmpMount := filepath.Join(scratchDir, "tmp-mount")
	if err := prepareNonRootDir(ctx, tmpMount); err != nil {
		return err
	}
	rcB1, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       fmt.Sprintf("cardiscope-fault-crash-b1-%d", time.Now().UnixNano()),
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken, "TMPDIR=/tmp"},
		Volumes:    []string{tmpMount + ":/tmp"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rcB1.remove()
	cB1 := newAPIClient(rcB1.baseURL, authToken)
	rCtxB1, rCancelB1 := context.WithTimeout(ctx, 20*time.Second)
	err = cB1.waitReady(rCtxB1)
	rCancelB1()
	if err != nil {
		return err
	}
	_ = rcB1.kill(ctx, "KILL")
	_, _ = rcB1.waitExit(ctx)
	rcB1.remove()

	parentUIDDir := filepath.Join(tmpMount, "cardiscope-uid-65532")
	runsBeforeB := listRunDirsElevated(ctx, parentUIDDir)

	rcB2, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       fmt.Sprintf("cardiscope-fault-crash-b2-%d", time.Now().UnixNano()),
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken, "TMPDIR=/tmp"},
		Volumes:    []string{tmpMount + ":/tmp"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rcB2.remove()
	cB2 := newAPIClient(rcB2.baseURL, authToken)
	rCtxB2, rCancelB2 := context.WithTimeout(ctx, 20*time.Second)
	errB2 := cB2.waitReady(rCtxB2)
	rCancelB2()
	runsAfterB := listRunDirsElevated(ctx, parentUIDDir)
	rcB2.remove()

	deadSwept := len(runsBeforeB) == 1 && len(runsAfterB) == 1 && runsBeforeB[0] != runsAfterB[0]

	// --- Part C: Foreign file in -data-dir without .cardiscope-scratch ---
	foreignDir := filepath.Join(scratchDir, "foreign")
	if err := os.MkdirAll(foreignDir, 0o700); err != nil {
		return err
	}
	foreignFile := filepath.Join(foreignDir, "keep-me.txt")
	const foreignContent = "do-not-delete-foreign-data\n"
	if err := os.WriteFile(foreignFile, []byte(foreignContent), 0o600); err != nil {
		return err
	}
	if err := prepareNonRootDir(ctx, foreignDir); err != nil {
		return err
	}
	// #nosec G204 -- controlled chown of temp file we created
	_ = exec.CommandContext(ctx, "sudo", "-n", "chown", "65532:65532", foreignFile).Run()

	exitCodeC, _, stderrC, runErrC := runContainerWait(ctx, containerOpts{
		Image:      image,
		Name:       fmt.Sprintf("cardiscope-fault-crash-c-%d", time.Now().UnixNano()),
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken},
		Volumes:    []string{foreignDir + ":/var/lib/cardiscope"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-data-dir", "/var/lib/cardiscope", "-max-series", faultMaxSeries},
	})
	// Read back foreign file to confirm it was untouched.
	// #nosec G204 -- reading temp file we created
	foreignOut, readErrC := exec.CommandContext(ctx, "sudo", "-n", "cat", foreignFile).Output()
	foreignIntact := readErrC == nil && string(foreignOut) == foreignContent

	checks := []criterionResult{
		{
			Name:   "Explicit -data-dir SIGKILL restart wipes prior workspace/ data",
			Passed: errA2 == nil && entriesBeforeA > 0 && entriesAfterA == 0,
			Detail: fmt.Sprintf("before_restart=%d after_restart=%d ready_err=%v", entriesBeforeA, entriesAfterA, errA2),
		},
		{
			Name:   "Default temp dir startup sweeps dead run-* sibling after SIGKILL",
			Passed: errB2 == nil && deadSwept,
			Detail: fmt.Sprintf("before=%v after=%v ready_err=%v", runsBeforeB, runsAfterB, errB2),
		},
		{
			Name:   "Foreign file without .cardiscope-scratch fails closed without deleting file",
			Passed: runErrC == nil && exitCodeC != 0 && foreignIntact,
			Detail: fmt.Sprintf("exit_code=%d file_intact=%v stderr_has_sentinel_msg=%v",
				exitCodeC, foreignIntact, strings.Contains(stderrC, ".cardiscope-scratch")),
		},
	}
	return finishFault("Fault #4: SIGKILL Crash-Restart & Foreign-File Refusal", checks)
}

// runFaultShutdown executes Fault-Injection #5 from Testing Strategy #7:
// Concurrent 15s range queries during POST /api/v1/workspace/reset and graceful SIGTERM:
// verifies queries cancel within the 5s shutdown timeout and
// /var/lib/cardiscope/workspace/ is wiped on exit.
func runFaultShutdown(ctx context.Context, image string) error {
	if err := ensureDockerImage(ctx, image); err != nil {
		return err
	}
	scratchDir, err := os.MkdirTemp("", "cardiscope-fault-shutdown-*")
	if err != nil {
		return err
	}
	defer removeScratch(scratchDir)

	dataDir := filepath.Join(scratchDir, "data")
	if err := prepareNonRootDir(ctx, dataDir); err != nil {
		return err
	}
	authToken, err := randomHexToken(24)
	if err != nil {
		return err
	}

	cname := fmt.Sprintf("cardiscope-fault-shutdown-%d", time.Now().UnixNano())
	rc, err := startContainer(ctx, containerOpts{
		Image:      image,
		Name:       cname,
		Memory:     "512m",
		MemorySwap: "512m",
		CPUs:       "2",
		Env:        []string{"GOMEMLIMIT=400MiB", "CARDISCOPE_AUTH_TOKEN=" + authToken},
		Volumes:    []string{dataDir + ":/var/lib/cardiscope"},
		Args:       []string{"-listen", "0.0.0.0:8080", "-data-dir", "/var/lib/cardiscope", "-max-series", faultMaxSeries},
	})
	if err != nil {
		return err
	}
	defer rc.remove()

	client := newAPIClient(rc.baseURL, authToken)
	readyCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	err = client.waitReady(readyCtx)
	cancel()
	if err != nil {
		return err
	}

	// Populate 30k series across 6 rounds (1m apart inside [now-15m, now]):
	// 2,000 target series in soak_shutdown_requests_total plus 28,000 sibling
	// series in soak_shutdown_noise_total so ActiveSpool scans take ~150-350ms
	// per query (providing observable in-flight work during reset and SIGTERM)
	// while retaining < 1 MiB per query (never tripping 422 QueryMemPool).
	baseTS := time.Now().Add(-15 * time.Minute).UnixMilli()
	const (
		targetSeriesCount = 2_000
		totalSeriesCount  = 30_000
	)
	templates := make([]prw2.Series, totalSeriesCount)
	for i := range templates {
		metricName := "soak_shutdown_noise_total"
		if i < targetSeriesCount {
			metricName = "soak_shutdown_requests_total"
		}
		templates[i] = prw2.Series{
			Type: prw2.MetricTypeCounter,
			Labels: []prw2.LabelPair{
				{Name: "__name__", Value: metricName},
				{Name: "job", Value: "fault-shutdown"},
				{Name: "service", Value: "svc-" + strconv.Itoa(i%10)},
				{Name: "pod", Value: fmt.Sprintf("sd-pod-%05d", i)},
			},
		}
	}
	populate := func() int {
		non2xx := 0
		for round := range 6 {
			tsMs := baseTS + int64(round)*60_000
			for start := 0; start < len(templates); start += 1000 {
				end := min(len(templates), start+1000)
				batch := make([]prw2.Series, end-start)
				for j := start; j < end; j++ {
					s := templates[j]
					s.Samples = []prw2.FloatSample{{Value: float64(round+1) * 10, TimestampMs: tsMs}}
					batch[j-start] = s
				}
				status, werr := client.writePRW2(ctx, prw2.EncodeSnappy(batch))
				if werr != nil || status < 200 || status >= 300 {
					non2xx++
				}
			}
		}
		return non2xx
	}
	popErrs1 := populate()

	// Use a fixed 15m range with 10s step (90 steps <= cardiscope's 120-step cap).
	heavyQuery := `sum by (service) (rate(soak_shutdown_requests_total[5m]))`
	qStart := time.UnixMilli(baseTS)
	qEnd := time.UnixMilli(baseTS + 15*60_000)

	// Baseline: prove the query succeeds with HTTP 200 and non-empty results before testing cancellation.
	baselineRes, baselineErr := client.queryRange(ctx, heavyQuery, qStart, qEnd, "10s", "before", "15s")
	baselineOK := popErrs1 == 0 && baselineErr == nil &&
		baselineRes.StatusCode == http.StatusOK &&
		baselineRes.StatusField == "success" &&
		baselineRes.ResultCount > 0

	// Phase 1: Concurrent 15s range queries genuinely in flight during POST /api/v1/workspace/reset.
	// A query that acquires its snapshot right after reset completes legally sees
	// an empty 200 response (status="success", result=[]), whereas 4xx/500/504 are errors.
	resetBatch := startTrackedQueries(ctx, client, heavyQuery, qStart, qEnd, "10s", 4, true)
	resetInFlight := resetBatch.waitInFlight(2, 2*time.Second)
	resetErr := client.resetWorkspace(ctx)
	resetRes := resetBatch.waitDone(time.Time{})

	// Re-populate data so workspace/ is non-empty and ActiveSpool has real work before graceful SIGTERM.
	popErrs2 := populate()
	entriesBeforeTerm := countDirEntriesElevated(ctx, filepath.Join(dataDir, "workspace"))

	// Phase 2: Launch 4 concurrent 15s range queries, wait until requests are written
	// on the wire and in flight, then send graceful SIGTERM immediately.
	termBatch := startTrackedQueries(ctx, client, heavyQuery, qStart, qEnd, "10s", 4, false)
	termInFlight := termBatch.waitInFlight(2, 2*time.Second)
	termStart := time.Now()
	killErr := rc.kill(ctx, "TERM")
	exitCode, waitErr := rc.waitExit(ctx)
	shutdownDur := time.Since(termStart)
	termRes := termBatch.waitDone(termStart)

	entriesAfterTerm := countDirEntriesElevated(ctx, filepath.Join(dataDir, "workspace"))

	const maxShutdownBudget = 5500 * time.Millisecond // 5s ShutdownTimeout + small docker wait overhead
	checks := []criterionResult{
		{
			Name:   "Baseline PromQL range query returns HTTP 200 with non-empty results",
			Passed: baselineOK,
			Detail: fmt.Sprintf("status=%d field=%q results=%d dur=%v pop_errs=%d err=%v",
				baselineRes.StatusCode, baselineRes.StatusField, baselineRes.ResultCount,
				baselineRes.Duration.Round(time.Millisecond), popErrs1+popErrs2, baselineErr),
		},
		{
			Name:   "Concurrent 15s queries in-flight during POST /api/v1/workspace/reset finish or cancel cleanly",
			Passed: resetErr == nil && resetInFlight > 0 && resetRes.total == 4 && resetRes.unexpected == 0,
			Detail: fmt.Sprintf("reset_err=%v in_flight_at_reset=%d ok200=%d cancelled=%d unexpected=%d statuses=%s",
				resetErr, resetInFlight, resetRes.ok200, resetRes.cancelled, resetRes.unexpected,
				formatStatusCounts(resetRes.statusCounts)),
		},
		{
			Name: "Graceful SIGTERM cancels in-flight queries and exits 0 within 5s timeout",
			Passed: killErr == nil && waitErr == nil && exitCode == 0 &&
				termInFlight > 0 && termRes.total == 4 && termRes.cancelled > 0 && termRes.unexpected == 0 &&
				shutdownDur <= maxShutdownBudget && termRes.maxAfterTrigger <= maxShutdownBudget,
			Detail: fmt.Sprintf("exit=%d in_flight_at_term=%d cancelled=%d ok200=%d unexpected=%d shutdown_dur=%v max_after_term=%v statuses=%s",
				exitCode, termInFlight, termRes.cancelled, termRes.ok200, termRes.unexpected,
				shutdownDur.Round(time.Millisecond), termRes.maxAfterTrigger.Round(time.Millisecond),
				formatStatusCounts(termRes.statusCounts)),
		},
		{
			Name:   "/var/lib/cardiscope/workspace/ wiped empty on clean exit",
			Passed: entriesBeforeTerm > 0 && entriesAfterTerm == 0,
			Detail: fmt.Sprintf("before_sigterm=%d after_sigterm=%d", entriesBeforeTerm, entriesAfterTerm),
		},
	}
	return finishFault("Fault #5: Concurrent Queries During Reset & Graceful SIGTERM", checks)
}

type shutdownQueryOutcome int

const (
	outcomeOK200 shutdownQueryOutcome = iota
	outcomeCancelled
	outcomeUnexpected
)

func classifyShutdownQueryOutcome(res queryRangeResult, err error, allowEmpty200 bool) shutdownQueryOutcome {
	if err != nil {
		// Transport EOF / connection reset when server closes connections during shutdown.
		return outcomeCancelled
	}
	if res.StatusCode == http.StatusOK && res.StatusField == "success" && (res.ResultCount > 0 || allowEmpty200) {
		return outcomeOK200
	}
	if res.StatusCode == http.StatusServiceUnavailable &&
		(res.ErrorType == "canceled" || res.ErrorType == "unavailable") { //nolint:misspell // Prometheus HTTP API v1 wire contract
		return outcomeCancelled
	}
	return outcomeUnexpected
}

type trackedQuerySummary struct {
	total           int
	ok200           int
	cancelled       int
	unexpected      int
	statusCounts    map[int]uint64
	maxAfterTrigger time.Duration
}

type trackedQueryBatch struct {
	wg       sync.WaitGroup
	inFlight atomic.Int32
	wrote    atomic.Int32
	notifyCh chan struct{}

	mu           sync.Mutex
	ok200        int
	cancelled    int
	unexpected   int
	statusCounts map[int]uint64
	doneTimes    []time.Time
}

func startTrackedQueries(
	ctx context.Context,
	client *apiClient,
	promQL string,
	qStart, qEnd time.Time,
	step string,
	workers int,
	allowEmpty200 bool,
) *trackedQueryBatch {
	b := &trackedQueryBatch{
		notifyCh:     make(chan struct{}, workers*2),
		statusCounts: make(map[int]uint64),
	}
	for range workers {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			var wroteOnce sync.Once
			var decremented atomic.Bool
			trace := &httptrace.ClientTrace{
				WroteRequest: func(info httptrace.WroteRequestInfo) {
					if info.Err != nil {
						return
					}
					wroteOnce.Do(func() {
						b.inFlight.Add(1)
						b.wrote.Add(1)
						select {
						case b.notifyCh <- struct{}{}:
						default:
						}
					})
				},
			}
			reqCtx := httptrace.WithClientTrace(ctx, trace)
			res, err := client.queryRange(reqCtx, promQL, qStart, qEnd, step, "before", "15s")
			doneAt := time.Now()
			// Only decrement if WroteRequest ran and incremented inFlight.
			wroteOnce.Do(func() { decremented.Store(true) })
			if !decremented.Load() {
				b.inFlight.Add(-1)
			}
			outcome := classifyShutdownQueryOutcome(res, err, allowEmpty200)
			b.mu.Lock()
			if err == nil {
				b.statusCounts[res.StatusCode]++
			}
			switch outcome {
			case outcomeOK200:
				b.ok200++
			case outcomeCancelled:
				b.cancelled++
			case outcomeUnexpected:
				b.unexpected++
			}
			b.doneTimes = append(b.doneTimes, doneAt)
			b.mu.Unlock()
		}()
	}
	return b
}

// waitInFlight blocks until at least minWrote requests have written their HTTP
// payload onto the wire (or timeout elapses), and returns the live in-flight
// count observed right before the caller triggers reset or SIGTERM.
func (b *trackedQueryBatch) waitInFlight(minWrote int32, timeout time.Duration) int32 {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for b.wrote.Load() < minWrote {
		select {
		case <-b.notifyCh:
		case <-deadline.C:
			return b.inFlight.Load()
		}
	}
	return b.inFlight.Load()
}

func (b *trackedQueryBatch) waitDone(triggerAt time.Time) trackedQuerySummary {
	b.wg.Wait()
	b.mu.Lock()
	defer b.mu.Unlock()
	var maxAfter time.Duration
	if !triggerAt.IsZero() {
		for _, dt := range b.doneTimes {
			if d := dt.Sub(triggerAt); d > maxAfter {
				maxAfter = d
			}
		}
	}
	counts := make(map[int]uint64, len(b.statusCounts))
	for k, v := range b.statusCounts {
		counts[k] = v
	}
	return trackedQuerySummary{
		total:           b.ok200 + b.cancelled + b.unexpected,
		ok200:           b.ok200,
		cancelled:       b.cancelled,
		unexpected:      b.unexpected,
		statusCounts:    counts,
		maxAfterTrigger: maxAfter,
	}
}

func finishFault(title string, checks []criterionResult) error {
	ok := true
	for _, c := range checks {
		if !c.Passed {
			ok = false
		}
	}
	printReport(title, checks, ok)
	if !ok {
		return fmt.Errorf("%s failed", title)
	}
	return nil
}

func countDirEntriesElevated(ctx context.Context, dir string) int {
	if entries, err := os.ReadDir(dir); err == nil {
		return len(entries)
	}
	// #nosec G204 -- controlled directory created inside temp scratchDir
	out, err := exec.CommandContext(ctx, "sudo", "-n", "ls", "-1A", dir).Output()
	if err != nil {
		return 0
	}
	trimmed := strings.TrimSpace(string(out))
	if trimmed == "" {
		return 0
	}
	return len(strings.Split(trimmed, "\n"))
}

func listRunDirsElevated(ctx context.Context, dir string) []string {
	var names []string
	if entries, err := os.ReadDir(dir); err == nil {
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "run-") {
				names = append(names, e.Name())
			}
		}
		return names
	}
	// #nosec G204 -- controlled directory created inside temp scratchDir
	out, err := exec.CommandContext(ctx, "sudo", "-n", "ls", "-1A", dir).Output()
	if err != nil {
		return nil
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if strings.HasPrefix(line, "run-") {
			names = append(names, line)
		}
	}
	return names
}
