// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type containerOpts struct {
	Image      string
	Name       string
	Memory     string
	MemorySwap string
	CPUs       string
	ReadOnly   bool
	Env        []string
	Volumes    []string
	Tmpfs      []string
	Args       []string
}

type runningContainer struct {
	name     string
	hostAddr string
	baseURL  string
}

type containerState struct {
	PID       int
	Running   bool
	OOMKilled bool
	ExitCode  int
}

func startContainer(ctx context.Context, opts containerOpts) (*runningContainer, error) {
	addr, err := reserveFreeAddr()
	if err != nil {
		return nil, fmt.Errorf("reserve host port: %w", err)
	}
	parts := strings.Split(addr, ":")
	hostPort := parts[len(parts)-1]

	args := []string{"run", "-d", "--name", opts.Name, "-p", "127.0.0.1:" + hostPort + ":8080"}
	if opts.Memory != "" {
		args = append(args, "--memory="+opts.Memory)
	}
	if opts.MemorySwap != "" {
		args = append(args, "--memory-swap="+opts.MemorySwap)
	}
	if opts.CPUs != "" {
		args = append(args, "--cpus="+opts.CPUs)
	}
	if opts.ReadOnly {
		args = append(args, "--read-only")
	}
	for _, v := range opts.Volumes {
		args = append(args, "-v", v)
	}
	for _, t := range opts.Tmpfs {
		args = append(args, "--tmpfs", t)
	}
	for _, e := range opts.Env {
		args = append(args, "-e", e)
	}
	args = append(args, opts.Image)
	args = append(args, opts.Args...)

	// #nosec G204 -- controlled docker run invocation
	cmd := exec.CommandContext(ctx, "docker", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return nil, fmt.Errorf("docker run %s failed: %w: %s", opts.Name, err, strings.TrimSpace(string(out)))
	}
	return &runningContainer{
		name:     opts.Name,
		hostAddr: "127.0.0.1:" + hostPort,
		baseURL:  "http://127.0.0.1:" + hostPort,
	}, nil
}

// runContainerWait runs a short-lived container to completion and returns its exit code, stdout, and stderr.
func runContainerWait(ctx context.Context, opts containerOpts) (exitCode int, stdout, stderr string, err error) {
	args := []string{"run", "--rm", "--name", opts.Name}
	if opts.Memory != "" {
		args = append(args, "--memory="+opts.Memory)
	}
	if opts.MemorySwap != "" {
		args = append(args, "--memory-swap="+opts.MemorySwap)
	}
	if opts.CPUs != "" {
		args = append(args, "--cpus="+opts.CPUs)
	}
	if opts.ReadOnly {
		args = append(args, "--read-only")
	}
	for _, v := range opts.Volumes {
		args = append(args, "-v", v)
	}
	for _, t := range opts.Tmpfs {
		args = append(args, "--tmpfs", t)
	}
	for _, e := range opts.Env {
		args = append(args, "-e", e)
	}
	args = append(args, opts.Image)
	args = append(args, opts.Args...)

	var outBuf, errBuf bytes.Buffer
	// #nosec G204 -- controlled docker run invocation
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	runErr := cmd.Run()
	if runErr != nil {
		var ee *exec.ExitError
		if errors.As(runErr, &ee) {
			return ee.ExitCode(), outBuf.String(), errBuf.String(), nil
		}
		return -1, outBuf.String(), errBuf.String(), runErr
	}
	return 0, outBuf.String(), errBuf.String(), nil
}

func (rc *runningContainer) inspect(ctx context.Context) (containerState, error) {
	// #nosec G204 -- controlled container name
	cmd := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Pid}} {{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}", rc.name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return containerState{}, fmt.Errorf("docker inspect %s: %w: %s", rc.name, err, strings.TrimSpace(string(out)))
	}
	fields := strings.Fields(strings.TrimSpace(string(out)))
	if len(fields) != 4 {
		return containerState{}, fmt.Errorf("unexpected docker inspect output: %q", string(out))
	}
	pid, err := strconv.Atoi(fields[0])
	if err != nil {
		return containerState{}, err
	}
	running, err := strconv.ParseBool(fields[1])
	if err != nil {
		return containerState{}, err
	}
	oom, err := strconv.ParseBool(fields[2])
	if err != nil {
		return containerState{}, err
	}
	code, err := strconv.Atoi(fields[3])
	if err != nil {
		return containerState{}, err
	}
	return containerState{PID: pid, Running: running, OOMKilled: oom, ExitCode: code}, nil
}

func (rc *runningContainer) kill(ctx context.Context, sig string) error {
	// #nosec G204 -- controlled container name and signal
	cmd := exec.CommandContext(ctx, "docker", "kill", "--signal="+sig, rc.name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker kill %s %s: %w: %s", sig, rc.name, err, strings.TrimSpace(string(out)))
	}
	return nil
}

func (rc *runningContainer) waitExit(ctx context.Context) (int, error) {
	// #nosec G204 -- controlled container name
	cmd := exec.CommandContext(ctx, "docker", "wait", rc.name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return -1, fmt.Errorf("docker wait %s: %w: %s", rc.name, err, strings.TrimSpace(string(out)))
	}
	code, err := strconv.Atoi(strings.TrimSpace(string(out)))
	if err != nil {
		return -1, fmt.Errorf("parse docker wait exit code %q: %w", string(out), err)
	}
	return code, nil
}

func (rc *runningContainer) logs(ctx context.Context) (stdout, stderr string, err error) {
	var outBuf, errBuf bytes.Buffer
	// #nosec G204 -- controlled container name
	cmd := exec.CommandContext(ctx, "docker", "logs", rc.name)
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	if err := cmd.Run(); err != nil {
		return outBuf.String(), errBuf.String(), fmt.Errorf("docker logs %s: %w", rc.name, err)
	}
	return outBuf.String(), errBuf.String(), nil
}

func (rc *runningContainer) remove() {
	if rc == nil || rc.name == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	// #nosec G204 -- controlled container name
	_ = exec.CommandContext(ctx, "docker", "rm", "-f", rc.name).Run()
}

type memSample struct {
	// CurrentBytes and PeakBytes are cgroup memory.current and memory.peak.
	// They include page cache and are recorded for information only.
	CurrentBytes int64
	PeakBytes    int64
	// AnonKernelBytes is memory.stat anon + kernel: the pass/fail measure.
	// HasAnonKernel is false when memory.stat could not be read (for example
	// the docker stats fallback), in which case the criterion cannot pass.
	AnonKernelBytes int64
	HasAnonKernel   bool
	// KernelSource is "kernel" when the memory.stat kernel field was used, or
	// "sum" when it was derived from its components.
	KernelSource string
	Source       string
}

func (rc *runningContainer) sampleMemory(ctx context.Context, pid int) (memSample, error) {
	if pid > 0 {
		if ms, ok := readCgroupV2Memory(pid); ok {
			return ms, nil
		}
	}
	// Fallback: docker stats --no-stream (memory.current only; no anon + kernel).
	// #nosec G204 -- controlled container name
	cmd := exec.CommandContext(ctx, "docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", rc.name)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return memSample{}, fmt.Errorf("docker stats %s: %w", rc.name, err)
	}
	usage := strings.TrimSpace(string(out))
	if slash := strings.Index(usage, "/"); slash != -1 {
		usage = strings.TrimSpace(usage[:slash])
	}
	b, err := parseHumanBytes(usage)
	if err != nil {
		return memSample{}, err
	}
	return memSample{CurrentBytes: b, Source: "docker-stats"}, nil
}

// parseMemoryStat extracts the pass/fail memory measure from a cgroup v2
// memory.stat file: anon plus kernel.
//
// The cgroup v2 documentation (Documentation/admin-guide/cgroup-v2.rst) defines
// "kernel" as the "amount of total kernel memory, including (kernel_stack,
// pagetables, percpu, vmalloc, slab) in addition to other kernel memory use
// cases", so the kernel field is preferred whenever the running kernel
// provides it (it is a single authoritative total and cannot miss a category).
// Older kernels lack it; then kernel is the sum of kernel_stack, pagetables,
// percpu, sock, slab and vmalloc (the documented components plus the
// network-buffer "sock" counter, which is reported separately). file, shmem and
// other page-cache fields are deliberately excluded: that is the point of
// the criterion. Fields use the "name value" layout, in bytes.
func parseMemoryStat(raw string) (anonKernel int64, kernelSource string, err error) {
	fields := map[string]int64{}
	for _, line := range strings.Split(raw, "\n") {
		parts := strings.Fields(line)
		if len(parts) != 2 {
			continue
		}
		v, perr := strconv.ParseInt(parts[1], 10, 64)
		if perr != nil {
			continue
		}
		fields[parts[0]] = v
	}
	anon, ok := fields["anon"]
	if !ok {
		return 0, "", errors.New("memory.stat has no anon field")
	}
	if k, has := fields["kernel"]; has {
		return anon + k, "kernel", nil
	}
	var sum int64
	for _, name := range []string{"kernel_stack", "pagetables", "percpu", "sock", "slab", "vmalloc"} {
		sum += fields[name]
	}
	return anon + sum, "sum", nil
}

func readCgroupV2Memory(pid int) (memSample, bool) {
	// #nosec G304 -- reading /proc/<pid>/cgroup for our container PID
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cgroup", pid))
	if err != nil {
		return memSample{}, false
	}
	var relPath string
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		if strings.HasPrefix(line, "0::") {
			relPath = strings.TrimPrefix(line, "0::")
			break
		}
	}
	if relPath == "" {
		return memSample{}, false
	}
	cgDir := filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(filepath.Clean("/"+relPath), "/"))
	// #nosec G304,G703 -- reading cgroup v2 memory.current under /sys/fs/cgroup for our container
	curRaw, err := os.ReadFile(filepath.Join(cgDir, "memory.current"))
	if err != nil {
		return memSample{}, false
	}
	cur, err := strconv.ParseInt(strings.TrimSpace(string(curRaw)), 10, 64)
	if err != nil {
		return memSample{}, false
	}
	ms := memSample{CurrentBytes: cur, Source: "cgroupv2"}
	// #nosec G304,G703 -- reading optional cgroup v2 memory.peak under /sys/fs/cgroup
	if peakRaw, perr := os.ReadFile(filepath.Join(cgDir, "memory.peak")); perr == nil {
		if pv, parseErr := strconv.ParseInt(strings.TrimSpace(string(peakRaw)), 10, 64); parseErr == nil {
			ms.PeakBytes = pv
		}
	}
	// #nosec G304,G703 -- reading cgroup v2 memory.stat under /sys/fs/cgroup for our container
	if statRaw, serr := os.ReadFile(filepath.Join(cgDir, "memory.stat")); serr == nil {
		if ak, src, perr := parseMemoryStat(string(statRaw)); perr == nil {
			ms.AnonKernelBytes = ak
			ms.HasAnonKernel = true
			ms.KernelSource = src
		}
	}
	return ms, true
}

func sampleOpenFDs(ctx context.Context, pid int) (count int, source string, err error) {
	if pid <= 0 {
		return 0, "", errors.New("container PID unavailable")
	}
	fdDir := fmt.Sprintf("/proc/%d/fd", pid)
	if entries, rerr := os.ReadDir(fdDir); rerr == nil {
		return len(entries), "procfs", nil
	}
	// Try non-interactive sudo to count exact open FDs owned by container uid 65532.
	// #nosec G204 -- pid is an integer from docker inspect
	cmd := exec.CommandContext(ctx, "sudo", "-n", "ls", "-1", fdDir)
	if out, serr := cmd.Output(); serr == nil {
		trimmed := strings.TrimSpace(string(out))
		if trimmed == "" {
			return 0, "procfs-sudo", nil
		}
		return len(strings.Split(trimmed, "\n")), "procfs-sudo", nil
	}
	// Fallback: /proc/<pid>/status FDSize (upper bound on open FDs).
	// #nosec G304 -- reading /proc/<pid>/status for our container PID
	raw, serr := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if serr != nil {
		return 0, "", serr
	}
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "FDSize:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				n, nerr := strconv.Atoi(fields[1])
				if nerr == nil {
					return n, "procfs-fdsize", nil
				}
			}
		}
	}
	return 0, "", errors.New("FDSize not found in /proc/<pid>/status")
}

func parseHumanBytes(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty byte string")
	}
	units := []struct {
		suffix string
		mult   float64
	}{
		{"GiB", 1024 * 1024 * 1024},
		{"MiB", 1024 * 1024},
		{"KiB", 1024},
		{"GB", 1e9},
		{"MB", 1e6},
		{"KB", 1e3},
		{"kB", 1e3},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			num := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			v, err := strconv.ParseFloat(num, 64)
			if err != nil {
				return 0, err
			}
			return int64(v * u.mult), nil
		}
	}
	return strconv.ParseInt(s, 10, 64)
}

func ensureDockerImage(ctx context.Context, image string) error {
	// #nosec G204 -- controlled image name
	cmd := exec.CommandContext(ctx, "docker", "image", "inspect", image)
	if err := cmd.Run(); err == nil {
		return nil
	}
	fmt.Printf("Building container image %s from Dockerfile...\n", image)
	// #nosec G204 -- controlled image name
	build := exec.CommandContext(ctx, "docker", "build", "-t", image, ".")
	build.Stdout = os.Stdout
	build.Stderr = os.Stderr
	if err := build.Run(); err != nil {
		return fmt.Errorf("docker build %s: %w", image, err)
	}
	return nil
}

// chownNonRoot adjusts directory ownership to distroless nonroot (65532:65532)
// and mode 0700 so cardiscope's explicit -data-dir permission checks pass.
func prepareNonRootDir(ctx context.Context, dir string) error {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	// #nosec G302 -- directory requires execute bit (0700) for cardiscope nonroot scratch dir guard
	if err := os.Chmod(dir, 0o700); err != nil {
		return err
	}
	// #nosec G204 -- controlled directory created in temp workspace
	if err := exec.CommandContext(ctx, "sudo", "-n", "chown", "65532:65532", dir).Run(); err != nil {
		// Fallback to helper container chown when sudo is unavailable.
		// #nosec G204 -- controlled docker chown fallback
		out, derr := exec.CommandContext(ctx, "docker", "run", "--rm", "--user", "0:0", "-v", dir+":/target", "busybox:latest", "sh", "-c", "chown 65532:65532 /target && chmod 0700 /target").CombinedOutput()
		if derr != nil {
			return fmt.Errorf("chown %s to 65532:65532 failed (sudo err: %w; docker err: %w: %s)", dir, err, derr, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

// cleanupScratchDir removes a soak scratch directory. Directories handed to the
// container are chowned to UID 65532 with mode 0700 (prepareNonRootDir), so the
// host user's own RemoveAll fails once the container has written into them. On
// that failure helper (a short root container) empties the directory and
// RemoveAll runs again. Every failure is returned, none is ignored.
func cleanupScratchDir(dir string, removeAll func(string) error, helper func(string) error) error {
	firstErr := removeAll(dir)
	if firstErr == nil {
		return nil
	}
	if herr := helper(dir); herr != nil {
		return fmt.Errorf("remove scratch %s: %w; root helper cleanup: %w", dir, firstErr, herr)
	}
	if err := removeAll(dir); err != nil {
		return fmt.Errorf("remove scratch %s after root helper cleanup: %w", dir, err)
	}
	return nil
}

// rootRemoveContents empties dir using a short helper container run as root.
func rootRemoveContents(dir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// #nosec G204 -- controlled directory created in temp workspace
	out, err := exec.CommandContext(ctx, "docker", "run", "--rm", "--user", "0:0", "-v", dir+":/target", "busybox:latest",
		"sh", "-c", "find /target -mindepth 1 -delete").CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker helper: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}

// removeScratch is the deferred cleanup for a soak scratch directory; failures
// are reported on stderr so leaked container-owned files are visible.
func removeScratch(dir string) {
	if err := cleanupScratchDir(dir, os.RemoveAll, rootRemoveContents); err != nil {
		fmt.Fprintf(os.Stderr, "WARNING: scratch cleanup failed: %v\n", err)
	}
}
