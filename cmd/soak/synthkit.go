// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const defaultSynthkitImage = "ghcr.io/rknightion/synthkit:latest"

// synthkitBlueprintSize holds the calibrated Kubernetes cluster node and pod
// replica counts for a target synthkit series budget.
//
// Calibrated against synthkit's k8s_cluster + web_service blueprint model:
//
//	projected_series ≈ 1104 + 619*nodes + 56*replicas
type synthkitBlueprintSize struct {
	Nodes          int
	Replicas       int
	EstimatedCount int
}

func sizeSynthkitBlueprint(targetSeries int) synthkitBlueprintSize {
	const (
		baseSeries    = 1104
		perNodeSeries = 619
		perRepSeries  = 56
	)
	if targetSeries <= baseSeries+2*perNodeSeries+2*perRepSeries {
		return synthkitBlueprintSize{
			Nodes:          2,
			Replicas:       2,
			EstimatedCount: baseSeries + 2*perNodeSeries + 2*perRepSeries,
		}
	}
	rem := targetSeries - baseSeries
	// Allocate ~58% of series to nodes and ~42% to pod replicas so both
	// node_exporter/kubelet and cAdvisor/KSM pod metrics scale realistically.
	nodes := max(2, (rem*58/100)/perNodeSeries)
	afterNodes := rem - nodes*perNodeSeries
	replicas := max(2, (afterNodes+perRepSeries/2)/perRepSeries)
	return synthkitBlueprintSize{
		Nodes:          nodes,
		Replicas:       replicas,
		EstimatedCount: baseSeries + nodes*perNodeSeries + replicas*perRepSeries,
	}
}

func renderSynthkitBlueprint(name, clusterName string, size synthkitBlueprintSize, metricInterval time.Duration, churnPodsPerMin int) string {
	churnLine := ""
	if churnPodsPerMin > 0 {
		churnLine = fmt.Sprintf("      series_churn_per_minute: %d\n", churnPodsPerMin)
	}
	return fmt.Sprintf(`name: %s
label: %s
shape: business_hours_plateau
timezone: UTC
high_dpm:
  metric_interval: %s
environments:
  - name: prod
    cloud:
      provider: aws
      account_id: "100000000001"
      region: us-east-1
      vpc_id: vpc-00000001
      nat_gateways: 1
    cluster:
      type: eks
      name: %s
%s      node_groups:
        - { name: general, instance_type: m6i.xlarge, desired: %d }
      observability:
        cloudwatch: false
      k8s_monitoring:
        enabled: true
        chart_version: "4.1.4"
        alloy: true
        alloy_version: "1.16.3"
        features:
          cluster_metrics: true
          cluster_events: false
          pod_logs: false
          node_logs: false
          profiling: false
          application_observability: false
workloads:
  - type: web_service
    name: svc-01
    runs_on: %s
    replicas: %d
    tracing: true
    traffic: { shape: diurnal, off_peak_rps: 20, peak_rps: 60 }
    endpoints:
      - { route: "GET /api/v1/items", error_rate: 0.01, p95_ms: 80 }
      - { route: "POST /api/v1/items", error_rate: 0.02, p95_ms: 150 }
`, name, name, metricInterval.String(), clusterName, churnLine, size.Nodes, clusterName, size.Replicas)
}

type synthkitResolver struct {
	binPath string
	image   string
}

// resolveSynthkit locates or builds synthkit according to precedence:
// SYNTHKIT_BIN > SYNTHKIT_DIR > PATH("synthkit") > SYNTHKIT_IMAGE.
func resolveSynthkit(ctx context.Context, binOpt, dirOpt, imageOpt, scratchDir string) (synthkitResolver, error) {
	binPath := firstNonEmpty(binOpt, os.Getenv("SYNTHKIT_BIN"))
	if binPath != "" {
		absPath, err := filepath.Abs(binPath)
		if err != nil {
			return synthkitResolver{}, fmt.Errorf("resolve SYNTHKIT_BIN %q: %w", binPath, err)
		}
		// #nosec G703 -- explicit operator-configured SYNTHKIT_BIN path
		if _, err := os.Stat(absPath); err != nil {
			return synthkitResolver{}, fmt.Errorf("SYNTHKIT_BIN %q not accessible: %w", binPath, err)
		}
		return synthkitResolver{binPath: absPath}, nil
	}

	dirPath := firstNonEmpty(dirOpt, os.Getenv("SYNTHKIT_DIR"))
	if dirPath != "" {
		outBin, err := filepath.Abs(filepath.Join(scratchDir, "synthkit"))
		if err != nil {
			return synthkitResolver{}, fmt.Errorf("resolve built synthkit path: %w", err)
		}
		// #nosec G204 -- explicit operator-configured SYNTHKIT_DIR build
		cmd := exec.CommandContext(ctx, "go", "build", "-o", outBin, "./cmd/synthkit")
		cmd.Dir = dirPath
		out, err := cmd.CombinedOutput()
		if err != nil {
			return synthkitResolver{}, fmt.Errorf("build synthkit from SYNTHKIT_DIR %q: %w: %s", dirPath, err, strings.TrimSpace(string(out)))
		}
		return synthkitResolver{binPath: outBin}, nil
	}

	if found, err := exec.LookPath("synthkit"); err == nil {
		absPath, absErr := filepath.Abs(found)
		if absErr != nil {
			return synthkitResolver{}, fmt.Errorf("resolve PATH synthkit %q: %w", found, absErr)
		}
		return synthkitResolver{binPath: absPath}, nil
	}

	img := firstNonEmpty(imageOpt, os.Getenv("SYNTHKIT_IMAGE"), defaultSynthkitImage)
	// Verify the container image is locally available or pullable before starting soak.
	// #nosec G204,G702 -- explicit operator-configured or default synthkit container image
	inspect := exec.CommandContext(ctx, "docker", "image", "inspect", img)
	if err := inspect.Run(); err != nil {
		return synthkitResolver{}, fmt.Errorf(
			"synthkit not found: set SYNTHKIT_BIN=<path>, SYNTHKIT_DIR=<checkout>, or pull SYNTHKIT_IMAGE=%s",
			img,
		)
	}
	return synthkitResolver{image: img}, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

type synthkitInstance struct {
	sessionID     string
	blueprintName string
	estimated     int
	cmd           *exec.Cmd
	containerName string
	logFile       *os.File
	done          chan struct{}
	stopOnce      sync.Once
}

func startSynthkitInstance(
	ctx context.Context,
	res synthkitResolver,
	proxy *synthkitProxy,
	scratchDir string,
	sessionID string,
	ingestToken string,
	targetSeries int,
	scrapeInterval time.Duration,
	churnPodsPerMin int,
) (*synthkitInstance, error) {
	bpName := "soak-s" + sessionID
	clusterName := "soak-eks-" + sessionID
	size := sizeSynthkitBlueprint(targetSeries)

	instDir := filepath.Join(scratchDir, "synthkit-"+sessionID)
	bpDir := filepath.Join(instDir, "blueprints")
	dataDir := filepath.Join(instDir, "data")
	if err := os.MkdirAll(bpDir, 0o700); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, err
	}

	bpYAML := renderSynthkitBlueprint(bpName, clusterName, size, scrapeInterval, churnPodsPerMin)
	if err := os.WriteFile(filepath.Join(bpDir, bpName+".yaml"), []byte(bpYAML), 0o600); err != nil {
		return nil, err
	}

	ctrlState := map[string]any{
		"volume_multiplier":       1.0,
		"disabled_blueprints":     []string{},
		"failures":                map[string]any{},
		"span_metrics_blueprints": []string{bpName},
	}
	ctrlBytes, err := json.Marshal(ctrlState)
	if err != nil {
		return nil, err
	}
	ctrlPath := filepath.Join(instDir, "control-state.json")
	if err := os.WriteFile(ctrlPath, ctrlBytes, 0o600); err != nil {
		return nil, err
	}

	// Pick an unused loopback port for synthkit's own control-plane listener.
	httpAddr, err := reserveFreeAddr()
	if err != nil {
		return nil, err
	}

	logPath := filepath.Join(instDir, "synthkit.log")
	// #nosec G304 -- path derived from temp scratchDir created by this process
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}

	envPairs := []string{
		"DRY_RUN=false",
		"GC_PROM_RW=" + proxy.baseURL + "/api/prom/push",
		"GC_PROM_USER=" + sessionID,
		"GC_LOKI=" + proxy.baseURL + "/loki/api/v1/push",
		"GC_LOKI_USER=1",
		"GC_OTLP_ENDPOINT=" + proxy.baseURL + "/otlp",
		"GC_OTLP_USER=1",
		"GC_TOKEN=" + ingestToken,
		"TICK_DEFAULT=5s",
		"MAX_DPM_PER_SERIES=6",
		"SEND_SHARDS=4",
		"SEND_BATCH_MAX=5000",
		"SEND_BATCH_DEADLINE=2s",
		"BLUEPRINT_NAMES=" + bpName,
		"JSON_HTTP_ADDR=" + httpAddr,
	}

	inst := &synthkitInstance{
		sessionID:     sessionID,
		blueprintName: bpName,
		estimated:     size.EstimatedCount,
		logFile:       logFile,
		done:          make(chan struct{}),
	}

	if res.binPath != "" {
		// #nosec G204 -- operator-selected synthkit binary
		cmd := exec.CommandContext(ctx, res.binPath, "-env", "/dev/null")
		cmd.Dir = instDir
		cmd.Stdout = logFile
		cmd.Stderr = logFile
		cmd.Env = append(os.Environ(), envPairs...)
		cmd.Env = append(cmd.Env,
			"BLUEPRINTS="+bpDir,
			"BLUEPRINT_DATA_DIR="+dataDir,
			"CONFIG_SNAPSHOT_PATH="+ctrlPath,
			"SSL_CERT_FILE="+proxy.certPath,
		)
		if err := cmd.Start(); err != nil {
			_ = logFile.Close()
			return nil, fmt.Errorf("start synthkit binary for session %s: %w", sessionID, err)
		}
		inst.cmd = cmd
		go func() {
			_ = cmd.Wait()
			close(inst.done)
		}()
		return inst, nil
	}

	// Containerized synthkit fallback using --network=host so it reaches 127.0.0.1 proxy.
	cname := fmt.Sprintf("cardiscope-soak-sk-%s-%d", sessionID, time.Now().UnixNano())
	args := []string{
		"run", "--rm", "--name", cname,
		"--network=host",
		"-v", bpDir + ":/soak/blueprints:ro",
		"-v", ctrlPath + ":/soak/control-state.json:ro",
		"-v", proxy.certPath + ":/soak/ca.pem:ro",
		"-e", "BLUEPRINTS=/soak/blueprints",
		"-e", "BLUEPRINT_DATA_DIR=/tmp/bpdata",
		"-e", "CONFIG_SNAPSHOT_PATH=/soak/control-state.json",
		"-e", "SSL_CERT_FILE=/soak/ca.pem",
	}
	for _, kv := range envPairs {
		args = append(args, "-e", kv)
	}
	args = append(args, res.image, "-env", "/dev/null")
	// #nosec G204 -- container invocation with controlled arguments
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	if err := cmd.Start(); err != nil {
		_ = logFile.Close()
		return nil, fmt.Errorf("start synthkit container for session %s: %w", sessionID, err)
	}
	inst.cmd = cmd
	inst.containerName = cname
	go func() {
		_ = cmd.Wait()
		close(inst.done)
	}()
	return inst, nil
}

func (s *synthkitInstance) stop() {
	if s == nil {
		return
	}
	s.stopOnce.Do(func() {
		if s.containerName != "" {
			// #nosec G204 -- controlled container name
			_ = exec.Command("docker", "rm", "-f", s.containerName).Run()
		}
		if s.cmd != nil && s.cmd.Process != nil {
			_ = s.cmd.Process.Signal(syscall.SIGTERM)
			select {
			case <-s.done:
			case <-time.After(5 * time.Second):
				_ = s.cmd.Process.Kill()
				<-s.done
			}
		}
		if s.logFile != nil {
			_ = s.logFile.Close()
		}
	})
}

func reserveFreeAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	if addr == "" {
		return "", errors.New("failed to reserve free loopback port")
	}
	return addr, nil
}
