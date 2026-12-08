// SPDX-License-Identifier: Apache-2.0

// Command soak orchestrates cardiscope's repeatable 1,000,000-series single-workspace
// container soak, the supplemental fan-in run, and five fault-injection
// checks from docs/design.md (Testing Strategy #7).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := runCLI(ctx, os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "soak: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string) error {
	if len(args) == 0 {
		printUsage()
		return fmt.Errorf("missing subcommand")
	}

	sub := args[0]
	rest := args[1:]

	switch sub {
	case "main":
		return runMainCmd(ctx, rest)
	case "fanin":
		return runFaninCmd(ctx, rest)
	case "fault-readonly":
		return runFaultCmd(ctx, rest, runFaultReadOnly)
	case "fault-tmpfs":
		return runFaultCmd(ctx, rest, runFaultTmpfs)
	case "fault-enospc":
		return runFaultCmd(ctx, rest, runFaultENOSPC)
	case "fault-crash":
		return runFaultCmd(ctx, rest, runFaultCrash)
	case "fault-shutdown":
		return runFaultCmd(ctx, rest, runFaultShutdown)
	case "dst":
		return runDSTCmd(ctx, rest)
	case "-h", "--help", "help":
		printUsage()
		return nil
	default:
		printUsage()
		return fmt.Errorf("unknown subcommand %q", sub)
	}
}

func printUsage() {
	fmt.Fprintln(os.Stderr, `Usage: soak <subcommand> [flags]

Subcommands:
  main            Run 1M-series single-workspace container soak (440k/280k/220k/60k shapes)
  fanin           Run Supplemental #1: 96-block (100k series) fan-in query check
  fault-readonly  Run Fault #1: --read-only rootfs unwritable default fallback
  fault-tmpfs     Run Fault #2: Linux tmpfs automatic cap clamping
  fault-enospc    Run Fault #3: loopback ext4 genuine ENOSPC degradation & recovery
  fault-crash     Run Fault #4: SIGKILL crash-restart wipe & foreign-file refusal
  fault-shutdown  Run Fault #5: concurrent queries during reset & graceful SIGTERM
  dst             Run in-process seeded deterministic history spool simulation`)
}

func runMainCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("main", flag.ContinueOnError)
	var cfg mainSoakConfig
	var reqEvictStr string
	fs.StringVar(&cfg.Image, "image", "cardiscope:soak", "cardiscope container image tag")
	fs.StringVar(&cfg.BinaryPath, "binary", "bin/cardiscope", "path to static CGO_ENABLED=0 binary for size check")
	fs.DurationVar(&cfg.Duration, "duration", 3*time.Hour, "total soak duration")
	fs.DurationVar(&cfg.QueryDuration, "query-duration", 10*time.Minute, "duration of the concurrent PromQL query mix phase")
	fs.Float64Var(&cfg.Scale, "scale", 1.0, "series scale factor in (0, 1.0] (1.0 = full 1M)")
	fs.Int64Var(&cfg.DiskCapBytes, "disk-cap-bytes", 3221225472, "history-max-disk-bytes cap (default 3 GiB)")
	fs.DurationVar(&cfg.Retention, "retention", 24*time.Hour, "history-retention duration")
	fs.DurationVar(&cfg.ScrapeInterval, "scrape-interval", 15*time.Second, "scrape cadence")
	fs.StringVar(&cfg.SynthkitBin, "synthkit-bin", "", "path to synthkit binary (overrides SYNTHKIT_BIN)")
	fs.StringVar(&cfg.SynthkitDir, "synthkit-dir", "", "path to synthkit repo checkout (overrides SYNTHKIT_DIR)")
	fs.StringVar(&cfg.SynthkitImage, "synthkit-image", "", "synthkit container image (overrides SYNTHKIT_IMAGE)")
	fs.StringVar(&reqEvictStr, "require-evictions", "auto", "require disk-cap evictions on the workspace: auto|true|false")
	if err := fs.Parse(args); err != nil {
		return err
	}
	switch reqEvictStr {
	case "auto":
		cfg.RequireEvictions = cfg.Duration >= 30*time.Minute
	case "true":
		cfg.RequireEvictions = true
	case "false":
		cfg.RequireEvictions = false
	default:
		return fmt.Errorf("invalid -require-evictions %q: want auto|true|false", reqEvictStr)
	}
	return runMainSoak(ctx, cfg)
}

func runFaninCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("fanin", flag.ContinueOnError)
	var cfg faninConfig
	fs.StringVar(&cfg.Image, "image", "cardiscope:soak", "cardiscope container image tag")
	fs.DurationVar(&cfg.Duration, "duration", 10*time.Minute, "query phase duration after pre-population")
	fs.IntVar(&cfg.Series, "series", 100_000, "active series count")
	fs.IntVar(&cfg.TargetBlocks, "blocks", 96, "target number of sealed .csg blocks")
	fs.Int64Var(&cfg.DiskCapBytes, "disk-cap-bytes", 2147483648, "history-max-disk-bytes cap (default 2 GiB)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return runSupplementalFanin(ctx, cfg)
}

func runFaultCmd(ctx context.Context, args []string, fn func(context.Context, string) error) error {
	fs := flag.NewFlagSet("fault", flag.ContinueOnError)
	var image string
	fs.StringVar(&image, "image", "cardiscope:soak", "cardiscope container image tag")
	if err := fs.Parse(args); err != nil {
		return err
	}
	return fn(ctx, image)
}

func runDSTCmd(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("dst", flag.ContinueOnError)
	var (
		seedFlag int64
		steps    int
	)
	fs.Int64Var(&seedFlag, "seed", -1, "deterministic simulation seed (overrides CARDISCOPE_DST_SEED; <0 uses 42)")
	fs.IntVar(&steps, "steps", soakDSTDefaultSteps, "number of fault-injected simulation steps (>=200)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	seed := uint64(42)
	if seedFlag >= 0 {
		seed = uint64(seedFlag)
	} else if envSeed, ok, err := parseSoakDSTSeedEnv(); err != nil {
		return err
	} else if ok {
		seed = envSeed
	}
	_, err := runSoakDST(ctx, soakDSTConfig{
		Seed:  seed,
		Steps: steps,
	})
	return err
}
