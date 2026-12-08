// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"flag"
	"testing"
	"time"
)

var soakDSTSeedFlag = flag.Int64("seed", -1, "deterministic simulation seed for TestSoakInProcessDST (overrides CARDISCOPE_DST_SEED)")

func TestSoakInProcessDST(t *testing.T) {
	seed := uint64(42)
	if soakDSTSeedFlag != nil && *soakDSTSeedFlag >= 0 {
		seed = uint64(*soakDSTSeedFlag)
	} else if envSeed, ok, err := parseSoakDSTSeedEnv(); err != nil {
		t.Fatalf("%v", err)
	} else if ok {
		seed = envSeed
	}

	res, err := runSoakDST(context.Background(), soakDSTConfig{
		Seed:  seed,
		Steps: 220,
		Quiet: true,
	})
	if err != nil {
		t.Fatalf("runSoakDST(seed=%d): %v", seed, err)
	}
	if res.Elapsed >= 15*time.Second {
		t.Fatalf("runSoakDST(seed=%d) took %v, want <15s", seed, res.Elapsed)
	}
	t.Logf("seed=%d steps=%d elapsed=%v digest=%016x records=%d seals=%d faults=%d recoveries=%d max_segs=%d evictions=%d",
		res.Seed, res.Steps, res.Elapsed.Round(time.Millisecond), res.Digest,
		res.Records, res.Seals, res.FaultsInjected, res.Recoveries, res.MaxSegments, res.MaxEvictions)
}

func TestSoakInProcessDSTDeterministicReplay(t *testing.T) {
	const seed uint64 = 20261208
	const steps = 220

	r1, err := runSoakDST(context.Background(), soakDSTConfig{
		Seed:  seed,
		Steps: steps,
		Quiet: true,
	})
	if err != nil {
		t.Fatalf("run1(seed=%d): %v", seed, err)
	}
	r2, err := runSoakDST(context.Background(), soakDSTConfig{
		Seed:  seed,
		Steps: steps,
		Quiet: true,
	})
	if err != nil {
		t.Fatalf("run2(seed=%d): %v", seed, err)
	}

	// Zero out wall-clock Elapsed before comparing deterministic state.
	r1.Elapsed = 0
	r2.Elapsed = 0
	if r1.Digest != r2.Digest ||
		r1.Records != r2.Records ||
		r1.Seals != r2.Seals ||
		r1.SnapshotQueries != r2.SnapshotQueries ||
		r1.Purges != r2.Purges ||
		r1.FaultsInjected != r2.FaultsInjected ||
		r1.Recoveries != r2.Recoveries ||
		r1.MaxDiskUsed != r2.MaxDiskUsed ||
		r1.MaxSegments != r2.MaxSegments ||
		r1.MaxEvictions != r2.MaxEvictions {
		t.Fatalf("non-deterministic soak DST replay for seed=%d:\nrun1=%+v\nrun2=%+v", seed, r1, r2)
	}
}
