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
