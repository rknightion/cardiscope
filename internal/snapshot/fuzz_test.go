// SPDX-License-Identifier: Apache-2.0

package snapshot_test

import (
	"bytes"
	"context"
	"errors"
	"os"
	"testing"

	"github.com/rknightion/cardiscope/internal/snapshot"
)

// FuzzLoadSnapshot feeds arbitrary input to Load, either as a gzip stream or
// as NDJSON the target compresses first (so the record parser, not only the
// gzip reader, sees the mutations). Load must never panic, must fail only
// with a *snapshot.Error, and on success must leave a catalogue that holds
// what it reports, freezes, and exports a file that loads to the same counts.
// The seed corpus runs in just test; just fuzz runs the target.
func FuzzLoadSnapshot(f *testing.F) {
	golden, err := os.ReadFile(goldenPath)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(golden, true)
	lines := gunzipLines(f, golden)
	var plain bytes.Buffer
	for _, l := range lines {
		plain.WriteString(l)
		plain.WriteByte('\n')
	}
	f.Add(plain.Bytes(), false)
	f.Add(golden[:len(golden)/2], true)
	f.Add([]byte(lines[0]+"\n"+lines[1]+"\n"+`{"type":"end","series":0,"metrics":0}`+"\n"), false)
	f.Add([]byte(lines[0]+"\n"+lines[1]+"\n"+`{"labels":["__name__","m","a","\u00e9"],"type":"series"}`+"\n"), false)
	f.Add([]byte("not a snapshot"), true)

	f.Fuzz(func(t *testing.T, data []byte, compressed bool) {
		if !compressed {
			data = gz(string(bytes.TrimSuffix(data, []byte("\n"))))
		}
		cat := newCat(t, catOpts{maxSeries: 2000})
		res, err := snapshot.Load(context.Background(), bytes.NewReader(data), cat, snapshot.LoadOptions{MaxDecompressedBytes: 8 << 20})
		if err != nil {
			var se *snapshot.Error
			if !errors.As(err, &se) {
				t.Fatalf("Load failed with %T, want *snapshot.Error", err)
			}
			return
		}
		if res.Series != cat.CapturedSeries() || res.Metrics != int64(len(cat.Metrics(t0))) {
			t.Fatalf("result reports %d series and %d metrics, catalogue holds %d and %d", res.Series, res.Metrics, cat.CapturedSeries(), len(cat.Metrics(t0)))
		}
		cat.Freeze(res.Frozen)
		var again bytes.Buffer
		if _, err := snapshot.Write(context.Background(), &again, cat, snapshot.WriteOptions{
			Now: t0, Rules: res.Rules, IncludedDPM: res.Header.IncludedDPM, CapturedAt: res.Header.CapturedAt,
		}); err != nil {
			t.Fatalf("re-export: %v", err)
		}
		res2, err := snapshot.Load(context.Background(), &again, newCat(t, catOpts{maxSeries: 2000}), snapshot.LoadOptions{})
		if err != nil {
			t.Fatalf("re-exported file does not load: %v", err)
		}
		if res2.Series != res.Series || res2.Metrics != res.Metrics {
			t.Fatalf("re-export loads %d series and %d metrics, want %d and %d", res2.Series, res2.Metrics, res.Series, res.Metrics)
		}
	})
}
