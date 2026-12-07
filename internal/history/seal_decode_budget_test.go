// SPDX-License-Identifier: Apache-2.0

package history

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/histogram"

	"github.com/rknightion/cardiscope/internal/pipeline"
)

// sealDecodeSpool writes the same spool into root on every call: each
// (metric, series count, histogram) entry adds that many series with
// obsPerSeries observations each, histogram observations carrying eight
// buckets so their decoded payload outweighs a float's several times over.
func sealDecodeSpool(t *testing.T, root *os.Root, relPath string, diskB *diskBudget, obsPerSeries int, metrics []sealDecodeMetric) *activeSpool {
	t.Helper()
	baseTime := time.Date(2026, 6, 1, 20, 0, 0, 0, time.UTC)
	spool, err := newActiveSpool(activeSpoolOptions{
		Root:       root,
		RelPath:    relPath,
		SegmentSeq: 70,
		CreatedAt:  baseTime,
		DiskBudget: diskB,
	})
	if err != nil {
		t.Fatalf("newActiveSpool: %v", err)
	}
	for _, m := range metrics {
		batch := make([]spoolSeriesWrite, 0, m.series)
		for s := range m.series {
			sw := spoolSeriesWrite{Labels: makeCanonicalLabels("__name__", m.name, "instance", fmt.Sprintf("i-%04d", s))}
			for o := range obsPerSeries {
				ts := int64(1000 + 15_000*o)
				if m.histogram {
					sw.Histograms = append(sw.Histograms, pipeline.HistogramSample{
						TimestampMs: ts,
						Int: makeTestIntHistogram(3, histogram.NotCounterReset, uint64(40+o), 1, float64(s+o),
							[]int64{1, 2, 3, 4, 5, 6, 7, 8}, nil),
					})
				} else {
					sw.Floats = append(sw.Floats, pipeline.FloatSample{TimestampMs: ts, Value: float64(s*100 + o)})
				}
			}
			batch = append(batch, sw)
		}
		if _, err := spool.appendBatch(batch, spoolAppendOptions{ReceivedAt: baseTime}); err != nil {
			t.Fatalf("appendBatch: %v", err)
		}
	}
	if err := spool.closeForSeal(); err != nil {
		t.Fatalf("closeForSeal: %v", err)
	}
	return spool
}

type sealDecodeMetric struct {
	name      string
	series    int
	histogram bool
}

type sealDecodeRun struct {
	csg      []byte
	scans    []string
	unbound  []string
	files    []string
	diskUsed int64
	diskRes  int64
	csgBytes int64
}

// sealDecodeOnce seals a fresh copy of the spool with the given decode budget
// and returns the sealed bytes, the files the seal decoded, and the disk
// budget left once the source spool is released.
func sealDecodeOnce(t *testing.T, decodeBudget int64, threshold, obsPerSeries int, metrics []sealDecodeMetric) sealDecodeRun {
	t.Helper()
	root := openTestRoot(t)
	diskB := newDiskBudget(256 << 20)
	spool := sealDecodeSpool(t, root, "spool-decode.s2", diskB, obsPerSeries, metrics)

	var (
		mu  sync.Mutex
		run sealDecodeRun
	)
	metas, err := sealSpool(context.Background(), sealOptions{
		Root:               root,
		SpoolRelPath:       spool.relPath,
		PublishedOffset:    spool.publishedOffsetBytes(),
		SegmentSeq:         spool.segmentSeq,
		IngestEpochID:      spool.ingestEpochID,
		MetricCounts:       spool.metricCounts,
		DiskBudget:         diskB,
		PartitionThreshold: threshold,
		DecodeBudget:       decodeBudget,
		OnScan: func(relPath string, bounded bool) {
			mu.Lock()
			defer mu.Unlock()
			run.scans = append(run.scans, relPath)
			if !bounded {
				run.unbound = append(run.unbound, relPath)
			}
		},
	})
	if err != nil {
		t.Fatalf("sealSpool(DecodeBudget=%d): %v", decodeBudget, err)
	}
	if len(metas) != 1 {
		t.Fatalf("sealed segments = %d, want 1", len(metas))
	}
	if files := listRootFiles(t, root); !slices.Equal(files, []string{metas[0].RelPath, spool.relPath}) {
		t.Fatalf("root files after seal = %v, want only the segment and the source spool", files)
	}
	_ = spool.fileRef.MarkDeleted()
	_ = spool.fileRef.Release()

	data, err := root.ReadFile(metas[0].RelPath)
	if err != nil {
		t.Fatalf("read sealed segment: %v", err)
	}
	run.csg = data
	run.files = listRootFiles(t, root)
	run.diskUsed = diskB.GlobalTotal()
	run.diskRes = diskB.GlobalReserved()
	run.csgBytes = metas[0].Envelope.fileSize
	_ = metas[0].FileRef.MarkDeleted()
	_ = metas[0].FileRef.Release()
	return run
}

func assertSameSealOutput(t *testing.T, got, want sealDecodeRun) {
	t.Helper()
	if !bytes.Equal(got.csg, want.csg) {
		t.Fatalf("budgeted seal wrote %d bytes that differ from the unbudgeted seal's %d", len(got.csg), len(want.csg))
	}
	if got.diskUsed != got.csgBytes || got.diskRes != 0 {
		t.Fatalf("disk budget after seal = (total=%d, reserved=%d), want (%d, 0): seal temp files leaked accounting",
			got.diskUsed, got.diskRes, got.csgBytes)
	}
	if len(got.files) != 1 {
		t.Fatalf("root files after releasing the spool = %v, want only the segment", got.files)
	}
}

// A seal never decodes more than its decode budget at once: a partition
// dense with native histograms is split by its decoded bytes into smaller
// ranges before it is decoded, and the sealed segment is byte-identical to
// one sealed without the budget.
func TestSealDecodeBudgetSplitsDensePartitions(t *testing.T) {
	t.Parallel()

	const (
		threshold    = 200
		obsPerSeries = 16
		decodeBudget = 512 << 10
	)
	metrics := []sealDecodeMetric{
		{name: "a_requests_total", series: 300},
		{name: "b_latency_seconds", series: 300, histogram: true},
		{name: "c_errors_total", series: 300},
	}

	want := sealDecodeOnce(t, 0, threshold, obsPerSeries, metrics)
	if len(want.scans) == 0 || len(want.unbound) != 0 {
		t.Fatalf("default budget: scans %v, unbounded %v; want every scan bounded", want.scans, want.unbound)
	}
	for _, s := range want.scans {
		if strings.Count(s, ".") > 1 {
			t.Fatalf("default budget re-split %s; the fixture must fit the default budget whole", s)
		}
	}

	got := sealDecodeOnce(t, decodeBudget, threshold, obsPerSeries, metrics)
	if len(got.unbound) != 0 {
		t.Fatalf("scans over the decode budget: %v", got.unbound)
	}
	resplit := 0
	for _, s := range got.scans {
		if strings.Count(s, ".") > 1 { // seal-<seq>-p<k>.<j>.tmp
			resplit++
		}
	}
	if resplit == 0 || len(got.scans) <= len(want.scans) {
		t.Fatalf("decode budget %d: scans %v; want the histogram partitions split into more, smaller scans than %v",
			decodeBudget, got.scans, want.scans)
	}
	assertSameSealOutput(t, got, want)
}

// A range that cannot be split below the decode budget (one series) is still
// sealed, decoded whole, and the seal of a small spool that needs splitting
// never unlinks the source spool.
func TestSealDecodeBudgetSealsUnsplittableSeriesWhole(t *testing.T) {
	t.Parallel()

	const (
		threshold    = 8_192
		obsPerSeries = 256
		decodeBudget = 160 << 10
	)
	metrics := []sealDecodeMetric{
		{name: "dense_latency_seconds", series: 3, histogram: true},
	}

	want := sealDecodeOnce(t, 0, threshold, obsPerSeries, metrics)
	got := sealDecodeOnce(t, decodeBudget, threshold, obsPerSeries, metrics)
	if len(got.unbound) != 3 {
		t.Fatalf("unbounded scans = %v, want one per series (3)", got.unbound)
	}
	assertSameSealOutput(t, got, want)
}
