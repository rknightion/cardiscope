// SPDX-License-Identifier: Apache-2.0

package api

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/snapshot"
	"github.com/rknightion/cardiscope/internal/workspace"
)

// bulkSeries is the series count of seedBulk: enough random label values
// that the compressed snapshot is well over 100 KiB.
const bulkSeries = 5000

// seedBulk adds bulkSeries series with random 48-character hex label values.
func (e *snapEnv) seedBulk() {
	e.t.Helper()
	rng := rand.New(rand.NewPCG(18, 4))
	buf := make([]byte, 24)
	recs := make([]pipeline.SeriesRecord, 0, 1000)
	for i := range bulkSeries {
		for j := range buf {
			buf[j] = byte(rng.Uint32())
		}
		recs = append(recs, pipeline.SeriesRecord{
			Labels: []pipeline.LabelPair{
				{Name: "__name__", Value: "bulk_requests_total"},
				{Name: "id", Value: hex.EncodeToString(buf)},
			},
			SampleCount: 1,
			HasNonStale: true,
		})
		if len(recs) == cap(recs) || i == bulkSeries-1 {
			seedBatch(e.t, e.ws, pipeline.ProtocolPRW2, snapT0, recs)
			recs = recs[:0]
		}
	}
}

// TestSnapshotSizeCaps: each size cap answers 413 payload_too_large: the
// export sizing pass before any byte is sent, the compressed import body
// whether it is declared or streamed (preflight or after the reset), and
// the decompressed import stream.
func TestSnapshotSizeCaps(t *testing.T) {
	small := newSnapEnv(t, snapEnvOpts{})
	small.seed()
	file := small.exportOK()
	bulk := newSnapEnv(t, snapEnvOpts{})
	bulk.seedBulk()
	big := bulk.exportOK()
	if len(big) < 128<<10 {
		t.Fatalf("bulk snapshot is %d bytes, want over 128 KiB", len(big))
	}

	expect413 := func(t *testing.T, rec *httptest.ResponseRecorder, prefix string) {
		t.Helper()
		if rec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d (%s), want 413", rec.Code, rec.Body.String())
		}
		var env ErrorResponse
		decodeJSON(t, rec, &env)
		if env.Error.Code != "payload_too_large" || !strings.HasPrefix(env.Error.Message, prefix) {
			t.Errorf("error = %+v, want payload_too_large starting %q", env.Error, prefix)
		}
	}
	// streamed hides the length, as a chunked upload does.
	streamed := func(b []byte) io.Reader { return struct{ io.Reader }{bytes.NewReader(b)} }

	t.Run("export sizing pass", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seed()
		e.api.snap.maxDecompressed = 256
		rec := e.do(http.MethodGet, snapExportPath, nil)
		expect413(t, rec, "")
		if cd := rec.Header().Get("Content-Disposition"); cd != "" {
			t.Errorf("refused export carries Content-Disposition %q", cd)
		}
		if n := e.opCount("export", "too_large"); n != 1 {
			t.Errorf("export too_large count = %d, want 1", n)
		}
	})

	t.Run("compressed body in the preflight", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seed()
		// Smaller than the gzip header, so the preflight hits it.
		e.api.snap.maxCompressed = 8
		expect413(t, e.do(http.MethodPost, snapImportPath+"?rules=keep", streamed(file), gzipType, csrf), "snapshot rejected; workspace unchanged")
		if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 3 {
			t.Errorf("workspace changed: %v, %d series", e.ws.State(), e.ws.ActiveSeries())
		}
		// A declared length over the cap is refused before the body is read.
		expect413(t, e.importFile(file, "?rules=keep"), "snapshot rejected; workspace unchanged")
		if n := e.opCount("import", "too_large"); n != 2 {
			t.Errorf("import too_large count = %d, want 2", n)
		}
	})

	t.Run("compressed body after the reset", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seed()
		e.api.snap.maxCompressed = int64(len(big) / 2)
		expect413(t, e.do(http.MethodPost, snapImportPath+"?rules=keep", streamed(big), gzipType, csrf), "snapshot rejected; workspace reset and empty")
		if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 0 {
			t.Errorf("workspace after a rejected load: %v, %d series", e.ws.State(), e.ws.ActiveSeries())
		}
	})

	t.Run("decompressed stream", func(t *testing.T) {
		// The workspace import has no knob for the 2 GiB decompressed cap, so
		// this stands in for it: the real snapshot reader at a 1 MiB cap,
		// returning what Workspace.Import returns for a failure after the
		// reset. The handler's mapping is what is under test.
		e := newSnapEnv(t, snapEnvOpts{})
		e.api.snap.importFn = func(ctx context.Context, _ *workspace.Workspace, body io.Reader, _ workspace.ImportOptions) (workspace.ImportResult, error) {
			rd, err := snapshot.ReadHeader(body, snapshot.LoadOptions{MaxDecompressedBytes: 1 << 20})
			if err != nil {
				return workspace.ImportResult{}, err
			}
			cfg := catalogue.DefaultBudgetConfig()
			cat := catalogue.New(catalogue.Options{ActiveWindow: 20 * time.Minute, MaxSeries: cfg.MaxSeriesGlobal, Budget: catalogue.NewGlobalBudget(cfg)})
			defer cat.Close()
			_, err = rd.Load(ctx, cat)
			return workspace.ImportResult{}, &workspace.ImportError{Err: err}
		}
		lines := gunzipLines(t, file)
		bomb := gzLines(lines[0], lines[1], seriesRecord("__name__", strings.Repeat(" ", 3<<20)))
		expect413(t, e.importFile(bomb, "?rules=keep"), "snapshot rejected; workspace reset and empty")
		if n := e.opCount("import", "too_large"); n != 1 {
			t.Errorf("import too_large count = %d, want 1", n)
		}
	})
}

// transferListener paces writes while preserving the deadlines the server
// sets on the underlying connection.
type transferListener struct {
	net.Listener
	pace time.Duration
}

func (l transferListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &slowLinkConn{Conn: c, pace: l.pace}, nil
}

type slowLinkConn struct {
	net.Conn
	pace time.Duration
}

func (c *slowLinkConn) Write(p []byte) (int, error) {
	written := 0
	for len(p) > 0 {
		time.Sleep(c.pace)
		n, err := c.Conn.Write(p[:min(len(p), 4<<10)])
		written += n
		p = p[n:]
		if err != nil {
			return written, err
		}
	}
	return written, nil
}

// transferPipeListener pairs HTTP clients and the server over net.Pipe.
// A paused reader blocks the server's writes without any TCP buffering, and
// net.Pipe still honours the write deadlines set by the HTTP server.
type transferPipeListener struct {
	accept chan net.Conn
	done   <-chan struct{}
	stop   context.CancelFunc
}

func (l *transferPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.accept:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (l *transferPipeListener) Close() error {
	l.stop()
	return nil
}

func (l *transferPipeListener) Addr() net.Addr {
	// The dialler ignores this address, but the HTTP Host guard requires loopback.
	return &net.IPAddr{IP: net.IPv4(127, 0, 0, 1)}
}

func (l *transferPipeListener) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	var err error
	select {
	case l.accept <- server:
		return client, nil
	case <-ctx.Done():
		err = ctx.Err()
	case <-l.done:
		err = net.ErrClosed
	}
	client.Close()
	server.Close()
	return nil, err
}

// pacedReader yields chunk bytes per call, sleeping every between calls and
// once for stall when it has passed stallAt bytes.
type pacedReader struct {
	data    []byte
	chunk   int
	every   time.Duration
	stallAt int
	stall   time.Duration
	off     int
	stalled bool
}

func (p *pacedReader) Read(b []byte) (int, error) {
	if p.off >= len(p.data) {
		return 0, io.EOF
	}
	if p.off > 0 {
		if p.stallAt > 0 && !p.stalled && p.off >= p.stallAt {
			p.stalled = true
			time.Sleep(p.stall)
		} else {
			time.Sleep(p.every)
		}
	}
	n := min(p.chunk, len(b), len(p.data)-p.off)
	copy(b, p.data[p.off:p.off+n])
	p.off += n
	return n, nil
}

// TestSnapshotTransferDeadlines runs the server with its timeouts scaled
// down and the handler moving its deadlines transferTimeout ahead after
// every 4 KiB (in production: 30s after every 1 MiB). A transfer several
// timeouts long that keeps moving completes; a peer that stalls is dropped.
func TestSnapshotTransferDeadlines(t *testing.T) {
	const transferTimeout = 500 * time.Millisecond
	src := newSnapEnv(t, snapEnvOpts{})
	src.seedBulk()
	big := src.exportOK()
	if len(big) < 128<<10 {
		t.Fatalf("bulk snapshot is %d bytes, want over 128 KiB", len(big))
	}
	// 4 KiB every 50 ms: big takes over 3 timeouts to send or receive.
	const chunk, every = 4 << 10, 50 * time.Millisecond
	if d := time.Duration(len(big)/chunk) * every; d < 3*transferTimeout {
		t.Fatalf("a paced transfer takes %v, want over %v", d, 3*transferTimeout)
	}

	serve := func(t *testing.T, e *snapEnv, linkPace time.Duration, stallDownload bool) (string, *http.Client) {
		t.Helper()
		e.api.snap.idle = transferTimeout
		e.api.snap.step = 4 << 10
		transport := &http.Transport{DisableCompression: true, DisableKeepAlives: true}
		var srv *httptest.Server
		if stallDownload {
			ctx, stop := context.WithCancel(context.Background())
			link := &transferPipeListener{accept: make(chan net.Conn), done: ctx.Done(), stop: stop}
			srv = &httptest.Server{Listener: link, Config: &http.Server{Handler: e.h}}
			transport.DialContext = link.dial
		} else {
			srv = httptest.NewUnstartedServer(e.h)
			if linkPace > 0 {
				srv.Listener = transferListener{Listener: srv.Listener, pace: linkPace}
			}
		}
		srv.Config.ReadHeaderTimeout = transferTimeout
		srv.Config.ReadTimeout = transferTimeout
		srv.Config.WriteTimeout = transferTimeout
		if stallDownload {
			// Only the handler's deadline should expire during the pause.
			srv.Config.WriteTimeout = 10 * transferTimeout
		}
		srv.Start()
		t.Cleanup(srv.Close)
		client := &http.Client{Transport: transport}
		t.Cleanup(client.CloseIdleConnections)
		return srv.URL, client
	}
	upload := func(t *testing.T, url string, client *http.Client, body *pacedReader) (*http.Response, error) {
		t.Helper()
		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url+snapImportPath+"?rules=keep", body)
		if err != nil {
			t.Fatal(err)
		}
		req.ContentLength = int64(len(body.data))
		req.Header.Set("Content-Type", "application/gzip")
		req.Header.Set(workspace.HeaderCSRF, "1")
		return client.Do(req)
	}
	// download reads the export, pausing every between reads (or not at all
	// when every is 0) and once for 3 timeouts at stallAt bytes.
	download := func(t *testing.T, url string, client *http.Client, every time.Duration, stallAt int) ([]byte, error) {
		t.Helper()
		resp, err := client.Get(url + snapExportPath)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("export status = %d", resp.StatusCode)
		}
		var out bytes.Buffer
		buf := make([]byte, chunk)
		stalled := false
		for {
			n, err := resp.Body.Read(buf)
			out.Write(buf[:n])
			if errors.Is(err, io.EOF) {
				return out.Bytes(), nil
			}
			if err != nil {
				return out.Bytes(), err
			}
			if stallAt > 0 && !stalled && out.Len() >= stallAt {
				stalled = true
				time.Sleep(3 * transferTimeout)
			} else if every > 0 {
				time.Sleep(every)
			}
		}
	}

	t.Run("slow upload completes", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		url, client := serve(t, e, 0, false)
		start := time.Now()
		resp, err := upload(t, url, client, &pacedReader{data: big, chunk: chunk, every: every})
		if err != nil {
			t.Fatalf("upload: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("slow upload status = %d (%s)", resp.StatusCode, body)
		}
		if d := time.Since(start); d < 3*transferTimeout {
			t.Fatalf("upload took %v, under 3 timeouts: the test proves nothing", d)
		}
		if e.ws.State() != workspace.StateSnapshot || e.ws.ActiveSeries() != bulkSeries {
			t.Errorf("after the upload: %v, %d series", e.ws.State(), e.ws.ActiveSeries())
		}
	})

	t.Run("stalled upload is dropped", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seed()
		url, client := serve(t, e, 0, false)
		resp, err := upload(t, url, client, &pacedReader{data: big, chunk: chunk, every: every, stallAt: 16 << 10, stall: 3 * transferTimeout})
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				t.Fatalf("a stalled upload was accepted (%s)", body)
			}
		}
		waitFor(t, "the stalled import to end", func() bool { return e.opCount("import", "canceled") == 1 })
		if e.ws.State() != workspace.StateLive || e.ws.ActiveSeries() != 0 {
			t.Errorf("after a dropped import: %v, %d series, want live and empty", e.ws.State(), e.ws.ActiveSeries())
		}
	})

	t.Run("slow download completes", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seedBulk()
		// The link carries 4 KiB per every, so the server's writes, not the
		// kernel's buffers, set the pace.
		url, client := serve(t, e, every, false)
		start := time.Now()
		got, err := download(t, url, client, 0, 0)
		if err != nil {
			t.Fatalf("download after %d bytes: %v", len(got), err)
		}
		if d := time.Since(start); d < 3*transferTimeout {
			t.Fatalf("download took %v, under 3 timeouts: the test proves nothing", d)
		}
		lines := gunzipLines(t, got)
		if want := `{"type":"end","series":` + strconv.Itoa(bulkSeries); !strings.HasPrefix(lines[len(lines)-1], want) {
			t.Errorf("download ends %q, want the end record", lines[len(lines)-1])
		}
		waitFor(t, "the export to be counted", func() bool { return e.opCount("export", "ok") == 1 })
	})

	t.Run("stalled download is dropped", func(t *testing.T) {
		e := newSnapEnv(t, snapEnvOpts{})
		e.seedBulk()
		url, client := serve(t, e, 0, true)
		const stallAt = 16 << 10
		got, err := download(t, url, client, every, stallAt)
		if err == nil {
			t.Fatalf("a stalled download completed with %d bytes", len(got))
		}
		if len(got) < stallAt {
			t.Fatalf("download failed after %d bytes, before the client stalled: %v", len(got), err)
		}
		waitFor(t, "the stalled export to end", func() bool { return e.opCount("export", "canceled") == 1 })
	})
}

// TestSnapshotMaxBytesFlagHonouredOnExportAndImport checks that configuring
// SnapshotMaxBytes governs both export and import through the real HTTP
// handlers and Workspace without touching internal handler overrides.
func TestSnapshotMaxBytesFlagHonouredOnExportAndImport(t *testing.T) {
	seedOver1MiB := func(e *snapEnv) {
		e.t.Helper()
		pad := strings.Repeat("x", 300)
		recs := make([]pipeline.SeriesRecord, 0, 1000)
		for i := range 4000 {
			recs = append(recs, pipeline.SeriesRecord{
				Labels: []pipeline.LabelPair{
					{Name: "__name__", Value: "snap_cap_requests_total"},
					{Name: "pad", Value: pad},
					{Name: "series", Value: strconv.Itoa(i)},
				},
				SampleCount: 1,
				HasNonStale: true,
			})
			if len(recs) == cap(recs) {
				seedBatch(e.t, e.ws, pipeline.ProtocolPRW2, snapT0, recs)
				recs = recs[:0]
			}
		}
	}

	// Export a > 1 MiB decompressed snapshot (~1.4 MiB) from a 4 MiB instance.
	src := newSnapEnv(t, snapEnvOpts{snapshotMaxBytes: 4 << 20})
	src.seed()
	seedOver1MiB(src)
	big := src.exportOK()

	// The same 4 MiB instance can re-import its own export.
	recSelf := src.importFile(big, "?rules=keep")
	if recSelf.Code != http.StatusOK {
		t.Fatalf("self re-import under 4 MiB status = %d (%s), want 200", recSelf.Code, recSelf.Body.String())
	}

	// A 1 MiB instance refuses both exporting and importing > 1 MiB decompressed.
	tight := newSnapEnv(t, snapEnvOpts{snapshotMaxBytes: config.MinSnapshotMaxBytes})
	tight.seed()
	seedOver1MiB(tight)
	expTight := tight.do(http.MethodGet, snapExportPath, nil)
	if expTight.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("1 MiB export status = %d (%s), want 413", expTight.Code, expTight.Body.String())
	}
	if cd := expTight.Header().Get("Content-Disposition"); cd != "" {
		t.Errorf("refused export carries Content-Disposition %q", cd)
	}
	if n := tight.opCount("export", "too_large"); n != 1 {
		t.Errorf("export too_large count = %d, want 1", n)
	}

	impTight := tight.importFile(big, "?rules=keep")
	if impTight.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("1 MiB import status = %d (%s), want 413", impTight.Code, impTight.Body.String())
	}
	if tight.ws.State() != workspace.StateLive || tight.ws.ActiveSeries() != 0 {
		t.Errorf("workspace after rejected import: %v, %d series", tight.ws.State(), tight.ws.ActiveSeries())
	}
	if n := tight.opCount("import", "too_large"); n != 1 {
		t.Errorf("import too_large count = %d, want 1", n)
	}
}
