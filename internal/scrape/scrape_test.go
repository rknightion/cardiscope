// SPDX-License-Identifier: Apache-2.0

package scrape

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/snappy"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/rknightion/cardiscope/internal/catalogue"
	"github.com/rknightion/cardiscope/internal/config"
	"github.com/rknightion/cardiscope/internal/ingest"
	"github.com/rknightion/cardiscope/internal/limit"
	"github.com/rknightion/cardiscope/internal/pipeline"
	"github.com/rknightion/cardiscope/internal/workspace"
)

type fakeResolver struct {
	fn    func(ctx context.Context, network, host string) ([]netip.Addr, error)
	calls atomic.Int32
}

func (f *fakeResolver) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	f.calls.Add(1)
	return f.fn(ctx, network, host)
}

func TestSSRFBlockedIPv4CIDRsAndSupernetRules(t *testing.T) {
	polNoPriv, err := ParsePolicy([]string{"198.51.100.10", "exporter.example.com"}, false)
	if err != nil {
		t.Fatalf("ParsePolicy(allowPrivate=false) error = %v", err)
	}
	polPriv, err := ParsePolicy([]string{"198.51.100.10", "100.64.0.0/10", "127.0.0.1"}, true)
	if err != nil {
		t.Fatalf("ParsePolicy(allowPrivate=true with 100.64.0.0/10) error = %v", err)
	}

	// Construct RFC 1918 and RFC 7526 addresses via AddrFrom4.
	tier1 := []netip.Addr{
		netip.AddrFrom4([4]byte{0, 0, 0, 0}),
		netip.AddrFrom4([4]byte{0, 1, 2, 3}),
		netip.AddrFrom4([4]byte{100, 100, 100, 200}), // Alibaba metadata inside 100.64.0.0/10
		netip.AddrFrom4([4]byte{169, 254, 169, 254}), // IMDS
		netip.AddrFrom4([4]byte{169, 254, 170, 2}),   // ECS metadata
		netip.AddrFrom4([4]byte{192, 0, 0, 192}),     // Oracle metadata
		netip.AddrFrom4([4]byte{192, 88, 99, 1}),     // RFC 7526 6to4 relay
		netip.AddrFrom4([4]byte{224, 0, 0, 1}),       // multicast
		netip.AddrFrom4([4]byte{240, 0, 0, 1}),       // reserved
		netip.AddrFrom4([4]byte{255, 255, 255, 255}), // broadcast
	}
	for _, a := range tier1 {
		if got := polNoPriv.ClassifyIP(a); got != TierBlockedAlways {
			t.Errorf("ClassifyIP(%s) = %v, want TierBlockedAlways", a, got)
		}
		if err := polNoPriv.CheckIP(a, true); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=false) = %v, want ErrTargetBlocked", a, err)
		}
		if err := polPriv.CheckIP(a, true); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=true) = %v, want ErrTargetBlocked", a, err)
		}
	}

	// Tier 2 private IPv4 ranges.
	tier2Priv := []netip.Addr{
		netip.AddrFrom4([4]byte{10, 0, 0, 1}),
		netip.AddrFrom4([4]byte{172, 16, 0, 1}),
		netip.AddrFrom4([4]byte{172, 31, 255, 254}),
		netip.AddrFrom4([4]byte{192, 168, 1, 1}),
		netip.AddrFrom4([4]byte{100, 64, 0, 1}),
		netip.AddrFrom4([4]byte{198, 18, 0, 1}),
	}
	for _, a := range tier2Priv {
		if got := polNoPriv.ClassifyIP(a); got != TierPrivate {
			t.Errorf("ClassifyIP(%s) = %v, want TierPrivate", a, got)
		}
		if err := polNoPriv.CheckIP(a, false); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=false) = %v, want ErrTargetBlocked", a, err)
		}
		if err := polPriv.CheckIP(a, false); err != nil {
			t.Errorf("CheckIP(%s, allowPrivate=true) = %v, want nil", a, err)
		}
	}

	// Tier 2 loopback IPv4 ranges: require allowPrivate AND allowLoopback.
	for _, a := range []netip.Addr{
		netip.AddrFrom4([4]byte{127, 0, 0, 1}),
		netip.AddrFrom4([4]byte{127, 255, 255, 254}),
	} {
		if got := polPriv.ClassifyIP(a); got != TierLoopback {
			t.Errorf("ClassifyIP(%s) = %v, want TierLoopback", a, got)
		}
		if err := polNoPriv.CheckIP(a, true); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=false) = %v, want ErrTargetBlocked", a, err)
		}
		if err := polPriv.CheckIP(a, false); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowLoopback=false) = %v, want ErrTargetBlocked", a, err)
		}
		if err := polPriv.CheckIP(a, true); err != nil {
			t.Errorf("CheckIP(%s, allowPrivate=true, allowLoopback=true) = %v, want nil", a, err)
		}
	}

	// Tier 3 allowed RFC 5737 documentation IPv4 addresses.
	for _, a := range []netip.Addr{
		netip.MustParseAddr("192.0.2.10"),
		netip.MustParseAddr("198.51.100.10"),
		netip.MustParseAddr("203.0.113.10"),
	} {
		if got := polNoPriv.ClassifyIP(a); got != TierAllowed {
			t.Errorf("ClassifyIP(%s) = %v, want TierAllowed", a, got)
		}
		if err := polNoPriv.CheckIP(a, false); err != nil {
			t.Errorf("CheckIP(%s) = %v, want nil", a, err)
		}
	}

	// Startup rejection of RFC 7526 and narrow Tier 1 metadata CIDR.
	relayCIDR := netip.PrefixFrom(netip.AddrFrom4([4]byte{192, 88, 99, 0}), 24).String()
	if _, err := ParsePolicy([]string{relayCIDR}, true); err == nil {
		t.Errorf("ParsePolicy(%s, allowPrivate=true) succeeded, want Tier 1 rejection", relayCIDR)
	}
	if _, err := ParsePolicy([]string{"100.100.100.200/32"}, true); err == nil {
		t.Error("ParsePolicy(100.100.100.200/32, allowPrivate=true) succeeded, want Tier 1 rejection")
	}
	if _, err := ParsePolicy([]string{"169.254.0.0/16"}, true); err == nil {
		t.Error("ParsePolicy(169.254.0.0/16, allowPrivate=true) succeeded, want Tier 1 rejection")
	}
	if _, err := ParsePolicy([]string{"100.64.0.0/10"}, false); err == nil {
		t.Error("ParsePolicy(100.64.0.0/10, allowPrivate=false) succeeded, want Tier 2 rejection")
	}
	// ValidateURL rejects 100.100.100.200 even when 100.64.0.0/10 supernet is allowlisted!
	if _, err := polPriv.ValidateURL("http://100.100.100.200/metrics"); !errors.Is(err, ErrTargetBlocked) {
		t.Errorf("ValidateURL(100.100.100.200 inside 100.64.0.0/10) = %v, want ErrTargetBlocked", err)
	}
	if _, err := polPriv.ValidateURL("http://100.64.0.1/metrics"); err != nil {
		t.Errorf("ValidateURL(100.64.0.1 inside 100.64.0.0/10) = %v, want nil", err)
	}
}

func TestSSRFBlockedIPv6AndMappedTunnelCIDRs(t *testing.T) {
	polNoPriv, err := ParsePolicy([]string{"2001:db8::/32"}, false)
	if err != nil {
		t.Fatalf("ParsePolicy(v6 allowPrivate=false) error = %v", err)
	}
	polPriv, err := ParsePolicy([]string{"2001:db8::/32", "fc00::/7", "::1/128"}, true)
	if err != nil {
		t.Fatalf("ParsePolicy(v6 allowPrivate=true with fc00::/7) error = %v", err)
	}

	tier1V6 := []string{
		"::",
		"::169.254.169.254",
		"fd00:ec2::254",
		"fe80::1",
		"fe80::1%eth0",
		"ff02::1",
		"::ffff:169.254.169.254",
		"::ffff:0:169.254.169.254",
		"64:ff9b::169.254.169.254",
		"64:ff9b:1::0a00:0001",
		"2001:0:a9fe:a9fe::1",
		"2001:10::1",
		"2001:20::1",
		"2002:a9fe:a9fe::1",
		"100::1",
		"fec0::1",
		"1000::1",
		"4000::1",
	}
	for _, raw := range tier1V6 {
		addr := netip.MustParseAddr(raw)
		if got := polNoPriv.ClassifyIP(addr); got != TierBlockedAlways {
			t.Errorf("ClassifyIP(%s) = %v, want TierBlockedAlways", raw, got)
		}
		if err := polNoPriv.CheckIP(addr, true); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=false) = %v, want ErrTargetBlocked", raw, err)
		}
		if err := polPriv.CheckIP(addr, true); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=true) = %v, want ErrTargetBlocked", raw, err)
		}
	}

	// Tier 2 private IPv6 + IPv4-mapped RFC 1918.
	tier2V6 := []string{
		"fc00::1",
		"fd12:3456::1",
		"2001:2::1",
		"::ffff:0a00:0001",
	}
	for _, raw := range tier2V6 {
		addr := netip.MustParseAddr(raw)
		if got := polNoPriv.ClassifyIP(addr); got != TierPrivate {
			t.Errorf("ClassifyIP(%s) = %v, want TierPrivate", raw, got)
		}
		if err := polNoPriv.CheckIP(addr, false); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowPrivate=false) = %v, want ErrTargetBlocked", raw, err)
		}
		if err := polPriv.CheckIP(addr, false); err != nil {
			t.Errorf("CheckIP(%s, allowPrivate=true) = %v, want nil", raw, err)
		}
	}

	// Tier 2 loopback IPv6 + IPv4-mapped loopback.
	for _, raw := range []string{"::1", "::ffff:127.0.0.1"} {
		addr := netip.MustParseAddr(raw)
		if got := polPriv.ClassifyIP(addr); got != TierLoopback {
			t.Errorf("ClassifyIP(%s) = %v, want TierLoopback", raw, got)
		}
		if err := polPriv.CheckIP(addr, false); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("CheckIP(%s, allowLoopback=false) = %v, want ErrTargetBlocked", raw, err)
		}
		if err := polPriv.CheckIP(addr, true); err != nil {
			t.Errorf("CheckIP(%s, allowLoopback=true) = %v, want nil", raw, err)
		}
	}

	// Tier 3 allowed RFC 3849 IPv6.
	if got := polNoPriv.ClassifyIP(netip.MustParseAddr("2001:db8::1")); got != TierAllowed {
		t.Errorf("ClassifyIP(2001:db8::1) = %v, want TierAllowed", got)
	}

	// ValidateURL rejects fd00:ec2::254 even when fc00::/7 supernet is allowlisted,
	// and accepts fc00::1 and ::1.
	if _, err := polPriv.ValidateURL("http://[fd00:ec2::254]/metrics"); !errors.Is(err, ErrTargetBlocked) {
		t.Errorf("ValidateURL(fd00:ec2::254 inside fc00::/7) = %v, want ErrTargetBlocked", err)
	}
	if _, err := polPriv.ValidateURL("http://[fc00::1]/metrics"); err != nil {
		t.Errorf("ValidateURL(fc00::1) = %v, want nil", err)
	}
	vLoop, err := polPriv.ValidateURL("http://[::1]:9100/metrics")
	if err != nil || !vLoop.AllowLoopback {
		t.Errorf("ValidateURL([::1]:9100) = (%+v, %v), want AllowLoopback=true", vLoop, err)
	}

	// Startup rejections for Tier 1 / overly broad IPv6 CIDRs.
	for _, bad := range []string{
		"fe80::/10",
		"64:ff9b::/96",
		"2001::/32",
		"2002::/16",
		"::/96",
		"fd00:ec2::254/128",
		"4000::/16",
		"2000::/8",
		"2001::/15",
	} {
		if _, err := ParsePolicy([]string{bad}, true); err == nil {
			t.Errorf("ParsePolicy(%q, true) succeeded, want rejection", bad)
		}
	}
	if _, err := ParsePolicy([]string{"fc00::/7"}, false); err == nil {
		t.Error("ParsePolicy(fc00::/7, false) succeeded, want rejection")
	}
}

func TestAllowlistAndURLParserBypasses(t *testing.T) {
	// Startup allowlist rejections.
	for _, bad := range []string{
		"",
		"*",
		"*.com",
		"*.*.example.com",
		"foo*.example.com",
		"http://allowed.example.com",
		"allowed.example.com/metrics",
		"allowed.example.com:080",
		"allowed.example.com:0",
		"allowed.example.com:65536",
		"allowed.example.com.",
		".allowed.example.com",
		"allowed..example.com",
		"allowed%2eexample.com",
		"198.51.100.0/7",
		"2001:db8::/15",
		"127.1",
		"0177.0.0.1",
		"2130706433",
		"0x7f000001",
		"exämple.com",
	} {
		if _, err := ParsePolicy([]string{bad}, true); err == nil {
			t.Errorf("ParsePolicy(%q) succeeded, want error", bad)
		}
	}

	pol, err := ParsePolicy([]string{"allowed.example.com:9100", "*.staging.example.com", "198.51.100.10"}, false)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}

	// Empty URL returns ErrInvalidURL (400).
	if _, err := pol.ValidateURL(""); !errors.Is(err, ErrInvalidURL) {
		t.Errorf("ValidateURL('') = %v, want ErrInvalidURL", err)
	}

	// Programmatic userinfo URL (avoids literal credential URL syntax in source).
	userinfoURL := "http://" + "user" + ":" + "pass" + "@allowed.example.com:9100/metrics"

	bypassVectors := []string{
		"file:///etc/passwd",
		"gopher://127.0.0.1:6379/",
		userinfoURL,
		`http://allowed.example.com\@evil.example.com/metrics`,
		"http://allowed.example.com.:9100/metrics",
		"http://allowed%2eexample.com:9100/metrics",
		"http://127.1/metrics",
		"http://0177.0.0.1/metrics",
		"http://0x7f000001/metrics",
		"http://2130706433/metrics",
		"http://[::ffff:127.0.0.1]/metrics",
		"http://exämple.com/metrics",
		"http://allowed.example.com:080/metrics",
		"http://allowed.example.com:9100/metrics\r\nX-Inject: 1",
		"http://allowed.example.com:9100/metrics%00",
		"http://allowed.example.com:9100/metrics?a=1%0d%0a",
		"http://allowed.example.com:9100/metrics#frag",
		"http://allowed.example.com:8080/metrics", // wrong pinned port
		"http://staging.example.com/metrics",      // bare apex must not match *.staging.example.com
		"http://evil.example.com/metrics",         // un-allowlisted host
		"http://allowed.example.com:9100/" + strings.Repeat("a", config.ScrapeMaxURLBytes),
	}
	for _, raw := range bypassVectors {
		if _, err := pol.ValidateURL(raw); !errors.Is(err, ErrTargetBlocked) {
			t.Errorf("ValidateURL(%q) = %v, want ErrTargetBlocked", raw, err)
		}
	}

	// Valid uppercase host case-folds and canonicalises; IPv4-mapped IPv6 unmaps in Canonical;
	// default port is omitted and empty path normalises to "/".
	v1, err := pol.ValidateURL("HTTP://ALLOWED.example.com:9100/metrics?a=1")
	if err != nil {
		t.Fatalf("ValidateURL(uppercase allowed) error = %v", err)
	}
	if v1.Canonical != "http://allowed.example.com:9100/metrics?a=1" {
		t.Errorf("Canonical = %q, want http://allowed.example.com:9100/metrics?a=1", v1.Canonical)
	}

	v2, err := pol.ValidateURL("https://node1.staging.example.com:443")
	if err != nil {
		t.Fatalf("ValidateURL(wildcard default port) error = %v", err)
	}
	if v2.Canonical != "https://node1.staging.example.com/" {
		t.Errorf("Canonical = %q, want https://node1.staging.example.com/", v2.Canonical)
	}

	v3, err := pol.ValidateURL("http://[::ffff:198.51.100.10]:80")
	if err != nil {
		t.Fatalf("ValidateURL(v4-mapped allowed) error = %v", err)
	}
	if v3.Canonical != "http://198.51.100.10/" || !v3.IsIP || v3.Addr != netip.MustParseAddr("198.51.100.10") {
		t.Errorf("v4-mapped canonical = %+v, want http://198.51.100.10/", v3)
	}

	// Pre-DNS exfiltration guard: un-allowlisted hostnames fail in ValidateURL with 0 DNS calls.
	res := &fakeResolver{
		fn: func(_ context.Context, _, _ string) ([]netip.Addr, error) {
			t.Error("Resolver.LookupNetIP must not be called for un-allowlisted hostnames")
			return nil, errors.New("unexpected lookup")
		},
	}
	mgr := NewManager(ManagerOptions{Policy: pol, Resolver: res})
	defer mgr.Close()
	_, err = mgr.ScrapeOnce(context.Background(), TargetSink{Recorder: pipeline.NopRecorder{}}, "http://exfil.evil.example.com/metrics")
	if !errors.Is(err, ErrTargetBlocked) {
		t.Fatalf("ScrapeOnce(un-allowlisted) err = %v, want ErrTargetBlocked", err)
	}
	if res.calls.Load() != 0 {
		t.Fatalf("LookupNetIP calls = %d, want 0", res.calls.Load())
	}
}

func TestDNSRebindingPoisonedRRsetLoopbackIsolationAndFailover(t *testing.T) {
	// (a) Alternating DNS rebinding: LookupNetIP returns [198.51.100.10] on call 1
	// and [169.254.169.254] on call 2; single-resolution DialContext calls LookupNetIP
	// once, dials literal 198.51.100.10, and preserves TLS SNI + HTTP Host header.
	t.Run("single-lookup alternating DNS rebind preserves Host and TLS SNI", func(t *testing.T) {
		cert, pool := selfSignedCertForHost(t, "rebind.example.com")
		var gotHost, gotSNI string
		var mu sync.Mutex
		srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mu.Lock()
			gotHost = r.Host
			if r.TLS != nil {
				gotSNI = r.TLS.ServerName
			}
			mu.Unlock()
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "rebind_ok 1\n")
		}))
		srv.TLS = &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
		srv.StartTLS()
		defer srv.Close()

		_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
		pol, err := ParsePolicy([]string{"rebind.example.com:" + portStr}, false)
		if err != nil {
			t.Fatalf("ParsePolicy error = %v", err)
		}
		target, err := pol.ValidateURL("https://rebind.example.com:" + portStr + "/metrics")
		if err != nil {
			t.Fatalf("ValidateURL error = %v", err)
		}

		res := &fakeResolver{}
		res.fn = func(_ context.Context, _, _ string) ([]netip.Addr, error) {
			if res.calls.Load() == 1 {
				return []netip.Addr{netip.MustParseAddr("198.51.100.10")}, nil
			}
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		}

		c := newClientWithOverrides(ClientOptions{
			Policy:      pol,
			Limiter:     ingest.NewLimiter(),
			ScrapePoolA: limit.NewBytePool(config.ScrapePoolABytes),
			Resolver:    res,
		}, clientTestOverrides{rootCAs: pool})

		var dialledLiteral string
		c.dialRaw = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if err := c.rawDialer.Control(network, addr, nil); err != nil {
				return nil, err
			}
			dialledLiteral = addr
			return (&net.Dialer{}).DialContext(ctx, "tcp4", srv.Listener.Addr().String())
		}

		batch, poolB, err := c.FetchAndParse(context.Background(), target)
		if poolB > 0 {
			c.limiter.PoolB.Release(poolB)
		}
		if err != nil {
			t.Fatalf("FetchAndParse error = %v", err)
		}
		if len(batch.Series) != 1 {
			t.Fatalf("series = %d, want 1", len(batch.Series))
		}
		if res.calls.Load() != 1 {
			t.Errorf("LookupNetIP calls = %d, want 1", res.calls.Load())
		}
		if dialledLiteral != "198.51.100.10:"+portStr {
			t.Errorf("dialled literal = %q, want 198.51.100.10:%s", dialledLiteral, portStr)
		}
		mu.Lock()
		if gotHost != "rebind.example.com:"+portStr || gotSNI != "rebind.example.com" {
			t.Errorf("Host=%q SNI=%q, want rebind.example.com:%s / rebind.example.com", gotHost, gotSNI, portStr)
		}
		mu.Unlock()
	})

	// (b) Poisoned multi-answer RRset, (c) > 16 DNS answers, and (d) DNS hostname resolving to loopback.
	t.Run("poisoned RRset, >16 addrs, and hostname->loopback isolation", func(t *testing.T) {
		pol, err := ParsePolicy([]string{"exporter.example.com", "127.0.0.1"}, true)
		if err != nil {
			t.Fatalf("ParsePolicy error = %v", err)
		}
		target, err := pol.ValidateURL("http://exporter.example.com/metrics")
		if err != nil {
			t.Fatalf("ValidateURL error = %v", err)
		}

		seventeen := make([]netip.Addr, config.ScrapeMaxDNSAddrs+1)
		for i := range seventeen {
			seventeen[i] = netip.AddrFrom4([4]byte{198, 51, 100, byte(i + 1)})
		}

		cases := []struct {
			name  string
			addrs []netip.Addr
		}{
			{"poisoned RRset with IMDS", []netip.Addr{netip.MustParseAddr("198.51.100.10"), netip.MustParseAddr("169.254.169.254")}},
			{"17 DNS answers (>16 cap)", seventeen},
			{"DNS hostname resolving to 127.0.0.1 even with allowPrivate+loopback rule", []netip.Addr{netip.MustParseAddr("127.0.0.1")}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var dialCalls atomic.Int32
				res := &fakeResolver{
					fn: func(_ context.Context, _, _ string) ([]netip.Addr, error) {
						return tc.addrs, nil
					},
				}
				c := NewClient(ClientOptions{
					Policy:      pol,
					Limiter:     ingest.NewLimiter(),
					ScrapePoolA: limit.NewBytePool(config.ScrapePoolABytes),
					Resolver:    res,
				})
				c.dialRaw = func(ctx context.Context, network, addr string) (net.Conn, error) {
					dialCalls.Add(1)
					return c.rawDialer.DialContext(ctx, network, addr)
				}
				_, _, err := c.FetchAndParse(context.Background(), target)
				if !errors.Is(err, ErrTargetBlocked) {
					t.Fatalf("FetchAndParse err = %v, want ErrTargetBlocked", err)
				}
				if dialCalls.Load() != 0 {
					t.Fatalf("dial attempts = %d, want 0", dialCalls.Load())
				}
			})
		}
	})

	// (e) 2-address sequential failover: addr 1 times out at dialAddrTimeout, addr 2 succeeds inside dialTimeout.
	t.Run("2-address sequential failover inside aggregate dial budget", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "failover_ok 1\n")
		}))
		defer srv.Close()

		_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
		pol, err := ParsePolicy([]string{"multi.example.com:" + portStr}, false)
		if err != nil {
			t.Fatalf("ParsePolicy error = %v", err)
		}
		target, err := pol.ValidateURL("http://multi.example.com:" + portStr + "/metrics")
		if err != nil {
			t.Fatalf("ValidateURL error = %v", err)
		}

		res := &fakeResolver{
			fn: func(_ context.Context, _, _ string) ([]netip.Addr, error) {
				return []netip.Addr{
					netip.MustParseAddr("198.51.100.10"),
					netip.MustParseAddr("198.51.100.11"),
				}, nil
			},
		}
		c := newClientWithOverrides(ClientOptions{
			Policy:      pol,
			Limiter:     ingest.NewLimiter(),
			ScrapePoolA: limit.NewBytePool(config.ScrapePoolABytes),
			Resolver:    res,
		}, clientTestOverrides{
			dialTimeout:     1 * time.Second,
			dialAddrTimeout: 120 * time.Millisecond,
		})

		var attempts []string
		var inflightDials atomic.Int32
		c.dialRaw = func(ctx context.Context, network, addr string) (net.Conn, error) {
			if inflightDials.Add(1) != 1 {
				t.Error("concurrent racing dial detected; DialContext must be strictly sequential")
			}
			defer inflightDials.Add(-1)
			attempts = append(attempts, addr)
			if strings.HasPrefix(addr, "198.51.100.10:") {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return (&net.Dialer{}).DialContext(ctx, "tcp4", srv.Listener.Addr().String())
		}

		batch, poolB, err := c.FetchAndParse(context.Background(), target)
		if poolB > 0 {
			c.limiter.PoolB.Release(poolB)
		}
		if err != nil {
			t.Fatalf("failover FetchAndParse err = %v", err)
		}
		if len(batch.Series) != 1 {
			t.Fatalf("series = %d, want 1", len(batch.Series))
		}
		if len(attempts) != 2 || !strings.HasPrefix(attempts[0], "198.51.100.10:") || !strings.HasPrefix(attempts[1], "198.51.100.11:") {
			t.Fatalf("attempts = %v, want sequential [198.51.100.10, 198.51.100.11]", attempts)
		}
	})
}

func TestRawSocketControlDefense(t *testing.T) {
	pol, err := ParsePolicy([]string{"198.51.100.10", "127.0.0.1"}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}
	c := NewClient(ClientOptions{Policy: pol})
	if err := c.rawDialer.Control("tcp4", "169.254.169.254:80", nil); !errors.Is(err, ErrTargetBlocked) {
		t.Errorf("Control(IMDS v4) = %v, want ErrTargetBlocked", err)
	}
	if err := c.rawDialer.Control("tcp6", "[::ffff:169.254.169.254]:80", nil); !errors.Is(err, ErrTargetBlocked) {
		t.Errorf("Control(IMDS v4-mapped v6) = %v, want ErrTargetBlocked", err)
	}
	if err := c.rawDialer.Control("tcp4", "198.51.100.10:9100", nil); err != nil {
		t.Errorf("Control(allowed RFC 5737) = %v, want nil", err)
	}
}

func TestRedirectBlockingAll3xxCodes(t *testing.T) {
	var pivotHits atomic.Int32
	pivot := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		pivotHits.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "leaked_metric 1\n")
	}))
	defer pivot.Close()

	codes := []int{
		http.StatusMovedPermanently,
		http.StatusFound,
		http.StatusSeeOther,
		http.StatusTemporaryRedirect,
		http.StatusPermanentRedirect,
	}
	for _, status := range codes {
		t.Run(fmt.Sprintf("HTTP_%d", status), func(t *testing.T) {
			redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, pivot.URL+"/latest/meta-data/", status)
			}))
			defer redirector.Close()

			_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(redirector.URL, "http://"))
			pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
			if err != nil {
				t.Fatalf("ParsePolicy error = %v", err)
			}
			target, err := pol.ValidateURL(redirector.URL + "/metrics")
			if err != nil {
				t.Fatalf("ValidateURL error = %v", err)
			}

			c := NewClient(ClientOptions{
				Policy:      pol,
				Limiter:     ingest.NewLimiter(),
				ScrapePoolA: limit.NewBytePool(config.ScrapePoolABytes),
			})
			_, _, err = c.FetchAndParse(context.Background(), target)
			if !errors.Is(err, ErrRedirectBlocked) {
				t.Fatalf("FetchAndParse on %d err = %v, want ErrRedirectBlocked", status, err)
			}
			if ErrorCode(err) != "scrape_redirect_blocked" {
				t.Errorf("ErrorCode = %q, want scrape_redirect_blocked", ErrorCode(err))
			}
		})
	}
	if pivotHits.Load() != 0 {
		t.Fatalf("redirect pivot received %d requests, want 0", pivotHits.Load())
	}
}

func TestGzipBombOversizedBodiesMediaAndEncoding(t *testing.T) {
	// Pre-build a < 16 KiB gzip bomb expanding to 16 MiB.
	var bombBuf bytes.Buffer
	gzw, _ := gzip.NewWriterLevel(&bombBuf, gzip.BestCompression)
	line := bytes.Repeat([]byte("# zero padding line\n"), 512) // ~10 KiB
	for written := 0; written < 16<<20; written += len(line) {
		_, _ = gzw.Write(line)
	}
	_ = gzw.Close()
	if bombBuf.Len() >= 64<<10 {
		t.Fatalf("expected small gzip bomb, got %d bytes", bombBuf.Len())
	}

	// Build a > 8 MiB compressed gzip stream (random bytes so gzip stays > 8 MiB on the wire).
	incompressible := make([]byte, 9<<20)
	_, _ = rand.Read(incompressible)
	var bigGzipBuf bytes.Buffer
	gzBig, _ := gzip.NewWriterLevel(&bigGzipBuf, gzip.NoCompression)
	_, _ = gzBig.Write(incompressible)
	_ = gzBig.Close()
	if bigGzipBuf.Len() <= config.ScrapeMaxCompressedBytes {
		t.Fatalf("expected > 8 MiB compressed gzip body, got %d bytes", bigGzipBuf.Len())
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/gzip-bomb":
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(bombBuf.Bytes())
		case "/big-identity":
			w.Header().Set("Content-Type", "text/plain")
			chunk := bytes.Repeat([]byte("# a\n"), 4096) // 16 KiB
			for written := 0; written < 9<<20; written += len(chunk) {
				_, _ = w.Write(chunk)
			}
		case "/big-gzip":
			// Stream without Content-Length (Transfer-Encoding: chunked) to exercise wireLimitReader.
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Encoding", "gzip")
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			_, _ = w.Write(bigGzipBuf.Bytes())
		case "/bad-enc-dup":
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Add("Content-Encoding", "gzip")
			w.Header().Add("Content-Encoding", "gzip")
			_, _ = io.WriteString(w, "up 1\n")
		case "/bad-enc-deflate":
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("Content-Encoding", "deflate")
			_, _ = io.WriteString(w, "up 1\n")
		case "/html":
			w.Header().Set("Content-Type", "text/html")
			_, _ = io.WriteString(w, "<html>nope</html>")
		case "/valid-gzip":
			w.Header().Set("Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8")
			w.Header().Set("Content-Encoding", "gzip")
			var buf bytes.Buffer
			gw := gzip.NewWriter(&buf)
			_, _ = io.WriteString(gw, "# TYPE demo_metric gauge\ndemo_metric{env=\"prod\"} 42\n# EOF\n")
			_ = gw.Close()
			_, _ = w.Write(buf.Bytes())
		}
	}))
	defer srv.Close()

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}
	limiter := ingest.NewLimiter()
	scrapePoolA := limit.NewBytePool(config.ScrapePoolABytes)
	c := NewClient(ClientOptions{
		Policy:      pol,
		Limiter:     limiter,
		ScrapePoolA: scrapePoolA,
	})

	cases := []struct {
		path    string
		wantErr error
	}{
		{"/gzip-bomb", ErrBodyTooLarge},
		{"/big-identity", ErrBodyTooLarge},
		{"/big-gzip", ErrBodyTooLarge},
		{"/bad-enc-dup", ErrFetchFailed},
		{"/bad-enc-deflate", ErrFetchFailed},
		{"/html", ErrUnsupportedMediaType},
	}
	for _, tc := range cases {
		t.Run(tc.path, func(t *testing.T) {
			target, err := pol.ValidateURL(srv.URL + tc.path)
			if err != nil {
				t.Fatalf("ValidateURL error = %v", err)
			}
			_, poolB, err := c.FetchAndParse(context.Background(), target)
			if poolB > 0 {
				limiter.PoolB.Release(poolB)
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("FetchAndParse(%s) err = %v, want %v", tc.path, err, tc.wantErr)
			}
			if scrapePoolA.GlobalUsed() != 0 || limiter.PoolB.GlobalUsed() != 0 {
				t.Fatalf("leaked permits after %s: ScrapePoolA=%d PoolB=%d",
					tc.path, scrapePoolA.GlobalUsed(), limiter.PoolB.GlobalUsed())
			}
		})
	}

	// Valid gzip OpenMetrics scrape succeeds and releases ScrapePoolA immediately.
	targetOK, err := pol.ValidateURL(srv.URL + "/valid-gzip")
	if err != nil {
		t.Fatalf("ValidateURL error = %v", err)
	}
	batch, poolB, err := c.FetchAndParse(context.Background(), targetOK)
	if err != nil {
		t.Fatalf("valid gzip scrape error = %v", err)
	}
	if scrapePoolA.GlobalUsed() != 0 {
		t.Errorf("ScrapePoolA used after parse = %d, want 0", scrapePoolA.GlobalUsed())
	}
	if poolB > 0 {
		limiter.PoolB.Release(poolB)
	}
	if len(batch.Series) != 1 {
		t.Fatalf("series = %d, want 1", len(batch.Series))
	}
}

func TestScrapePoolADisjointFromWritePools(t *testing.T) {
	saturated := make(chan struct{})
	release := make(chan struct{})

	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		flusher, _ := w.(http.Flusher)
		chunk := bytes.Repeat([]byte("# comment padding line for scrape pool saturation\n"), 1024)
		written := 0
		for written+len(chunk) < int(config.ScrapePoolABytes)-64*1024 {
			_, _ = w.Write(chunk)
			written += len(chunk)
		}
		if flusher != nil {
			flusher.Flush()
		}
		select {
		case <-saturated:
		default:
			close(saturated)
		}
		<-release
		_, _ = io.WriteString(w, "up 1\n")
	}))
	defer slowSrv.Close()
	defer close(release)

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(slowSrv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}
	target, err := pol.ValidateURL(slowSrv.URL + "/metrics")
	if err != nil {
		t.Fatalf("ValidateURL error = %v", err)
	}

	limiter := ingest.NewLimiter()
	scrapePoolA := limit.NewBytePool(config.ScrapePoolABytes)
	c := NewClient(ClientOptions{
		Policy:      pol,
		Limiter:     limiter,
		ScrapePoolA: scrapePoolA,
	})

	scrapeDone := make(chan error, 1)
	go func() {
		_, poolB, fetchErr := c.FetchAndParse(context.Background(), target)
		if poolB > 0 {
			limiter.PoolB.Release(poolB)
		}
		scrapeDone <- fetchErr
	}()

	select {
	case <-saturated:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for slow scrape to fill ScrapePoolA")
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if scrapePoolA.GlobalUsed() >= 7<<20 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if scrapePoolA.GlobalUsed() < 7<<20 {
		t.Fatalf("ScrapePoolA used = %d, want >= 7 MiB saturation", scrapePoolA.GlobalUsed())
	}
	if limiter.PoolA.GlobalUsed() != 0 {
		t.Fatalf("limiter.PoolA used = %d during scrape, want 0 (must be disjoint)", limiter.PoolA.GlobalUsed())
	}

	bigBody := buildPaddedPRW1Snappy(2 << 20)
	// Two writes in a row while the scrape holds ScrapePoolA: neither may be
	// starved, because ingest pools are disjoint from the scrape pool.
	for i := range 2 {
		writeHandler := ingest.NewHandler(ingest.Options{
			Limiter:  limiter,
			Pipeline: &pipeline.Pipeline{},
			Resolver: ingest.NewStaticResolver(pipeline.NopRecorder{}),
		})
		req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(bigBody))
		req.Header.Set("Content-Type", ingest.ContentTypePRW1)
		req.Header.Set("Content-Encoding", "snappy")
		rec := httptest.NewRecorder()
		writeHandler.ServeHTTP(rec, req)
		if rec.Code != http.StatusNoContent {
			t.Fatalf("POST /api/v1/write #%d status = %d, want 204", i+1, rec.Code)
		}
	}
}

func TestSlowDripTarpitTimeoutsAndProxyEnvIgnore(t *testing.T) {
	// 1. Proxy-env ignore: set HTTP_PROXY and HTTPS_PROXY to a trap server.
	var proxyHits atomic.Int32
	trapProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusTeapot)
	}))
	defer trapProxy.Close()
	t.Setenv("HTTP_PROXY", trapProxy.URL)
	t.Setenv("HTTPS_PROXY", trapProxy.URL)
	t.Setenv("NO_PROXY", "")

	// 2. Slow-header and slow-drip tarpit server.
	tarpitRelease := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "text/plain")
			_, _ = io.WriteString(w, "proxy_ignore_ok 1\n")
		case "/slow-header":
			select {
			case <-tarpitRelease:
			case <-r.Context().Done():
			}
		case "/slow-drip":
			w.Header().Set("Content-Type", "text/plain")
			fl, _ := w.(http.Flusher)
			for range 50 {
				_, _ = io.WriteString(w, "#")
				if fl != nil {
					fl.Flush()
				}
				select {
				case <-tarpitRelease:
					return
				case <-r.Context().Done():
					return
				case <-time.After(30 * time.Millisecond):
				}
			}
		}
	}))
	defer srv.Close()
	defer close(tarpitRelease)

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}
	limiter := ingest.NewLimiter()
	scrapePoolA := limit.NewBytePool(config.ScrapePoolABytes)
	c := newClientWithOverrides(ClientOptions{
		Policy:      pol,
		Limiter:     limiter,
		ScrapePoolA: scrapePoolA,
	}, clientTestOverrides{
		responseHeaderTimeout: 120 * time.Millisecond,
		totalTimeout:          250 * time.Millisecond,
	})

	// Proxy ignore check.
	tOK, _ := pol.ValidateURL(srv.URL + "/ok")
	_, poolB, err := c.FetchAndParse(context.Background(), tOK)
	if poolB > 0 {
		limiter.PoolB.Release(poolB)
	}
	if err != nil {
		t.Fatalf("/ok scrape error = %v", err)
	}
	if proxyHits.Load() != 0 {
		t.Fatalf("HTTP_PROXY trap received %d requests, want 0", proxyHits.Load())
	}

	// Slow header timeout.
	tHdr, _ := pol.ValidateURL(srv.URL + "/slow-header")
	if _, _, err := c.FetchAndParse(context.Background(), tHdr); !errors.Is(err, ErrTimeout) {
		t.Fatalf("/slow-header err = %v, want ErrTimeout", err)
	}

	// Slow drip timeout.
	tDrip, _ := pol.ValidateURL(srv.URL + "/slow-drip")
	if _, _, err := c.FetchAndParse(context.Background(), tDrip); !errors.Is(err, ErrTimeout) {
		t.Fatalf("/slow-drip err = %v, want ErrTimeout", err)
	}
	if scrapePoolA.GlobalUsed() != 0 || limiter.PoolB.GlobalUsed() != 0 {
		t.Fatalf("leaked permits after tarpit: ScrapePoolA=%d PoolB=%d",
			scrapePoolA.GlobalUsed(), limiter.PoolB.GlobalUsed())
	}
}

func TestBackoffMath15sAnd3600sNegativeJitter(t *testing.T) {
	// 1. interval_seconds = 3600 with negative jitter must NEVER drop below 3600s.
	interval3600 := 3600 * time.Second
	for failures := 1; failures <= 10; failures++ {
		for _, j := range []float64{-1.0, -0.5, 0.0, 0.5, 1.0} {
			got := computeBackoffDelay(interval3600, failures, func() float64 { return j })
			if got < interval3600 {
				t.Fatalf("computeBackoffDelay(3600s, f=%d, j=%v) = %v, want >= 3600s", failures, j, got)
			}
			maxAllowed := interval3600 + interval3600/10
			if got > maxAllowed {
				t.Fatalf("computeBackoffDelay(3600s, f=%d, j=%v) = %v, want <= %v", failures, j, got, maxAllowed)
			}
		}
	}

	// 2. interval_seconds = 15 grows exponentially up to 5m ceiling and resets on 0 failures.
	wantBase := []time.Duration{
		15 * time.Second,  // 0 failures -> interval
		30 * time.Second,  // 1
		60 * time.Second,  // 2
		120 * time.Second, // 3
		240 * time.Second, // 4
		300 * time.Second, // 5 (capped at 5m)
		300 * time.Second, // 6 (capped at 5m)
		300 * time.Second, // 7 (capped at 5m)
	}
	for f, want := range wantBase {
		got := computeBackoffDelay(15*time.Second, f, func() float64 { return 0.0 })
		if got != want {
			t.Errorf("computeBackoffDelay(15s, f=%d, j=0) = %v, want %v", f, got, want)
		}
		if f > 0 {
			lo := computeBackoffDelay(15*time.Second, f, func() float64 { return -1.0 })
			hi := computeBackoffDelay(15*time.Second, f, func() float64 { return 1.0 })
			if lo != max(15*time.Second, want-want/10) || hi != want+want/10 {
				t.Errorf("computeBackoffDelay(15s, f=%d) jitter range [%v, %v], want [%v, %v]", f, lo, hi, want-want/10, want+want/10)
			}
		}
	}
}

func TestManagerLifecyclePurgePreservationCapsAndCleanup(t *testing.T) {
	baseGoroutines := runtime.NumGoroutine()

	var (
		gateMu     sync.Mutex
		blockSlow  bool
		slowHit    = make(chan struct{}, 4)
		slowCancel = make(chan struct{}, 4)
		okScrapes  atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/slow" {
			gateMu.Lock()
			shouldBlock := blockSlow
			gateMu.Unlock()
			if shouldBlock {
				select {
				case slowHit <- struct{}{}:
				default:
				}
				<-r.Context().Done()
				select {
				case slowCancel <- struct{}{}:
				default:
				}
				return
			}
		}
		okScrapes.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "mgr_test_metric{env=\"dev\"} 7\n")
	}))
	defer srv.Close()

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}

	mgr := NewManager(ManagerOptions{
		Policy:   pol,
		Limiter:  ingest.NewLimiter(),
		Pipeline: &pipeline.Pipeline{},
	})
	defer mgr.Close()

	sink := TargetSink{Recorder: pipeline.NopRecorder{}}

	// One-shot scrape succeeds.
	res, err := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/metrics")
	if err != nil || res.SeriesIngested != 1 || res.MetricsUpdated != 1 {
		t.Fatalf("ScrapeOnce = (%+v, %v), want 1 series / 1 metric", res, err)
	}

	// Interval target runs immediate first scrape and reports ok.
	st, err := mgr.AddTarget(sink, srv.URL+"/m1", 5*time.Second)
	if err != nil {
		t.Fatalf("AddTarget error = %v", err)
	}
	if mgr.ActiveTargets() != 1 {
		t.Fatalf("ActiveTargets = %d, want 1", mgr.ActiveTargets())
	}
	// Duplicate canonical URL returns ErrDuplicateTarget.
	if _, err := mgr.AddTarget(sink, srv.URL+"/m1", 10*time.Second); !errors.Is(err, ErrDuplicateTarget) {
		t.Fatalf("duplicate AddTarget err = %v, want ErrDuplicateTarget", err)
	}
	// Out-of-range interval returns ErrInvalidInterval.
	if _, err := mgr.AddTarget(sink, srv.URL+"/m2", 4*time.Second); !errors.Is(err, ErrInvalidInterval) {
		t.Fatalf("AddTarget(4s) err = %v, want ErrInvalidInterval", err)
	}

	// Wait for immediate first scrape to complete.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		list := mgr.ListTargets()
		if len(list) == 1 && list[0].ScrapesTotal >= 1 && list[0].LastStatus == "ok" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	list := mgr.ListTargets()
	if len(list) != 1 || list[0].LastStatus != "ok" || list[0].LastSeriesIngested != 1 {
		t.Fatalf("target status after first scrape = %+v", list)
	}

	// Reset (CancelInflight) aborts an in-flight scrape while preserving interval targets!
	gateMu.Lock()
	blockSlow = true
	gateMu.Unlock()
	onceErrCh := make(chan error, 1)
	go func() {
		_, onceErr := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/slow")
		onceErrCh <- onceErr
	}()
	select {
	case <-slowHit:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for slow ScrapeOnce to start")
	}
	mgr.CancelInflight()
	select {
	case err := <-onceErrCh:
		if !errors.Is(err, ErrCanceled) {
			t.Fatalf("ScrapeOnce after CancelInflight err = %v, want ErrCanceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cancelled ScrapeOnce to return")
	}
	// Interval target is preserved across CancelInflight.
	if got := len(mgr.ListTargets()); got != 1 {
		t.Fatalf("targets after CancelInflight = %d, want 1 preserved", got)
	}

	// Fill the remaining target cap, then verify one more fails with ErrTargetLimitExceeded.
	for i := 2; i <= config.ScrapeMaxTargets; i++ {
		if _, err := mgr.AddTarget(sink, fmt.Sprintf("%s/cap-%d", srv.URL, i), 10*time.Minute); err != nil {
			t.Fatalf("AddTarget #%d error = %v", i, err)
		}
	}
	if _, err := mgr.AddTarget(sink, srv.URL+"/cap-overflow", 10*time.Minute); !errors.Is(err, ErrTargetLimitExceeded) {
		t.Fatalf("AddTarget(over cap) err = %v, want ErrTargetLimitExceeded", err)
	}

	// DeleteTarget removes target and stops its goroutine.
	if err := mgr.DeleteTarget(context.Background(), st.ID); err != nil {
		t.Fatalf("DeleteTarget error = %v", err)
	}
	if err := mgr.DeleteTarget(context.Background(), st.ID); !errors.Is(err, ErrTargetNotFound) {
		t.Fatalf("second DeleteTarget err = %v, want ErrTargetNotFound", err)
	}

	// Close stops all remaining targets and cleans up cleanly; it is idempotent.
	mgr.Close()
	if mgr.ActiveTargets() != 0 || mgr.Inflight() != 0 {
		t.Fatalf("after Close: ActiveTargets=%d Inflight=%d, want 0/0", mgr.ActiveTargets(), mgr.Inflight())
	}
	if got := len(mgr.ListTargets()); got != 0 {
		t.Fatalf("ListTargets after Close = %d, want 0", got)
	}
	if _, err := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/metrics"); !errors.Is(err, ErrClosed) {
		t.Fatalf("ScrapeOnce after Close err = %v, want ErrClosed", err)
	}
	mgr.Close()
	mgr.Close()

	// Goroutine count returns near baseline.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if runtime.NumGoroutine() <= baseGoroutines+4 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if g := runtime.NumGoroutine(); g > baseGoroutines+6 {
		t.Errorf("goroutine count = %d, baseline = %d (possible leak)", g, baseGoroutines)
	}
}

type gatingRecorder struct {
	inner   pipeline.Recorder
	entered chan context.Context
	proceed chan struct{}
}

func (g *gatingRecorder) Record(
	ctx context.Context,
	eval pipeline.EvaluatedBatch,
	fwd pipeline.ForwardResult,
) (pipeline.RecordResult, error) {
	select {
	case g.entered <- ctx:
	default:
	}
	<-g.proceed
	return g.inner.Record(ctx, eval, fwd)
}

func TestPurgeCancellationPropagatesSynchronously(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = io.WriteString(w, "pre_purge_metric{env=\"dev\"} 1\n")
	}))
	defer srv.Close()

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}

	mgr := NewManager(ManagerOptions{
		Policy:   pol,
		Limiter:  ingest.NewLimiter(),
		Pipeline: &pipeline.Pipeline{},
	})
	defer mgr.Close()

	sess := workspace.New(workspace.Options{
		Config:        config.Defaults(),
		LifecycleHook: mgr,
	})
	defer sess.Close()

	// 1. One-shot ScrapeOnce: CancelInflight / Workspace.Reset must synchronously
	// cancel attemptCtx before returning so pre-purge batches cannot repopulate
	// Catalogue after Purge().
	t.Run("one-shot ScrapeOnce synchronous purge cancellation", func(t *testing.T) {
		for iter := range 20 {
			gate := &gatingRecorder{
				inner:   sess.Recorder(),
				entered: make(chan context.Context, 1),
				proceed: make(chan struct{}),
			}
			sink := TargetSink{Recorder: gate}

			errCh := make(chan error, 1)
			go func() {
				_, scErr := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/metrics")
				errCh <- scErr
			}()

			var attemptCtx context.Context
			select {
			case attemptCtx = <-gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatalf("iter %d: timed out waiting for ScrapeOnce to reach recorder", iter)
			}

			// Call Workspace.Reset() (which calls mgr.CancelInflight then clears Catalogue)
			// and immediately check attemptCtx.Err() with zero sleep or yield.
			sess.Reset()
			syncErr := attemptCtx.Err()
			close(gate.proceed)

			if !errors.Is(syncErr, context.Canceled) {
				t.Fatalf("iter %d: attemptCtx.Err() immediately after Workspace.Reset() = %v, want context.Canceled (asynchronous cancellation race)", iter, syncErr)
			}
			select {
			case scErr := <-errCh:
				if !errors.Is(scErr, ErrCanceled) {
					t.Fatalf("iter %d: ScrapeOnce err = %v, want ErrCanceled", iter, scErr)
				}
			case <-time.After(3 * time.Second):
				t.Fatalf("iter %d: timed out waiting for ScrapeOnce completion", iter)
			}
			if snap := sess.Catalogue.Summary(time.Now()); snap.CapturedSeries != 0 {
				t.Fatalf("iter %d: CapturedSeries after Purge = %d, want 0 (pre-purge scrape repopulated catalogue)", iter, snap.CapturedSeries)
			}
		}
	})

	// 2. Interval loop: CancelInflight / Workspace.Reset must synchronously cancel
	// the in-flight interval attemptCtx before returning while preserving the target.
	t.Run("interval loop synchronous purge cancellation", func(t *testing.T) {
		for iter := range 20 {
			gate := &gatingRecorder{
				inner:   sess.Recorder(),
				entered: make(chan context.Context, 1),
				proceed: make(chan struct{}),
			}
			sink := TargetSink{Recorder: gate}
			url := fmt.Sprintf("%s/interval-%d", srv.URL, iter)
			st, addErr := mgr.AddTarget(sink, url, 1*time.Hour)
			if addErr != nil {
				t.Fatalf("iter %d: AddTarget error = %v", iter, addErr)
			}

			var attemptCtx context.Context
			select {
			case attemptCtx = <-gate.entered:
			case <-time.After(3 * time.Second):
				t.Fatalf("iter %d: timed out waiting for interval target to reach recorder", iter)
			}

			sess.Reset()
			syncErr := attemptCtx.Err()
			close(gate.proceed)

			if !errors.Is(syncErr, context.Canceled) {
				_ = mgr.DeleteTarget(context.Background(), st.ID)
				t.Fatalf("iter %d: interval attemptCtx.Err() immediately after Workspace.Reset() = %v, want context.Canceled", iter, syncErr)
			}

			// Target stays registered across Purge, and deleting it waits cleanly for exit.
			if got := len(mgr.ListTargets()); got != 1 {
				t.Fatalf("iter %d: targets after Purge = %d, want 1 preserved", iter, got)
			}
			if delErr := mgr.DeleteTarget(context.Background(), st.ID); delErr != nil {
				t.Fatalf("iter %d: DeleteTarget error = %v", iter, delErr)
			}
			if snap := sess.Catalogue.Summary(time.Now()); snap.CapturedSeries != 0 {
				t.Fatalf("iter %d: CapturedSeries after interval Purge = %d, want 0", iter, snap.CapturedSeries)
			}
		}
	})
}

func selfSignedCertForHost(t *testing.T, host string) (tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: host},
		DNSNames:     []string{host},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create cert: %v", err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse cert: %v", err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
	}, pool
}

func buildPaddedPRW1Snappy(minCompressedBytes int) []byte {
	var raw []byte
	for i := range 8000 {
		var ts []byte
		var l1 []byte
		l1 = protowire.AppendTag(l1, 1, protowire.BytesType)
		l1 = protowire.AppendString(l1, "__name__")
		l1 = protowire.AppendTag(l1, 2, protowire.BytesType)
		l1 = protowire.AppendString(l1, "rw_non_starve_metric")
		ts = protowire.AppendTag(ts, 1, protowire.BytesType)
		ts = protowire.AppendBytes(ts, l1)

		var l2 []byte
		l2 = protowire.AppendTag(l2, 1, protowire.BytesType)
		l2 = protowire.AppendString(l2, "id")
		l2 = protowire.AppendTag(l2, 2, protowire.BytesType)
		l2 = protowire.AppendString(l2, pseudoRandomLabel(i, 360))
		ts = protowire.AppendTag(ts, 1, protowire.BytesType)
		ts = protowire.AppendBytes(ts, l2)

		var smp []byte
		smp = protowire.AppendTag(smp, 1, protowire.Fixed64Type)
		smp = protowire.AppendFixed64(smp, 0x3ff0000000000000)
		smp = protowire.AppendTag(smp, 2, protowire.VarintType)
		smp = protowire.AppendVarint(smp, 1700000000000)
		ts = protowire.AppendTag(ts, 2, protowire.BytesType)
		ts = protowire.AppendBytes(ts, smp)

		raw = protowire.AppendTag(raw, 1, protowire.BytesType)
		raw = protowire.AppendBytes(raw, ts)
		if len(raw) >= minCompressedBytes+512*1024 {
			break
		}
	}
	return snappy.Encode(nil, raw)
}

func pseudoRandomLabel(seed, n int) string {
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"
	x := uint64(seed)*6364136223846793005 + 1442695040888963407
	buf := make([]byte, n)
	for i := range buf {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
		buf[i] = alphabet[x%uint64(len(alphabet))]
	}
	return strconv.Itoa(seed) + "_" + string(buf)
}

func TestScrapeManagerExcludesRefusedSeriesAndMetrics(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		switch r.URL.Path {
		case "/mixed":
			_, _ = io.WriteString(w, "seed_mgr_total{id=\"1\"} 2\nrefused_mgr_total{id=\"1\"} 1\n")
		case "/all-refused":
			_, _ = io.WriteString(w, "refused_mgr_only{id=\"1\"} 1\nrefused_mgr_only{id=\"2\"} 2\n")
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	_, portStr, _ := net.SplitHostPort(strings.TrimPrefix(srv.URL, "http://"))
	pol, err := ParsePolicy([]string{"127.0.0.1:" + portStr}, true)
	if err != nil {
		t.Fatalf("ParsePolicy error = %v", err)
	}

	bcfg := catalogue.DefaultBudgetConfig()
	bcfg.MaxSeriesGlobal = 1
	cat := catalogue.New(catalogue.Options{
		MaxSeries:                 1,
		MaxSeriesPerMetricPercent: 100,
		Budget:                    catalogue.NewGlobalBudget(bcfg),
	})
	defer cat.Close()

	if _, err := (&pipeline.Pipeline{}).ProcessWithRecorder(context.Background(), &pipeline.Batch{
		Protocol:   pipeline.ProtocolExposition,
		ReceivedAt: time.Unix(1000, 0),
		Series: []pipeline.SeriesRecord{{
			Labels:      []pipeline.LabelPair{{Name: "__name__", Value: "seed_mgr_total"}, {Name: "id", Value: "1"}},
			SampleCount: 1,
			HasNonStale: true,
		}},
	}, cat); err != nil {
		t.Fatalf("seed catalogue error = %v", err)
	}

	mgr := NewManager(ManagerOptions{
		Policy:   pol,
		Limiter:  ingest.NewLimiter(),
		Pipeline: &pipeline.Pipeline{},
	})
	defer mgr.Close()

	sink := TargetSink{Recorder: cat}

	resMixed, err := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/mixed")
	if err != nil {
		t.Fatalf("ScrapeOnce(/mixed) error = %v", err)
	}
	if resMixed.SeriesIngested != 1 || resMixed.MetricsUpdated != 1 {
		t.Fatalf("ScrapeOnce(/mixed) = %+v, want SeriesIngested=1 MetricsUpdated=1", resMixed)
	}

	resRefused, err := mgr.ScrapeOnce(context.Background(), sink, srv.URL+"/all-refused")
	if err != nil {
		t.Fatalf("ScrapeOnce(/all-refused) error = %v", err)
	}
	if resRefused.SeriesIngested != 0 || resRefused.MetricsUpdated != 0 {
		t.Fatalf("ScrapeOnce(/all-refused) = %+v, want SeriesIngested=0 MetricsUpdated=0", resRefused)
	}

	if _, err := mgr.AddTarget(sink, srv.URL+"/mixed", 5*time.Second); err != nil {
		t.Fatalf("AddTarget error = %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		list := mgr.ListTargets()
		if len(list) == 1 && list[0].ScrapesTotal >= 1 && list[0].LastStatus == "ok" {
			if list[0].LastSeriesIngested != 1 {
				t.Fatalf("interval target LastSeriesIngested = %d, want 1", list[0].LastSeriesIngested)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for interval target status: %+v", mgr.ListTargets())
}
