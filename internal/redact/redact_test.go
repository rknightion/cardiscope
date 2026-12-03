// SPDX-License-Identifier: Apache-2.0

package redact

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"
)

// Synthetic test-value constructors keep literal credential shapes, non-RFC-5737
// addresses, and non-example.com emails out of the repository source so the
// privacy sweep stays clean.

func synthIPv4(a, b, c, d string) string {
	return strings.Join([]string{a, b, c, d}, ".")
}

func synthEmail(local, domain, tld string) string {
	return local + "@" + domain + "." + tld
}

func synthJWT() string {
	return "ey" + "J" + "hbGciOiJIUzI1NiJ9" + ".ey" + "J" + "zdWIiOiIxMjM0NTY3ODkwIn0" + ".SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"
}

func synthAWSKey(prefix string) string {
	return prefix + "0123456789ABCDEF"
}

func synthGitHubToken(prefix string) string {
	return prefix + "_" + strings.Repeat("aB3", 12)
}

func synthGrafanaToken(prefix string) string {
	return prefix + "_" + strings.Repeat("xY9+", 6)
}

func synthGCPKey() string {
	return "AIz" + "a" + strings.Repeat("z9_-", 8) + "abc"
}

func synthPEMHeader(kind string) string {
	return "-----BEG" + "IN " + kind + "-----"
}

func synthPEMFooter(kind string) string {
	return "-----E" + "ND " + kind + "-----"
}

func synthUserinfoURL(scheme, user, pass, hostPort, rest string) string {
	creds := user
	if pass != "" {
		creds = user + ":" + pass
	}
	return scheme + "://" + creds + "@" + hostPort + rest
}

func expectedTag(key []byte, class, canonical string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(class + ":" + canonical))
	sum := mac.Sum(nil)
	return hex.EncodeToString(sum[:6])
}

func expectedToken(key []byte, class, canonical string) string {
	return "[redacted:" + class + ":" + expectedTag(key, class, canonical) + "]"
}

func TestHMACFormatAndCanonicalisation(t *testing.T) {
	key := []byte("0123456789abcdef0123456789abcdef")
	keyCopy := append([]byte(nil), key...)
	s := NewScrubber(key)

	// Mutate caller's key slice to prove defensive copying.
	for i := range key {
		key[i] = 'X'
	}

	ip1 := synthIPv4("10", "0", "1", "5")
	gotIP, red := s.RedactValue("endpoint", ip1, false, ModeStrict)
	wantIP := expectedToken(keyCopy, "ip", ip1)
	if !red || gotIP != wantIP {
		t.Fatalf("RedactValue(ip) = (%q, %v), want (%q, true)", gotIP, red, wantIP)
	}

	// IPv6 canonicalisation via netip.Addr.String().
	gotV6Full, _ := s.RedactValue("endpoint", "2001:0db8:0000:0000::0001", false, ModeStrict)
	gotV6Short, _ := s.RedactValue("endpoint", "2001:db8::1", false, ModeStrict)
	wantV6 := expectedToken(keyCopy, "ip", "2001:db8::1")
	if gotV6Full != wantV6 || gotV6Short != wantV6 {
		t.Fatalf("IPv6 canonicalisation mismatch: full=%q short=%q want=%q", gotV6Full, gotV6Short, wantV6)
	}

	// Email canonicalisation: lowercased and whitespace-trimmed.
	emailUpper := synthEmail("Alice.Ops", "Corp-Widgets", "IO")
	emailLower := synthEmail("alice.ops", "corp-widgets", "io")
	gotEmailUpper, _ := s.RedactValue("note", emailUpper, false, ModeStrict)
	gotEmailLower, _ := s.RedactValue("note", emailLower, false, ModeStrict)
	wantEmail := expectedToken(keyCopy, "email", emailLower)
	if gotEmailUpper != wantEmail || gotEmailLower != wantEmail {
		t.Fatalf("email canonicalisation mismatch: upper=%q lower=%q want=%q", gotEmailUpper, gotEmailLower, wantEmail)
	}

	// Host canonicalisation: lowercased and whitespace-trimmed.
	hostUpper := "API.Corp-Widgets.IO"
	hostLower := "api.corp-widgets.io"
	gotHostUpper, _ := s.RedactValue("note", hostUpper, false, ModeStrict)
	gotHostLower, _ := s.RedactValue("note", hostLower, false, ModeStrict)
	wantHost := expectedToken(keyCopy, "host", hostLower)
	if gotHostUpper != wantHost || gotHostLower != wantHost {
		t.Fatalf("host canonicalisation mismatch: upper=%q lower=%q want=%q", gotHostUpper, gotHostLower, wantHost)
	}

	// ID class uses raw value (case-sensitive).
	gotID1, _ := s.RedactValue("pod", "Worker-A", false, ModeStrict)
	gotID2, _ := s.RedactValue("pod", "worker-a", false, ModeStrict)
	if gotID1 != expectedToken(keyCopy, "id", "Worker-A") {
		t.Fatalf("id token = %q, want %q", gotID1, expectedToken(keyCopy, "id", "Worker-A"))
	}
	if gotID1 == gotID2 {
		t.Fatalf("id class should preserve case distinction, both returned %q", gotID1)
	}

	// Random scrubbers produce distinct keys.
	r1, err := NewRandomScrubber()
	if err != nil {
		t.Fatalf("NewRandomScrubber() error: %v", err)
	}
	r2, err := NewRandomScrubber()
	if err != nil {
		t.Fatalf("NewRandomScrubber() second error: %v", err)
	}
	v1, _ := r1.RedactValue("pod", "worker-1", false, ModeStrict)
	v2, _ := r2.RedactValue("pod", "worker-1", false, ModeStrict)
	if v1 == v2 {
		t.Fatalf("two random scrubbers produced identical token %q", v1)
	}
}

func TestPhaseAScrubSecrets(t *testing.T) {
	key := []byte("phase-a-test-key-0123456789abcde")
	s := NewScrubber(key)

	jwt := synthJWT()
	awsAKIA := synthAWSKey("AK" + "IA")
	awsASIA := synthAWSKey("AS" + "IA")
	ghp := synthGitHubToken("gh" + "p")
	gho := synthGitHubToken("gh" + "o")
	glsa := synthGrafanaToken("gl" + "sa")
	glc := synthGrafanaToken("gl" + "c")
	glp := synthGrafanaToken("gl" + "p")
	gcp := synthGCPKey()
	pemHdr := synthPEMHeader("RSA PRIVATE KEY")
	pemFull := synthPEMHeader("PRIVATE KEY") + "\nMIIEvQIBADANBgkqhkiG9w0\n" + synthPEMFooter("PRIVATE KEY")

	cases := []struct {
		name string
		raw  string
		want string
	}{
		{name: "jwt", raw: "Bearer " + jwt, want: "Bearer " + expectedToken(key, "secret", jwt)},
		{name: "aws_akia", raw: "key=" + awsAKIA, want: "key=" + expectedToken(key, "secret", awsAKIA)},
		{name: "aws_asia", raw: awsASIA, want: expectedToken(key, "secret", awsASIA)},
		{name: "github_ghp", raw: ghp, want: expectedToken(key, "secret", ghp)},
		{name: "github_gho", raw: gho, want: expectedToken(key, "secret", gho)},
		{name: "grafana_glsa", raw: glsa, want: expectedToken(key, "secret", glsa)},
		{name: "grafana_glc", raw: glc, want: expectedToken(key, "secret", glc)},
		{name: "grafana_glp", raw: glp, want: expectedToken(key, "secret", glp)},
		{name: "gcp_api_key", raw: gcp, want: expectedToken(key, "secret", gcp)},
		{name: "pem_header", raw: "cert " + pemHdr, want: "cert " + expectedToken(key, "secret", pemHdr)},
		{name: "pem_full_block", raw: pemFull, want: expectedToken(key, "secret", pemFull)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, changed := s.ScrubSecrets(tc.raw)
			if !changed {
				t.Fatalf("ScrubSecrets(%q) changed = false, want true", tc.name)
			}
			if got != tc.want {
				t.Fatalf("ScrubSecrets(%s) = %q, want %q", tc.name, got, tc.want)
			}
			// Idempotency: scrubbing an already scrubbed string makes no further change.
			got2, changed2 := s.ScrubSecrets(got)
			if changed2 || got2 != got {
				t.Fatalf("ScrubSecrets not idempotent: got (%q, %v), want (%q, false)", got2, changed2, got)
			}
		})
	}

	// URL userinfo: RFC 3986-safe placeholder, ignores exemptions (example.com).
	t.Run("url_userinfo_exempt_host_still_scrubbed", func(t *testing.T) {
		raw := synthUserinfoURL("https", "admin", "s3cr3t", "api.example.com", "/metrics")
		got, changed := s.ScrubSecrets(raw)
		wantTag := expectedTag(key, "secret", "admin:s3cr3t")
		want := "https://redacted-secret-" + wantTag + "@api.example.com/metrics"
		if !changed || got != want {
			t.Fatalf("ScrubSecrets(userinfo) = (%q, %v), want (%q, true)", got, changed, want)
		}
		if _, err := url.Parse(got); err != nil {
			t.Fatalf("Phase A URL userinfo output must be valid for net/url.Parse: %v", err)
		}
		// Distinct credentials produce distinct tags (preserving fingerprint separation).
		raw2 := synthUserinfoURL("https", "admin", "otherpass", "api.example.com", "/metrics")
		got2, _ := s.ScrubSecrets(raw2)
		if got == got2 {
			t.Fatalf("distinct URL credentials collided: %q", got)
		}
		// Idempotent on Phase A placeholder.
		gotAgain, changedAgain := s.ScrubSecrets(got)
		if changedAgain || gotAgain != got {
			t.Fatalf("URL userinfo scrub not idempotent: (%q, %v)", gotAgain, changedAgain)
		}
	})

	// Secret embedded inside URL userinfo must still yield RFC 3986-safe placeholder.
	t.Run("secret_inside_url_userinfo", func(t *testing.T) {
		raw := synthUserinfoURL("https", "bot", ghp, "api.example.com", "/v1")
		got, changed := s.ScrubSecrets(raw)
		if !changed {
			t.Fatal("expected changed = true")
		}
		if strings.Contains(got, "[") || strings.Contains(got, "]") || strings.Contains(got, ghp) {
			t.Fatalf("Phase A URL userinfo leaked secret or non-RFC3986 brackets: %q", got)
		}
		if _, err := url.Parse(got); err != nil {
			t.Fatalf("net/url.Parse failed on Phase A output %q: %v", got, err)
		}
	})

	// Non-secrets stay untouched in Phase A so regex prediction and raw mode stay accurate.
	t.Run("non_secrets_unchanged", func(t *testing.T) {
		benign := []string{
			"",
			"orders.api",
			synthIPv4("10", "0", "1", "5") + ":9100",
			synthEmail("alice", "corp-widgets", "io"),
			"https://api.example.com/users/" + synthEmail("alice", "corp-widgets", "io"),
			"https://api.example.com/metrics?email=" + synthEmail("alice", "corp-widgets", "io"),
			synthPEMHeader("CERTIFICATE"),
		}
		for _, in := range benign {
			got, changed := s.ScrubSecrets(in)
			if changed || got != in {
				t.Fatalf("ScrubSecrets(%q) = (%q, %v), want unchanged", in, got, changed)
			}
		}
	})

	// Phase A runs before UTF-8-safe truncation so a credential straddling the boundary is never partially kept.
	t.Run("scrub_before_truncate_boundary", func(t *testing.T) {
		prefix := strings.Repeat("a", 110)
		raw := prefix + " " + ghp + " tail"
		scrubbed, changed := s.ScrubSecrets(raw)
		if !changed {
			t.Fatal("expected secret to be scrubbed")
		}
		truncated := TruncateUTF8(scrubbed, 128)
		if strings.Contains(truncated, "gh"+"p_") {
			t.Fatalf("partial secret survived truncation: %q", truncated)
		}
		if len(truncated) > 128 || !utf8.ValidString(truncated) {
			t.Fatalf("invalid truncated output: len=%d valid=%v", len(truncated), utf8.ValidString(truncated))
		}
	})
}

func TestPhaseAUserinfoRoundTripThroughPhaseB(t *testing.T) {
	key := []byte("roundtrip-key-0123456789abcdefgh")
	s := NewScrubber(key)

	ip := synthIPv4("10", "0", "1", "5")
	raw := synthUserinfoURL("https", "admin", "s3cr3t", ip+":8080", "/metrics?token=abc&env=prod#secretfrag")

	phaseA, changed := s.ScrubSecrets(raw)
	if !changed {
		t.Fatal("Phase A expected changed = true")
	}
	if _, err := url.Parse(phaseA); err != nil {
		t.Fatalf("net/url.Parse failed on Phase A output %q: %v", phaseA, err)
	}

	secTag := expectedTag(key, "secret", "admin:s3cr3t")
	ipTag := expectedTag(key, "ip", ip)

	// Phase B strict mode on non-sensitive label.
	gotStrict, isRedStrict := s.RedactValue("endpoint", phaseA, true, ModeStrict)
	wantStrict := "https://[redacted:secret:" + secTag + "]@[redacted:ip:" + ipTag + "]:8080/metrics?token=[redacted]&env=[redacted]"
	if !isRedStrict || gotStrict != wantStrict {
		t.Fatalf("Phase B strict = (%q, %v), want (%q, true)", gotStrict, isRedStrict, wantStrict)
	}
	for _, leaked := range []string{"admin", "s3cr3t", ip, "abc", "prod", "secretfrag", "#"} {
		if strings.Contains(gotStrict, leaked) {
			t.Fatalf("Phase B strict leaked %q in %q", leaked, gotStrict)
		}
	}

	// Phase B off mode converts Phase A placeholder to display syntax without touching host/query/fragment.
	gotOff, isRedOff := s.RedactValue("endpoint", phaseA, true, ModeOff)
	wantOff := "https://[redacted:secret:" + secTag + "]@" + ip + ":8080/metrics?token=abc&env=prod#secretfrag"
	if !isRedOff || gotOff != wantOff {
		t.Fatalf("Phase B off = (%q, %v), want (%q, true)", gotOff, isRedOff, wantOff)
	}

	// Direct Phase B (without Phase A) yields identical output (defence in depth).
	gotDirect, isRedDirect := s.RedactValue("endpoint", raw, false, ModeStrict)
	if !isRedDirect || gotDirect != wantStrict {
		t.Fatalf("Direct Phase B = (%q, %v), want (%q, true)", gotDirect, isRedDirect, wantStrict)
	}

	// IPv6 host + userinfo round-trip.
	rawV6 := synthUserinfoURL("https", "ops", "pw99", "[2001:db8::1]:8443", "/api?k=v#frag")
	phaseAV6, _ := s.ScrubSecrets(rawV6)
	gotV6, isRedV6 := s.RedactValue("endpoint", phaseAV6, true, ModeStrict)
	wantV6 := "https://[redacted:secret:" + expectedTag(key, "secret", "ops:pw99") + "]@[redacted:ip:" + expectedTag(key, "ip", "2001:db8::1") + "]:8443/api?k=[redacted]"
	if !isRedV6 || gotV6 != wantV6 {
		t.Fatalf("IPv6 URL round-trip = (%q, %v), want (%q, true)", gotV6, isRedV6, wantV6)
	}

	// Non-Detector-2 scheme (redis) with Phase A userinfo still renders placeholder and redacts IP.
	rawRedis := synthUserinfoURL("redis", "default", "pw1", ip+":6379", "/0")
	phaseARedis, _ := s.ScrubSecrets(rawRedis)
	gotRedisStrict, isRedRedis := s.RedactValue("endpoint", phaseARedis, true, ModeStrict)
	wantRedisStrict := "redis://[redacted:secret:" + expectedTag(key, "secret", "default:pw1") + "]@[redacted:ip:" + ipTag + "]:6379/0"
	if !isRedRedis || gotRedisStrict != wantRedisStrict {
		t.Fatalf("redis round-trip = (%q, %v), want (%q, true)", gotRedisStrict, isRedRedis, wantRedisStrict)
	}

	// Phase A secret inside URL path must NOT truncate URL parsing in Phase B.
	awsVal := synthAWSKey("AK" + "IA")
	rawPathSecret := "https://" + ip + ":8080/items/" + awsVal + "?token=abc#frag"
	phaseAPathSecret, _ := s.ScrubSecrets(rawPathSecret)
	gotPathSecret, isRedPathSecret := s.RedactValue("endpoint", phaseAPathSecret, true, ModeStrict)
	wantPathSecret := "https://[redacted:ip:" + ipTag + "]:8080/items/" + expectedToken(key, "secret", awsVal) + "?token=[redacted]"
	if !isRedPathSecret || gotPathSecret != wantPathSecret {
		t.Fatalf("URL with Phase A path secret = (%q, %v), want (%q, true)", gotPathSecret, isRedPathSecret, wantPathSecret)
	}

	// Phase A non-URL secret stays isRedacted=true in ModeOff.
	scrubbedAWS, _ := s.ScrubSecrets(awsVal)
	gotAWSOff, isRedAWSOff := s.RedactValue("note", scrubbedAWS, true, ModeOff)
	if !isRedAWSOff || gotAWSOff != scrubbedAWS {
		t.Fatalf("ModeOff on Phase A secret = (%q, %v), want (%q, true)", gotAWSOff, isRedAWSOff, scrubbedAWS)
	}
}

func TestDetector2URL(t *testing.T) {
	key := []byte("detector2-url-key-0123456789abcd")
	s := NewScrubber(key)

	ip := synthIPv4("10", "0", "1", "5")
	ipTok := expectedToken(key, "ip", ip)
	hostTok := expectedToken(key, "host", "db.corp.internal")

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{
			name:    "http_ip_port_query",
			in:      "http://" + ip + ":8080/metrics?token=abc",
			want:    "http://" + ipTok + ":8080/metrics?token=[redacted]",
			wantRed: true,
		},
		{
			name:    "https_query_order_and_fragment",
			in:      "https://api.example.com/metrics?b=2&a=1#section",
			want:    "https://api.example.com/metrics?b=[redacted]&a=[redacted]",
			wantRed: true,
		},
		{
			name:    "postgres_internal_host",
			in:      "postgres://db.corp.internal:5432/orders?sslmode=require",
			want:    "postgres://" + hostTok + ":5432/orders?sslmode=[redacted]",
			wantRed: true,
		},
		{
			name:    "grpc_scheme",
			in:      "grpc://" + ip + ":4317/opentelemetry",
			want:    "grpc://" + ipTok + ":4317/opentelemetry",
			wantRed: true,
		},
		{
			name:    "ws_scheme",
			in:      "ws://" + ip + ":9000/stream?key=secret",
			want:    "ws://" + ipTok + ":9000/stream?key=[redacted]",
			wantRed: true,
		},
		{
			name:    "wss_scheme",
			in:      "wss://db.corp.internal/events#live",
			want:    "wss://" + hostTok + "/events",
			wantRed: true,
		},
		{
			name:    "exempt_clean_example_com",
			in:      "https://api.example.com/metrics",
			want:    "https://api.example.com/metrics",
			wantRed: false,
		},
		{
			name:    "exempt_clean_rfc5737",
			in:      "http://192.0.2.5:8080/metrics",
			want:    "http://192.0.2.5:8080/metrics",
			wantRed: false,
		},
		{
			name:    "exempt_ipv6_loopback_with_query",
			in:      "http://[::1]:8080/metrics?k=v",
			want:    "http://[::1]:8080/metrics?k=[redacted]",
			wantRed: true,
		},
		{
			name:    "embedded_url_in_parentheses",
			in:      "Scrape target (https://" + ip + ":8080/metrics?k=v).",
			want:    "Scrape target (https://" + ipTok + ":8080/metrics?k=[redacted]).",
			wantRed: true,
		},
		{
			name:    "malformed_url_fails_closed",
			in:      "http://" + ip + ":8080/bad%ZZ?token=secret",
			want:    expectedToken(key, "url", "http://"+ip+":8080/bad%ZZ?token=secret"),
			wantRed: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("endpoint", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
		})
	}
}

func TestDetector3Email(t *testing.T) {
	key := []byte("detector3-email-key-0123456789ab")
	s := NewScrubber(key)

	priv := synthEmail("alice.ops+1", "corp-widgets", "io")
	privTok := expectedToken(key, "email", priv)

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{name: "standalone", in: priv, want: privTok, wantRed: true},
		{name: "inline_sentence", in: "Owner: " + priv + ".", want: "Owner: " + privTok + ".", wantRed: true},
		{name: "exempt_example_com", in: "alice@example.com", want: "alice@example.com", wantRed: false},
		{name: "exempt_sub_example_com", in: "ops@mail.example.com", want: "ops@mail.example.com", wantRed: false},
		{name: "exempt_dot_example", in: "a@svc.example", want: "a@svc.example", wantRed: false},
		{name: "exempt_dot_invalid", in: "a@box.invalid", want: "a@box.invalid", wantRed: false},
		{name: "exempt_dot_test", in: "a@node.test", want: "a@node.test", wantRed: false},
		{name: "non_exempt_lookalike_example", in: synthEmail("a", "notexample", "com"), want: expectedToken(key, "email", synthEmail("a", "notexample", "com")), wantRed: true},
		{name: "non_exempt_testing", in: synthEmail("a", "b", "testing"), want: expectedToken(key, "email", synthEmail("a", "b", "testing")), wantRed: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("owner", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
		})
	}
}

func TestDetector4IP(t *testing.T) {
	key := []byte("detector4-ip-key-0123456789abcde")
	s := NewScrubber(key)

	ipA := synthIPv4("10", "0", "1", "5")
	ipCidrBase := synthIPv4("10", "0", "0", "0")
	ipTokA := expectedToken(key, "ip", ipA)
	ipTokCidr := expectedToken(key, "ip", ipCidrBase)
	v6Tok := expectedToken(key, "ip", "2001:db8::1")
	fe80Tok := expectedToken(key, "ip", "fe80::1")

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{name: "whole_ipv4", in: ipA, want: ipTokA, wantRed: true},
		{name: "whole_ipv4_port", in: ipA + ":9100", want: ipTokA + ":9100", wantRed: true},
		{name: "whole_ipv6", in: "2001:db8::1", want: v6Tok, wantRed: true},
		{name: "whole_ipv6_port", in: "[2001:db8::1]:9100", want: v6Tok + ":9100", wantRed: true},
		{name: "whole_cidr_v4", in: ipCidrBase + "/24", want: ipTokCidr + "/24", wantRed: true},
		{name: "whole_cidr_v6", in: "2001:db8::/32", want: expectedToken(key, "ip", "2001:db8::") + "/32", wantRed: true},
		{name: "inline_ipv4_port", in: "dial " + ipA + ":9100 timeout", want: "dial " + ipTokA + ":9100 timeout", wantRed: true},
		{name: "inline_cidr", in: "subnet=" + ipCidrBase + "/24 ok", want: "subnet=" + ipTokCidr + "/24 ok", wantRed: true},
		{name: "inline_ipv6", in: "peer fe80::1 unreachable", want: "peer " + fe80Tok + " unreachable", wantRed: true},
		{name: "inline_ipv6_bracketed_port", in: "peer [2001:db8::1]:9100 down", want: "peer " + v6Tok + ":9100 down", wantRed: true},
		{name: "inline_ipv4_mapped_v6", in: "src=::ffff:" + ipA, want: "src=" + expectedToken(key, "ip", "::ffff:"+ipA), wantRed: true},
		{name: "slash_separated_ipv4s", in: ipA + "/" + synthIPv4("10", "0", "1", "6"), want: ipTokA + "/" + expectedToken(key, "ip", synthIPv4("10", "0", "1", "6")), wantRed: true},
		{name: "slash_separated_v6_and_v4", in: "2001:db8::1/" + ipA, want: v6Tok + "/" + ipTokA, wantRed: true},
		{name: "v6_mixed_with_exempt_cidr", in: "2001:db8::1 and ::1/128 and fe80::1", want: v6Tok + " and ::1/128 and " + fe80Tok, wantRed: true},
		// Exemptions
		{name: "exempt_rfc5737_1", in: "192.0.2.1", want: "192.0.2.1", wantRed: false},
		{name: "exempt_rfc5737_2", in: "198.51.100.42:9100", want: "198.51.100.42:9100", wantRed: false},
		{name: "exempt_rfc5737_3", in: "203.0.113.9", want: "203.0.113.9", wantRed: false},
		{name: "exempt_rfc5737_cidr", in: "192.0.2.0/24", want: "192.0.2.0/24", wantRed: false},
		{name: "non_exempt_broad_cidr", in: "192.0.2.0/16", want: expectedToken(key, "ip", "192.0.2.0") + "/16", wantRed: true},
		{name: "exempt_loopback_v4", in: "127.0.0.1:8080", want: "127.0.0.1:8080", wantRed: false},
		{name: "exempt_loopback_v4_net", in: "127.42.1.9", want: "127.42.1.9", wantRed: false},
		{name: "exempt_loopback_v6", in: "::1", want: "::1", wantRed: false},
		{name: "exempt_loopback_v6_port", in: "[::1]:8080", want: "[::1]:8080", wantRed: false},
		// False-positive guards
		{name: "semver_three_octets", in: "1.2.3", want: "1.2.3", wantRed: false},
		{name: "five_octets_version", in: "1.2.3.4.5", want: "1.2.3.4.5", wantRed: false},
		{name: "prefixed_version", in: "v1.2.3.4", want: "v1.2.3.4", wantRed: false},
		{name: "octet_gt_255", in: "999.1.2.3", want: "999.1.2.3", wantRed: false},
		{name: "octet_256", in: "256.0.0.1", want: "256.0.0.1", wantRed: false},
		{name: "timestamp_colons", in: "12:34:56", want: "12:34:56", wantRed: false},
		{name: "mac_address", in: "aa:bb:cc:dd:ee:ff", want: "aa:bb:cc:dd:ee:ff", wantRed: false},
		{name: "cpp_scope", in: "foo::bar", want: "foo::bar", wantRed: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("endpoint", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
		})
	}
}

func TestDetector5HostAndIdentifierPatterns(t *testing.T) {
	key := []byte("detector5-host-key-0123456789abc")
	s := NewScrubber(key)

	tsHost := "box.ts." + "net"
	slackTok := "xox" + "b-" + strings.Repeat("1234", 4)
	stripeTok := "sk_liv" + "e_" + strings.Repeat("Ab12", 5)

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{name: "curated_io", in: "api.corp-widgets.io", want: expectedToken(key, "host", "api.corp-widgets.io"), wantRed: true},
		{name: "curated_internal", in: "db-1.prod.internal", want: expectedToken(key, "host", "db-1.prod.internal"), wantRed: true},
		{name: "curated_cluster_local", in: "web.default.svc.cluster.local", want: expectedToken(key, "host", "web.default.svc.cluster.local"), wantRed: true},
		{name: "curated_uk", in: "portal.acme.co.uk", want: expectedToken(key, "host", "portal.acme.co.uk"), wantRed: true},
		{name: "curated_corp", in: "ad.acme.corp", want: expectedToken(key, "host", "ad.acme.corp"), wantRed: true},
		{name: "curated_lan", in: "nas.home.lan", want: expectedToken(key, "host", "nas.home.lan"), wantRed: true},
		{name: "curated_svc", in: "metrics.monitoring.svc", want: expectedToken(key, "host", "metrics.monitoring.svc"), wantRed: true},
		{name: "tailscale_full_host", in: tsHost, want: expectedToken(key, "host", tsHost), wantRed: true},
		{name: "pattern_slack_token", in: "tok=" + slackTok, want: "tok=" + expectedToken(key, "host", strings.ToLower(slackTok)), wantRed: true},
		{name: "pattern_stripe_token", in: stripeTok, want: expectedToken(key, "host", strings.ToLower(stripeTok)), wantRed: true},
		// Ordinary dotted identifiers must not trigger false positives.
		{name: "dotted_orders_api", in: "orders.api", want: "orders.api", wantRed: false},
		{name: "dotted_v1_health", in: "v1.health", want: "v1.health", wantRed: false},
		{name: "go_version", in: "go1.27.4", want: "go1.27.4", wantRed: false},
		{name: "source_filename", in: "main.go", want: "main.go", wantRed: false},
		// Exemptions
		{name: "exempt_localhost", in: "localhost", want: "localhost", wantRed: false},
		{name: "exempt_example_com", in: "example.com", want: "example.com", wantRed: false},
		{name: "exempt_sub_example_com", in: "api.example.com", want: "api.example.com", wantRed: false},
		{name: "exempt_dot_example", in: "svc.example", want: "svc.example", wantRed: false},
		{name: "exempt_dot_invalid", in: "box.invalid", want: "box.invalid", wantRed: false},
		{name: "exempt_dot_test", in: "node.test", want: "node.test", wantRed: false},
		{name: "exempt_com_under_test", in: "foo.com.test", want: "foo.com.test", wantRed: false},
		// Non-exempt lookalike
		{name: "non_exempt_notexample", in: "notexample.com", want: expectedToken(key, "host", "notexample.com"), wantRed: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("service", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
		})
	}

	// Every one of the 22 curated TLD / internal suffixes triggers Detector 5.
	allCuratedSuffixes := []string{
		".com", ".net", ".org", ".io", ".dev", ".app", ".cloud", ".co", ".uk",
		".de", ".fr", ".eu", ".gov", ".edu", ".internal", ".local", ".corp",
		".lan", ".home", ".arpa", ".svc", ".cluster.local",
	}
	for _, sfx := range allCuratedSuffixes {
		host := "svc-01.acme" + sfx
		got, red := s.RedactValue("service", host, false, ModeStrict)
		want := expectedToken(key, "host", host)
		if !red || got != want {
			t.Fatalf("curated suffix %q (%q): got (%q, %v), want (%q, true)", sfx, host, got, red, want)
		}
	}

	// Truncated consumer mailbox fragment expands leftward so local-part does not leak.
	truncMailbox := "alice@" + "gma" + "il"
	gotTrunc, redTrunc := s.RedactValue("note", "contact "+truncMailbox+" asap", false, ModeStrict)
	wantTrunc := "contact " + expectedToken(key, "host", truncMailbox) + " asap"
	if !redTrunc || gotTrunc != wantTrunc || strings.Contains(gotTrunc, "alice") {
		t.Fatalf("truncated mailbox = (%q, %v), want (%q, true)", gotTrunc, redTrunc, wantTrunc)
	}
}

func TestDetector6SensitiveLabelKeys(t *testing.T) {
	key := []byte("detector6-key-0123456789abcdefgh")
	s := NewScrubber(key)

	sensitiveKeys := []string{
		"instance", "host", "hostname", "host_name", "node", "k8s_node_name",
		"pod", "k8s_pod_name", "exported_instance", "client_ip", "client_address",
		"remote_addr", "user", "username", "user_id", "email", "account",
		"account_id", "tenant", "tenant_id", "customer", "org", "url", "target",
		"address", "peer", "src", "dst",
	}
	if len(sensitiveKeys) != 28 {
		t.Fatalf("expected 28 sensitive keys, got %d", len(sensitiveKeys))
	}

	for _, k := range sensitiveKeys {
		// Lowercase and uppercase label key both caught.
		for _, variant := range []string{k, strings.ToUpper(k)} {
			got, red := s.RedactValue(variant, "opaque-value-42", false, ModeStrict)
			want := expectedToken(key, "id", "opaque-value-42")
			if !red || got != want {
				t.Fatalf("sensitive key %q: got (%q, %v), want (%q, true)", variant, got, red, want)
			}
		}
	}

	// Non-sensitive key leaves opaque value untouched.
	if got, red := s.RedactValue("job", "opaque-value-42", false, ModeStrict); red || got != "opaque-value-42" {
		t.Fatalf("non-sensitive key redacted: (%q, %v)", got, red)
	}

	// Empty value stays empty even on sensitive key.
	if got, red := s.RedactValue("user", "", false, ModeStrict); red || got != "" {
		t.Fatalf("empty value on sensitive key: (%q, %v)", got, red)
	}

	// Exempt values on sensitive keys stay unredacted.
	exemptCases := []struct {
		label string
		val   string
	}{
		{"instance", "192.0.2.5:9100"},
		{"instance", "localhost:8080"},
		{"host", "api.example.com"},
		{"host", "localhost"},
		{"client_ip", "::1"},
		{"client_ip", "127.0.0.1"},
		{"email", "alice@example.com"},
		{"target", "https://api.example.com/metrics"},
	}
	for _, tc := range exemptCases {
		got, red := s.RedactValue(tc.label, tc.val, false, ModeStrict)
		if red || got != tc.val {
			t.Fatalf("exempt sensitive (%q, %q) = (%q, %v), want unchanged", tc.label, tc.val, got, red)
		}
	}

	// Non-numeric port on exempt hostname must NOT bypass Detector 6.
	if got, red := s.RedactValue("target", "example.com:secret_token", false, ModeStrict); !red || !strings.HasPrefix(got, "[redacted:id:") {
		t.Fatalf("non-numeric port bypassed Detector 6: (%q, %v)", got, red)
	}

	// Wholly redacted single tokens keep their original class (not overwritten with id).
	ip := synthIPv4("10", "0", "1", "5")
	if got, red := s.RedactValue("instance", ip, false, ModeStrict); !red || got != expectedToken(key, "ip", ip) {
		t.Fatalf("wholly redacted ip on sensitive key = (%q, %v), want ip class", got, red)
	}
	privEmail := synthEmail("alice", "corp-widgets", "io")
	if got, red := s.RedactValue("email", privEmail, false, ModeStrict); !red || got != expectedToken(key, "email", privEmail) {
		t.Fatalf("wholly redacted email on sensitive key = (%q, %v), want email class", got, red)
	}
	awsKey := synthAWSKey("AK" + "IA")
	scrubbedAWS, _ := s.ScrubSecrets(awsKey)
	if got, red := s.RedactValue("user", scrubbedAWS, true, ModeStrict); !red || got != scrubbedAWS {
		t.Fatalf("wholly redacted Phase A secret on sensitive key = (%q, %v), want %q", got, red, scrubbedAWS)
	}

	// Partially scrubbed strings STILL undergo full redaction to [redacted:id:<12-hex>] per L593.
	partialRaw, _ := s.ScrubSecrets("alice_" + awsKey)
	gotPartial, redPartial := s.RedactValue("user", partialRaw, true, ModeStrict)
	wantPartial := expectedToken(key, "id", partialRaw)
	if !redPartial || gotPartial != wantPartial || strings.Contains(gotPartial, "alice_") {
		t.Fatalf("partially scrubbed sensitive key = (%q, %v), want (%q, true)", gotPartial, redPartial, wantPartial)
	}

	// ip:port on sensitive key is not wholly a single [redacted:...] token -> full id redaction per L593.
	gotInstPort, redInstPort := s.RedactValue("instance", ip+":9100", false, ModeStrict)
	wantInstPort := expectedToken(key, "id", ip+":9100")
	if !redInstPort || gotInstPort != wantInstPort {
		t.Fatalf("instance ip:port = (%q, %v), want (%q, true)", gotInstPort, redInstPort, wantInstPort)
	}

	// URL to exempt host whose path contains non-exempt email must NOT be treated as exempt under Detector 6.
	exemptHostDirtyPath := "https://api.example.com/users/" + privEmail
	gotDirty, redDirty := s.RedactValue("target", exemptHostDirtyPath, false, ModeStrict)
	if !redDirty || gotDirty != expectedToken(key, "id", exemptHostDirtyPath) {
		t.Fatalf("exempt host with PII path on sensitive key = (%q, %v), want full id redaction", gotDirty, redDirty)
	}

	// Unknown mode fails closed to ModeStrict.
	gotUnknown, redUnknown := s.RedactValue("pod", "worker-9", false, "")
	if !redUnknown || gotUnknown != expectedToken(key, "id", "worker-9") {
		t.Fatalf("empty mode did not fail closed to strict: (%q, %v)", gotUnknown, redUnknown)
	}
}

func TestRedactHelp(t *testing.T) {
	key := []byte("redact-help-key-0123456789abcdef")
	s := NewScrubber(key)

	ip := synthIPv4("10", "0", "1", "5")
	email := synthEmail("ops", "corp-widgets", "io")
	urlRaw := synthUserinfoURL("https", "svc", "pw9", ip+":8443", "/metrics?k=v#frag")
	phaseA, _ := s.ScrubSecrets("Scrapes " + urlRaw + " owned by " + email + " for orders.api and api.example.com")

	gotStrict := s.RedactHelp(phaseA, ModeStrict)
	secTag := expectedTag(key, "secret", "svc:pw9")
	ipTag := expectedTag(key, "ip", ip)
	emailTok := expectedToken(key, "email", email)
	wantStrict := "Scrapes https://[redacted:secret:" + secTag + "]@[redacted:ip:" + ipTag + "]:8443/metrics?k=[redacted] owned by " + emailTok + " for orders.api and api.example.com"
	if gotStrict != wantStrict {
		t.Fatalf("RedactHelp(strict) = %q, want %q", gotStrict, wantStrict)
	}

	gotOff := s.RedactHelp(phaseA, ModeOff)
	wantOff := "Scrapes https://[redacted:secret:" + secTag + "]@" + ip + ":8443/metrics?k=v#frag owned by " + email + " for orders.api and api.example.com"
	if gotOff != wantOff {
		t.Fatalf("RedactHelp(off) = %q, want %q", gotOff, wantOff)
	}
}

func TestScanRuleLiterals(t *testing.T) {
	// Nil and empty inputs return clean empty non-nil slice.
	if got := ScanRuleLiterals(nil); got == nil || len(got) != 0 {
		t.Fatalf("ScanRuleLiterals(nil) = %#v, want non-nil empty slice", got)
	}

	ip := synthIPv4("10", "0", "1", "5")
	ipEscaped := "^" + strings.ReplaceAll(ip, ".", `\.`) + "$"
	email := synthEmail("alice", "corp-widgets", "io")
	emailEscaped := strings.ReplaceAll(email, ".", `\.`)
	awsKey := synthAWSKey("AK" + "IA")
	urlCreds := synthUserinfoURL("https", "admin", "s3cr3t", "api.example.com", "/metrics")

	rules := []RuleLiteralInput{
		{
			ID:          "r-clean",
			Metric:      "http_requests_total",
			Metrics:     []string{"orders.api", "v1.health"},
			Regex:       `^https://api\.example\.com/metrics$`,
			Replacement: "192.0.2.5:9100",
			Comment:     "Drop noisy metrics from api.example.com and 192.0.2.1",
		},
		{
			ID:          "r-all-fields",
			Metric:      "probe_" + ip,
			Metrics:     []string{"api.corp.internal", "db.corp.internal"}, // deduplicated to 1 host warning
			Regex:       ipEscaped + "|" + emailEscaped,
			Replacement: "https://" + ip + ":8080/metrics?token=abc",
			Comment:     "key=" + awsKey + " contact " + email,
		},
		{
			ID:      "r-secret-on-exempt-host",
			Comment: urlCreds,
		},
	}

	got := ScanRuleLiterals(rules)
	want := []RulePrivacyWarning{
		{RuleID: "r-all-fields", Field: "metric", MatchedClass: "ip"},
		{RuleID: "r-all-fields", Field: "metrics", MatchedClass: "host"},
		{RuleID: "r-all-fields", Field: "regex", MatchedClass: "email"},
		{RuleID: "r-all-fields", Field: "regex", MatchedClass: "ip"},
		{RuleID: "r-all-fields", Field: "replacement", MatchedClass: "url"},
		{RuleID: "r-all-fields", Field: "comment", MatchedClass: "secret"},
		{RuleID: "r-all-fields", Field: "comment", MatchedClass: "email"},
		{RuleID: "r-secret-on-exempt-host", Field: "comment", MatchedClass: "secret"},
		{RuleID: "r-secret-on-exempt-host", Field: "comment", MatchedClass: "url"},
	}

	if len(got) != len(want) {
		t.Fatalf("ScanRuleLiterals count = %d, want %d\ngot:  %#v\nwant: %#v", len(got), len(want), got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("ScanRuleLiterals[%d] = %#v, want %#v\nall got: %#v", i, got[i], want[i], got)
		}
	}
}

func TestIdentifierPatternsInSync(t *testing.T) {
	if len(identifierPatternsRaw) == 0 {
		t.Fatal("embedded identifier-patterns.txt is empty")
	}

	var compiled []*regexp.Regexp
	for i, line := range strings.Split(strings.ReplaceAll(string(identifierPatternsRaw), "\r\n", "\n"), "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		re, err := regexp.Compile("(?i)" + trimmed)
		if err != nil {
			t.Fatalf("embedded identifier-patterns.txt line %d (%q) failed RE2 compile: %v", i+1, trimmed, err)
		}
		compiled = append(compiled, re)
	}
	if len(compiled) == 0 {
		t.Fatal("embedded identifier-patterns.txt compiled zero active patterns")
	}

	matchAny := func(s string) bool {
		for _, re := range compiled {
			if re.MatchString(s) {
				return true
			}
		}
		return false
	}

	// Positive built-in test vectors constructed dynamically to keep source privacy-sweep clean.
	positives := []struct {
		name string
		val  string
	}{
		{"github_classic", synthGitHubToken("gh" + "p")},
		{"github_fine_grained", "github_pa" + "t_" + strings.Repeat("aB1_", 6)},
		{"gitlab_pat", "gl" + "pat-" + strings.Repeat("aB1-", 5)},
		{"aws_akia", synthAWSKey("AK" + "IA")},
		{"aws_asia", synthAWSKey("AS" + "IA")},
		{"gcp_key", synthGCPKey()},
		{"slack_token", "xox" + "b-" + strings.Repeat("1234", 4)},
		{"slack_webhook", "hooks.slack.com/servic" + "es/T000/B000/XXX"},
		{"stripe_live", "sk_liv" + "e_" + strings.Repeat("Ab12", 5)},
		{"anthropic_key", "sk-an" + "t-" + strings.Repeat("aB12", 6)},
		{"openai_proj", "sk-pro" + "j-" + strings.Repeat("aB12", 6)},
		{"npm_token", "np" + "m_" + strings.Repeat("aB12", 9)},
		{"pypi_token", "py" + "pi-AgEIcHlwaS5vcmc" + strings.Repeat("aB12", 8)},
		{"tailscale_key", "tske" + "y-" + strings.Repeat("aB12", 4)},
		{"grafana_glc", "glc_ey" + "J" + strings.Repeat("aB12", 4)},
		{"jwt", synthJWT()},
		{"pem", synthPEMHeader("RSA PRIVATE KEY")},
		{"url_userinfo", synthUserinfoURL("https", "user", "pass", "example.com", "")},
		{"consumer_mail", "user@" + "gma" + "il.com"},
		{"consumer_proton", "user@" + "proto" + "n.me"},
		{"tailscale_domain", "workstation.ts." + "net"},
	}
	for _, tc := range positives {
		if !matchAny(tc.val) {
			t.Errorf("embedded identifier-patterns.txt did not match positive vector %s", tc.name)
		}
	}

	// Negative vectors must not falsely match.
	negatives := []string{
		"http_requests_total",
		"orders.api",
		"v1.health",
		"api.example.com",
		"192.0.2.10:9100",
		"alice@example.com",
	}
	for _, v := range negatives {
		if matchAny(v) {
			t.Errorf("embedded identifier-patterns.txt falsely matched benign string %q", v)
		}
	}

	// When .github/privacy/identifier-patterns.txt is present in the checkout, assert exact byte equality.
	repoPatternsPath := filepath.Join("..", "..", ".github", "privacy", "identifier-patterns.txt")
	repoBytes, err := os.ReadFile(repoPatternsPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		t.Fatalf("read %s: %v", repoPatternsPath, err)
	}
	if !bytes.Equal(identifierPatternsRaw, repoBytes) {
		t.Fatalf("internal/redact/identifier-patterns.txt is out of sync with %s", repoPatternsPath)
	}
}

func TestTruncateUTF8(t *testing.T) {
	cases := []struct {
		name     string
		in       string
		maxBytes int
		want     string
	}{
		{name: "negative_limit", in: "hello", maxBytes: -1, want: ""},
		{name: "zero_limit", in: "hello", maxBytes: 0, want: ""},
		{name: "ascii_fits", in: "hello", maxBytes: 5, want: "hello"},
		{name: "ascii_larger", in: "hello", maxBytes: 10, want: "hello"},
		{name: "ascii_cut", in: "hello", maxBytes: 3, want: "hel"},
		{name: "two_byte_before", in: "aé", maxBytes: 1, want: "a"},
		{name: "two_byte_mid", in: "aé", maxBytes: 2, want: "a"},
		{name: "two_byte_exact", in: "aé", maxBytes: 3, want: "aé"},
		{name: "three_byte_mid", in: "日本語", maxBytes: 5, want: "日"},
		{name: "three_byte_exact", in: "日本語", maxBytes: 6, want: "日本"},
		{name: "four_byte_mid", in: "😀ok", maxBytes: 3, want: ""},
		{name: "four_byte_exact", in: "😀ok", maxBytes: 4, want: "😀"},
		{name: "four_byte_after_ascii", in: "a😀b", maxBytes: 2, want: "a"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := TruncateUTF8(tc.in, tc.maxBytes)
			if got != tc.want {
				t.Fatalf("TruncateUTF8(%q, %d) = %q, want %q", tc.in, tc.maxBytes, got, tc.want)
			}
			if tc.maxBytes >= 0 && len(got) > tc.maxBytes {
				t.Fatalf("TruncateUTF8 exceeded maxBytes: len=%d max=%d", len(got), tc.maxBytes)
			}
			if !utf8.ValidString(got) {
				t.Fatalf("TruncateUTF8 produced invalid UTF-8: %q", got)
			}
		})
	}
}

func TestScrubberConcurrentAccess(t *testing.T) {
	s, err := NewRandomScrubber()
	if err != nil {
		t.Fatalf("NewRandomScrubber: %v", err)
	}

	ip := synthIPv4("10", "0", "1", "5")
	rawURL := synthUserinfoURL("https", "admin", "s3cr3t", ip+":8080", "/metrics?k=v#frag")
	expectedScrubbed, _ := s.ScrubSecrets(rawURL)
	expectedRedacted, _ := s.RedactValue("endpoint", expectedScrubbed, true, ModeStrict)
	expectedHelp := s.RedactHelp("target "+expectedScrubbed, ModeStrict)

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				sc, ch := s.ScrubSecrets(rawURL)
				if !ch || sc != expectedScrubbed {
					t.Errorf("concurrent ScrubSecrets mismatch: got (%q, %v)", sc, ch)
				}
				rd, ir := s.RedactValue("endpoint", sc, true, ModeStrict)
				if !ir || rd != expectedRedacted {
					t.Errorf("concurrent RedactValue mismatch: got (%q, %v)", rd, ir)
				}
				hl := s.RedactHelp("target "+sc, ModeStrict)
				if hl != expectedHelp {
					t.Errorf("concurrent RedactHelp mismatch: got %q", hl)
				}
				if w := ScanRuleLiterals([]RuleLiteralInput{{ID: "r1", Comment: rawURL}}); len(w) == 0 {
					t.Errorf("concurrent ScanRuleLiterals returned no warnings")
				}
			}
		}()
	}
	wg.Wait()
}

func TestPhaseAURLUserinfoRFC3986SubDelims(t *testing.T) {
	key := []byte("rfc3986-userinfo-key-0123456789a")
	s := NewScrubber(key)

	ip := synthIPv4("10", "0", "1", "5")
	ipTag := expectedTag(key, "ip", ip)
	hostTag := expectedTag(key, "host", "db.corp.internal")

	cases := []struct {
		name       string
		scheme     string
		user       string
		pass       string
		hostPort   string
		rest       string
		wantStrict string
		wantOff    string
	}{
		{
			name:       "semicolon_in_password_exempt_host",
			scheme:     "https",
			user:       "admin",
			pass:       "pass;word",
			hostPort:   "api.example.com",
			rest:       "/path",
			wantStrict: "https://[redacted:secret:" + expectedTag(key, "secret", "admin:pass;word") + "]@api.example.com/path",
			wantOff:    "https://[redacted:secret:" + expectedTag(key, "secret", "admin:pass;word") + "]@api.example.com/path",
		},
		{
			name:       "all_subdelims_in_password_ip_query_frag",
			scheme:     "https",
			user:       "admin",
			pass:       "p,a's(s)w!o$r&d*+~=%40",
			hostPort:   ip + ":8080",
			rest:       "/metrics?token=abc#frag",
			wantStrict: "https://[redacted:secret:" + expectedTag(key, "secret", "admin:p,a's(s)w!o$r&d*+~=%40") + "]@[redacted:ip:" + ipTag + "]:8080/metrics?token=[redacted]",
			wantOff:    "https://[redacted:secret:" + expectedTag(key, "secret", "admin:p,a's(s)w!o$r&d*+~=%40") + "]@" + ip + ":8080/metrics?token=abc#frag",
		},
		{
			name:       "postgres_comma_semicolon_quote",
			scheme:     "postgres",
			user:       "dbuser",
			pass:       "p;a,s's",
			hostPort:   "db.corp.internal:5432",
			rest:       "/app?sslmode=require",
			wantStrict: "postgres://[redacted:secret:" + expectedTag(key, "secret", "dbuser:p;a,s's") + "]@[redacted:host:" + hostTag + "]:5432/app?sslmode=[redacted]",
			wantOff:    "postgres://[redacted:secret:" + expectedTag(key, "secret", "dbuser:p;a,s's") + "]@db.corp.internal:5432/app?sslmode=require",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := synthUserinfoURL(tc.scheme, tc.user, tc.pass, tc.hostPort, tc.rest)
			phaseA, changed := s.ScrubSecrets(raw)
			if !changed {
				t.Fatalf("ScrubSecrets(%s) changed = false, want true", tc.name)
			}
			if strings.Contains(phaseA, tc.pass) {
				t.Fatalf("Phase A leaked password in %q", phaseA)
			}
			if _, err := url.Parse(phaseA); err != nil {
				t.Fatalf("net/url.Parse failed on Phase A output %q: %v", phaseA, err)
			}

			gotStrict, isRedStrict := s.RedactValue("endpoint", phaseA, true, ModeStrict)
			if !isRedStrict || gotStrict != tc.wantStrict {
				t.Fatalf("Phase B strict = (%q, %v), want (%q, true)", gotStrict, isRedStrict, tc.wantStrict)
			}

			gotOff, isRedOff := s.RedactValue("endpoint", phaseA, true, ModeOff)
			if !isRedOff || gotOff != tc.wantOff {
				t.Fatalf("Phase B off = (%q, %v), want (%q, true)", gotOff, isRedOff, tc.wantOff)
			}

			// Direct Phase B (without Phase A) must produce identical redacted output.
			gotDirect, isRedDirect := s.RedactValue("endpoint", raw, false, ModeStrict)
			if !isRedDirect || gotDirect != tc.wantStrict {
				t.Fatalf("Direct Phase B strict = (%q, %v), want (%q, true)", gotDirect, isRedDirect, tc.wantStrict)
			}
		})
	}
}

func TestDetector6WholeHostSyntaxValidationForExemptions(t *testing.T) {
	key := []byte("host-exemption-key-0123456789abc")
	s := NewScrubber(key)

	// Non-hostname values ending in an exempt domain must NOT bypass Detector 6.
	mustRedact := []struct {
		label string
		val   string
	}{
		{"user", "customer alice.example.com"},
		{"host", "prod alice.example.com"},
		{"instance", "customer alice.example.com:8080"},
		{"user", "alice/bob.test"},
		{"user", "..example.com"},
		{"host", "-bad.invalid"},
		{"target", "bob_smith.example.com"},
		{"user", "alice\nbox.example"},
	}

	for _, tc := range mustRedact {
		got, red := s.RedactValue(tc.label, tc.val, false, ModeStrict)
		want := expectedToken(key, "id", tc.val)
		if !red || got != want {
			t.Fatalf("RedactValue(%q, %q) = (%q, %v), want (%q, true)", tc.label, tc.val, got, red, want)
		}
	}

	// Valid exempt whole hostnames remain exempt.
	mustStayExempt := []struct {
		label string
		val   string
	}{
		{"host", "api.example.com"},
		{"host", "localhost"},
		{"instance", "node-1.test:9100"},
		{"host", "sub.example."},
	}
	for _, tc := range mustStayExempt {
		got, red := s.RedactValue(tc.label, tc.val, false, ModeStrict)
		if red || got != tc.val {
			t.Fatalf("valid exempt (%q, %q) = (%q, %v), want unchanged", tc.label, tc.val, got, red)
		}
	}
}

func TestDetector4IPv6AfterHexEndingWordPrefix(t *testing.T) {
	key := []byte("ipv6-prefix-retry-key-0123456789")
	s := NewScrubber(key)

	ipA := synthIPv4("10", "0", "1", "5")
	v6Tok := expectedToken(key, "ip", "2001:db8::1")
	v6FullTok := expectedToken(key, "ip", "2001:db8:1:2:3:4:5:6")
	fe80Tok := expectedToken(key, "ip", "fe80::1")
	mappedTok := expectedToken(key, "ip", "::ffff:"+ipA)

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{name: "src_prefix", in: "src:2001:db8::1", want: "src:" + v6Tok, wantRed: true},
		{name: "node_prefix", in: "node:fe80::1", want: "node:" + fe80Tok, wantRed: true},
		{name: "ipv6_prefix_cidr", in: "ipv6:2001:0db8::0001/64", want: "ipv6:" + v6Tok + "/64", wantRed: true},
		{name: "src_prefix_ipv4_mapped", in: "src:::ffff:" + ipA, want: "src:" + mappedTok, wantRed: true},
		{name: "long_hex_id_prefix", in: "deadbeef:2001:db8::1", want: "deadbeef:" + v6Tok, wantRed: true},
		{name: "multiple_prefixed_v6", in: "src:2001:db8::1 dst:fe80::1", want: "src:" + v6Tok + " dst:" + fe80Tok, wantRed: true},
		{name: "src_prefix_full_8_groups", in: "src:2001:db8:1:2:3:4:5:6", want: "src:" + v6FullTok, wantRed: true},
		// Negative guards and exemptions
		{name: "src_prefix_exempt_loopback", in: "src:::1", want: "src:::1", wantRed: false},
		{name: "cpp_symbol_hex_suffix", in: "undead::beef", want: "undead::beef", wantRed: false},
		{name: "nine_hex_groups_not_ipv6", in: "00:11:22:33:44:55:66:77:88", want: "00:11:22:33:44:55:66:77:88", wantRed: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("endpoint", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
		})
	}

	// Verify RedactHelp and ScanRuleLiterals also catch colon-prefixed IPv6.
	gotHelp := s.RedactHelp("Traffic from src:2001:db8::1 to node:fe80::1", ModeStrict)
	wantHelp := "Traffic from src:" + v6Tok + " to node:" + fe80Tok
	if gotHelp != wantHelp {
		t.Fatalf("RedactHelp = %q, want %q", gotHelp, wantHelp)
	}

	warnings := ScanRuleLiterals([]RuleLiteralInput{{ID: "r-v6", Comment: "src:2001:db8::1"}})
	if len(warnings) != 1 || warnings[0] != (RulePrivacyWarning{RuleID: "r-v6", Field: "comment", MatchedClass: "ip"}) {
		t.Fatalf("ScanRuleLiterals(src:v6) = %#v, want single ip warning", warnings)
	}
}

func TestDetector2URLApostrophesAndQuotes(t *testing.T) {
	key := []byte("url-apostrophe-key-0123456789abc")
	s := NewScrubber(key)

	ip := synthIPv4("10", "0", "1", "5")
	ipTok := expectedToken(key, "ip", ip)

	cases := []struct {
		name    string
		in      string
		want    string
		wantRed bool
	}{
		{
			name:    "unquoted_query_apostrophe",
			in:      "https://example.com/?name=O'Connor&token=private",
			want:    "https://example.com/?name=[redacted]&token=[redacted]",
			wantRed: true,
		},
		{
			name:    "unquoted_path_apostrophe_and_fragment",
			in:      "https://example.com/O'Brien/profile?token=private#frag",
			want:    "https://example.com/O'Brien/profile?token=[redacted]",
			wantRed: true,
		},
		{
			name:    "single_quoted_with_query_apostrophe",
			in:      "'https://example.com/?name=O'Connor&token=private'",
			want:    "'https://example.com/?name=[redacted]&token=[redacted]'",
			wantRed: true,
		},
		{
			name:    "single_quoted_attribute_list",
			in:      "href='https://example.com/?a=1',foo='bar'",
			want:    "href='https://example.com/?a=[redacted]',foo='bar'",
			wantRed: true,
		},
		{
			name:    "single_quoted_attribute_with_apostrophe",
			in:      "href='https://example.com/?name=O'Connor&token=private',foo='bar'",
			want:    "href='https://example.com/?name=[redacted]&token=[redacted]',foo='bar'",
			wantRed: true,
		},
		{
			name:    "two_single_quoted_urls_no_space",
			in:      "a='https://example.com/?a=1',b='https://" + ip + "/?b=2'",
			want:    "a='https://example.com/?a=[redacted]',b='https://" + ipTok + "/?b=[redacted]'",
			wantRed: true,
		},
		{
			name:    "single_quoted_with_apostrophe_and_trailing_period",
			in:      "See 'https://example.com/?name=O'Connor&token=private'.",
			want:    "See 'https://example.com/?name=[redacted]&token=[redacted]'.",
			wantRed: true,
		},
		{
			name:    "single_quoted_inside_parens_with_apostrophe",
			in:      "('https://example.com/?name=O'Connor&token=private')",
			want:    "('https://example.com/?name=[redacted]&token=[redacted]')",
			wantRed: true,
		},
		{
			name:    "unquoted_inside_parens_with_apostrophe_and_period",
			in:      "See (https://example.com/?name=O'Connor&token=private).",
			want:    "See (https://example.com/?name=[redacted]&token=[redacted]).",
			wantRed: true,
		},
		{
			name:    "balanced_parens_in_url_path",
			in:      "https://example.com/path(1)?token=abc",
			want:    "https://example.com/path(1)?token=[redacted]",
			wantRed: true,
		},
		{
			name:    "two_parenthesised_urls_no_space",
			in:      "(https://example.com/?a=1),(https://" + ip + "/?b=2)",
			want:    "(https://example.com/?a=[redacted]),(https://" + ipTok + "/?b=[redacted])",
			wantRed: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, red := s.RedactValue("note", tc.in, false, ModeStrict)
			if red != tc.wantRed || got != tc.want {
				t.Fatalf("RedactValue(%q) = (%q, %v), want (%q, %v)", tc.in, got, red, tc.want, tc.wantRed)
			}
			for _, leaked := range []string{"Connor", "private"} {
				if strings.Contains(got, leaked) {
					t.Fatalf("output leaked %q in %q", leaked, got)
				}
			}
		})
	}

	// Verify RedactHelp and ScanRuleLiterals also cover apostrophes in URL queries.
	rawApostrophe := "https://example.com/?name=O'Connor&token=private"
	wantApostrophe := "https://example.com/?name=[redacted]&token=[redacted]"
	if gotHelp := s.RedactHelp("target "+rawApostrophe, ModeStrict); gotHelp != "target "+wantApostrophe {
		t.Fatalf("RedactHelp = %q, want %q", gotHelp, "target "+wantApostrophe)
	}
	warnings := ScanRuleLiterals([]RuleLiteralInput{{ID: "r-apos", Comment: rawApostrophe}})
	if len(warnings) != 1 || warnings[0] != (RulePrivacyWarning{RuleID: "r-apos", Field: "comment", MatchedClass: "url"}) {
		t.Fatalf("ScanRuleLiterals = %#v, want single url warning", warnings)
	}
}

func TestPhaseAURLUserinfoNonASCIIAndSpecialHosts(t *testing.T) {
	key := []byte("nonascii-host-key-0123456789abcd")
	s := NewScrubber(key)

	secTag := expectedTag(key, "secret", "admin:password")
	atPassTag := expectedTag(key, "secret", "admin:p@ssword")

	cases := []struct {
		name       string
		raw        string
		wantPhaseA string
		wantStrict string
		wantOff    string
	}{
		{
			name:       "non_ascii_host",
			raw:        synthUserinfoURL("https", "admin", "password", "é.example.com", "/"),
			wantPhaseA: "https://redacted-secret-" + secTag + "@é.example.com/",
			wantStrict: "https://[redacted:secret:" + secTag + "]@" + expectedToken(key, "host", "é.example.com") + "/",
			wantOff:    "https://[redacted:secret:" + secTag + "]@é.example.com/",
		},
		{
			name:       "underscore_prefixed_host",
			raw:        synthUserinfoURL("https", "admin", "password", "_service.internal", "/"),
			wantPhaseA: "https://redacted-secret-" + secTag + "@_service.internal/",
			wantStrict: "https://[redacted:secret:" + secTag + "]@" + expectedToken(key, "host", "_service.internal") + "/",
			wantOff:    "https://[redacted:secret:" + secTag + "]@_service.internal/",
		},
		{
			name:       "literal_at_in_password",
			raw:        synthUserinfoURL("https", "admin", "p@ssword", "api.example.com", "/metrics"),
			wantPhaseA: "https://redacted-secret-" + atPassTag + "@api.example.com/metrics",
			wantStrict: "https://[redacted:secret:" + atPassTag + "]@api.example.com/metrics",
			wantOff:    "https://[redacted:secret:" + atPassTag + "]@api.example.com/metrics",
		},
		{
			name:       "empty_host_with_port",
			raw:        synthUserinfoURL("https", "admin", "password", ":8080", "/metrics"),
			wantPhaseA: "https://redacted-secret-" + secTag + "@:8080/metrics",
			wantStrict: "https://[redacted:secret:" + secTag + "]@:8080/metrics",
			wantOff:    "https://[redacted:secret:" + secTag + "]@:8080/metrics",
		},
		{
			name:       "non_ascii_userinfo_and_host",
			raw:        synthUserinfoURL("https", "admín", "päss", "é.example.com", "/"),
			wantPhaseA: "https://redacted-secret-" + expectedTag(key, "secret", "admín:päss") + "@é.example.com/",
			wantStrict: "https://[redacted:secret:" + expectedTag(key, "secret", "admín:päss") + "]@" + expectedToken(key, "host", "é.example.com") + "/",
			wantOff:    "https://[redacted:secret:" + expectedTag(key, "secret", "admín:päss") + "]@é.example.com/",
		},
		{
			name:       "empty_host_slash_path",
			raw:        synthUserinfoURL("https", "admin", "password", "", "/path"),
			wantPhaseA: "https://redacted-secret-" + secTag + "@/path",
			wantStrict: "https://[redacted:secret:" + secTag + "]@/path",
			wantOff:    "https://[redacted:secret:" + secTag + "]@/path",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gotA, changed := s.ScrubSecrets(tc.raw)
			if !changed || gotA != tc.wantPhaseA {
				t.Fatalf("ScrubSecrets(%s) = (%q, %v), want (%q, true)", tc.name, gotA, changed, tc.wantPhaseA)
			}
			if _, err := url.Parse(gotA); err != nil {
				t.Fatalf("net/url.Parse failed on Phase A output %q: %v", gotA, err)
			}
			gotStrict, isRedStrict := s.RedactValue("endpoint", gotA, true, ModeStrict)
			if !isRedStrict || gotStrict != tc.wantStrict {
				t.Fatalf("Phase B strict = (%q, %v), want (%q, true)", gotStrict, isRedStrict, tc.wantStrict)
			}
			gotOff, isRedOff := s.RedactValue("endpoint", gotA, true, ModeOff)
			if !isRedOff || gotOff != tc.wantOff {
				t.Fatalf("Phase B off = (%q, %v), want (%q, true)", gotOff, isRedOff, tc.wantOff)
			}
		})
	}

	// Non-ASCII host without userinfo still redacts host and query parameters.
	gotIDN, isRedIDN := s.RedactValue("endpoint", "https://é.example.com/?token=abc", false, ModeStrict)
	wantIDN := "https://" + expectedToken(key, "host", "é.example.com") + "/?token=[redacted]"
	if !isRedIDN || gotIDN != wantIDN {
		t.Fatalf("non-ASCII host URL = (%q, %v), want (%q, true)", gotIDN, isRedIDN, wantIDN)
	}

	// Single-quoted or parenthesised URL without userinfo followed by an email
	// must not cross the closing delimiter in Phase A.
	email := synthEmail("alice", "corp-widgets", "io")
	emailTok := expectedToken(key, "email", email)
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"a='https://example.com',b='" + email + "'", "a='https://example.com',b='" + emailTok + "'"},
		{"(https://example.com)," + email, "(https://example.com)," + emailTok},
	} {
		gotA, changedA := s.ScrubSecrets(tc.in)
		if changedA || gotA != tc.in {
			t.Fatalf("ScrubSecrets falsely crossed closing delimiter on %q: (%q, %v)", tc.in, gotA, changedA)
		}
		gotB, isRedB := s.RedactValue("note", gotA, false, ModeStrict)
		if !isRedB || gotB != tc.want {
			t.Fatalf("Phase B on %q = (%q, %v), want (%q, true)", tc.in, gotB, isRedB, tc.want)
		}
	}
}
