// SPDX-License-Identifier: Apache-2.0

// Package redact implements cardiscope's two-phase runtime PII redaction layer
// and intern-time credential scrubbing.
//
// Phase A (ScrubSecrets) runs at intern time on label values, metric help, and
// unit strings regardless of redaction mode, scrubbing built-in high-confidence
// credential shapes without modifying non-secret hostnames or label values.
//
// Phase B (RedactValue, RedactHelp) runs on egress in strict mode to redact
// URLs, email addresses, IP addresses/CIDRs, hostnames and identifier patterns,
// and sensitive label keys into ephemeral session-scoped HMAC-SHA256 pseudonyms.
package redact

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	// ModeStrict enables Phase B egress redaction (Detectors 2-6) in addition
	// to Phase A intern-time secret scrubbing. Any unrecognised mode fails
	// closed to ModeStrict.
	ModeStrict = "strict"
	// ModeOff disables Phase B Detectors 2-6 while still rendering Phase A
	// scrubbed secret placeholders for display.
	ModeOff = "off"
)

//go:embed identifier-patterns.txt
var identifierPatternsRaw []byte

// RulePrivacyWarning reports a sensitive literal detected in a rule field.
type RulePrivacyWarning struct {
	RuleID       string `json:"rule_id"`
	Field        string `json:"field"`
	MatchedClass string `json:"matched_class"` // secret | url | email | ip | host
}

// RuleLiteralInput carries the string fields of a rule scanned by ScanRuleLiterals.
type RuleLiteralInput struct {
	ID          string
	Metric      string
	Metrics     []string
	Regex       string
	Replacement string
	Comment     string
}

// Scrubber pseudonymises credentials and PII using an ephemeral session
// HMAC-SHA256 key. A Scrubber is immutable after construction and safe for
// concurrent use across goroutines.
type Scrubber struct {
	key []byte
}

// NewScrubber returns a Scrubber using a defensive copy of key.
func NewScrubber(key []byte) *Scrubber {
	return &Scrubber{key: append([]byte(nil), key...)}
}

// NewRandomScrubber returns a Scrubber initialised with a 32-byte random key.
func NewRandomScrubber() (*Scrubber, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate redaction key: %w", err)
	}
	return &Scrubber{key: key}, nil
}

var (
	// Phase A URL userinfo credential pattern. Accepts all userinfo characters
	// recognised by RFC 3986 and Go's net/url.Parse (unreserved, percent-encoded,
	// sub-delims !$&'()*+,;=, ':', and '@') plus Unicode letters/digits (\p{L}\p{N})
	// for non-ASCII credentials, without restricting the following host character
	// so non-ASCII UTF-8 hosts, underscore-prefixed hosts, percent-encoded hosts,
	// and empty-host URLs are all scrubbed while preserving authority boundaries.
	phaseAURLUserinfoRe = regexp.MustCompile(`(?i)([A-Za-z][A-Za-z0-9+.-]*://)([A-Za-z0-9\p{L}\p{N}._~%!$&'()*+,;=:@-]+)@`)

	// RFC 3986-safe placeholder emitted by Phase A for URL userinfo.
	phaseAUserinfoExactRe   = regexp.MustCompile(`^redacted-secret-([0-9a-f]{12})$`)
	phaseAUserinfoDisplayRe = regexp.MustCompile(`(://)redacted-secret-([0-9a-f]{12})@`)

	// Phase A built-in high-confidence credential patterns (Detector 1).
	phaseASecretPatterns = []*regexp.Regexp{
		// JWT shape.
		regexp.MustCompile(`eyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}`),
		// AWS access key IDs.
		regexp.MustCompile(`(?:AKIA|ASIA)[0-9A-Z]{16}`),
		// GitHub classic tokens.
		regexp.MustCompile(`gh[pousr]_[A-Za-z0-9_]{36,}`),
		// Grafana Cloud / service account / provisioning tokens.
		regexp.MustCompile(`gl(?:c|sa|p)_[A-Za-z0-9_+/=-]{20,}`),
		// GCP API keys.
		regexp.MustCompile(`AIza[0-9A-Za-z_-]{35}`),
		// PEM private key headers (and full key body when an END marker is present).
		regexp.MustCompile(`-{5}BEGIN [A-Z ]*PRIVATE KEY-{5}(?:[\s\S]*?-{5}END [A-Z ]*PRIVATE KEY-{5})?`),
	}

	// Token boundaries to protect already-inserted placeholders from later passes.
	redactedTokenRe        = regexp.MustCompile(`\[redacted(?::(?:secret|url|email|ip|host|id):[0-9a-f]{12})?\]`)
	wholeRedactedTokenRe   = regexp.MustCompile(`^\[redacted:(?:secret|url|email|ip|host|id):[0-9a-f]{12}\]$`)
	encodedRedactedTokenRe = regexp.MustCompile(`(?i)%5Bredacted:(secret|url|email|ip|host|id):([0-9a-f]{12})%5D`)

	// Phase B Detector 2: supported URL schemes. Single quotes are allowed inside
	// candidates so literal apostrophes in paths, queries, or fragments (such as
	// "?name=O'Connor&token=private") stay inside the URL; enclosing single
	// quotes are trimmed in redactURLsSegment when the URL opens after '\''.
	urlCandidateRe = regexp.MustCompile(`(?i)(?:https?|grpc|wss?|postgres)://[^\s"<>` + "`" + `]+`)

	// Phase B Detector 3: RFC 5322-style email addresses.
	emailRe      = regexp.MustCompile(`[A-Za-z0-9._%+-]+@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)*\.[A-Za-z]{2,}`)
	emailWholeRe = regexp.MustCompile(`^[A-Za-z0-9._%+-]+@[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)*\.[A-Za-z]{2,}$`)

	// Phase B Detector 4: bracketed IPv6, unbracketed IPv6, and IPv4.
	// Optional /prefix CIDR suffixes are checked explicitly after boundary
	// validation so a slash-separated path like 192.0.2.5/198.51.100.6 does not
	// swallow the first octet of the second IP.
	bracketedIPv6Re = regexp.MustCompile(`\[([0-9A-Fa-f:.%]+)\]`)
	ipv6CandidateRe = regexp.MustCompile(`(?:[0-9A-Fa-f]+:[0-9A-Fa-f:]*:[0-9A-Fa-f:.]*|::[0-9A-Fa-f][0-9A-Fa-f:.]*)(?:%[A-Za-z0-9._-]+)?`)
	ipv4CandidateRe = regexp.MustCompile(`(?:\d{1,3}\.){3}\d{1,3}`)

	// Phase B Detector 5: dotted hostname candidates.
	fqdnCandidateRe = regexp.MustCompile(`[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+`)

	// Exemptions for Detectors 2-6 only (never Detector 1).
	exemptIPPrefixes = []netip.Prefix{
		netip.MustParsePrefix("192.0.2.0/24"),
		netip.MustParsePrefix("198.51.100.0/24"),
		netip.MustParsePrefix("203.0.113.0/24"),
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("::1/128"),
	}

	// Curated FQDN TLD and internal-suffix allowlist for Detector 5.
	curatedHostSuffixes = []string{
		".cluster.local",
		".internal",
		".local",
		".cloud",
		".corp",
		".home",
		".arpa",
		".com",
		".net",
		".org",
		".dev",
		".app",
		".gov",
		".edu",
		".lan",
		".svc",
		".io",
		".co",
		".uk",
		".de",
		".fr",
		".eu",
	}

	// Exact 28 lowercased sensitive label keys for Detector 6.
	sensitiveLabelKeys = map[string]struct{}{
		"instance":          {},
		"host":              {},
		"hostname":          {},
		"host_name":         {},
		"node":              {},
		"k8s_node_name":     {},
		"pod":               {},
		"k8s_pod_name":      {},
		"exported_instance": {},
		"client_ip":         {},
		"client_address":    {},
		"remote_addr":       {},
		"user":              {},
		"username":          {},
		"user_id":           {},
		"email":             {},
		"account":           {},
		"account_id":        {},
		"tenant":            {},
		"tenant_id":         {},
		"customer":          {},
		"org":               {},
		"url":               {},
		"target":            {},
		"address":           {},
		"peer":              {},
		"src":               {},
		"dst":               {},
	}

	// Compiled RE2 patterns from embedded identifier-patterns.txt.
	identifierPatterns []*regexp.Regexp

	// Deterministic zero-key scrubber used solely for class detection in ScanRuleLiterals.
	scanScrubber = NewScrubber(make([]byte, 32))
)

func init() {
	patterns, err := parseIdentifierPatterns(identifierPatternsRaw)
	if err != nil {
		panic(fmt.Sprintf("redact: load embedded identifier-patterns.txt: %v", err))
	}
	identifierPatterns = patterns
}

func parseIdentifierPatterns(raw []byte) ([]*regexp.Regexp, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("identifier patterns file is empty")
	}
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	lines := strings.Split(text, "\n")
	compiled := make([]*regexp.Regexp, 0, len(lines))
	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		re, err := regexp.Compile("(?i)" + trimmed)
		if err != nil {
			return nil, fmt.Errorf("line %d: compile RE2 pattern: %w", i+1, err)
		}
		compiled = append(compiled, re)
	}
	if len(compiled) == 0 {
		return nil, fmt.Errorf("identifier patterns file contains no active patterns")
	}
	return compiled, nil
}

// canonicalRawValue normalises raw according to its redaction class before HMAC:
//   - email, host: lowercased and whitespace-trimmed
//   - ip: netip.Addr.String() canonical form
//   - secret, url, id: raw matched substring
func canonicalRawValue(class, raw string) string {
	switch class {
	case "email", "host":
		return strings.ToLower(strings.TrimSpace(raw))
	case "ip":
		if addr, err := netip.ParseAddr(strings.TrimSpace(raw)); err == nil {
			return addr.String()
		}
		return strings.TrimSpace(raw)
	default:
		return raw
	}
}

func (s *Scrubber) tagHex(class, raw string) string {
	canonical := canonicalRawValue(class, raw)
	mac := hmac.New(sha256.New, s.key)
	mac.Write([]byte(class))
	mac.Write([]byte(":"))
	mac.Write([]byte(canonical))
	var sum [sha256.Size]byte
	mac.Sum(sum[:0])
	return hex.EncodeToString(sum[:6])
}

func (s *Scrubber) token(class, raw string) string {
	return "[redacted:" + class + ":" + s.tagHex(class, raw) + "]"
}

// ScrubSecrets runs Phase A intern-time built-in credential scrubbing.
//
// It always runs regardless of redaction mode and ignores Detector 2-6
// exemptions. URL userinfo credentials are replaced with an RFC 3986-safe
// placeholder (redacted-secret-<12-hex>@) so net/url.Parse succeeds in Phase B.
// Run ScrubSecrets before TruncateUTF8 so credentials straddling a truncation
// boundary are never partially retained.
func (s *Scrubber) ScrubSecrets(raw string) (scrubbed string, changed bool) {
	if raw == "" {
		return "", false
	}

	cur := raw

	// Scrub URL userinfo first so secrets embedded inside URL credentials become
	// RFC 3986-safe placeholders without square brackets.
	if out, c := s.scrubURLUserinfo(cur); c {
		cur = out
		changed = true
	}

	for _, re := range phaseASecretPatterns {
		if !re.MatchString(cur) {
			continue
		}
		out := re.ReplaceAllStringFunc(cur, func(match string) string {
			return s.token("secret", match)
		})
		if out != cur {
			cur = out
			changed = true
		}
	}

	return cur, changed
}

func (s *Scrubber) scrubURLUserinfo(raw string) (string, bool) {
	matches := phaseAURLUserinfoRe.FindAllStringSubmatchIndex(raw, -1)
	if len(matches) == 0 {
		return raw, false
	}

	var b strings.Builder
	b.Grow(len(raw))
	last := 0
	changed := false

	for _, m := range matches {
		schemeStart := m[2]
		userinfo := raw[m[4]:m[5]]
		if phaseAUserinfoExactRe.MatchString(userinfo) {
			continue
		}
		// Do not cross an enclosing single quote or parenthesis into a separate
		// adjacent value containing '@' (e.g. "a='https://example.com',b='alice@...'").
		if schemeStart > 0 {
			switch raw[schemeStart-1] {
			case '\'':
				if hasClosingSingleQuote(userinfo) {
					continue
				}
			case '(':
				if hasUnbalancedClosingParen(userinfo) {
					continue
				}
			}
		}
		b.WriteString(raw[last:schemeStart])
		b.WriteString(raw[m[2]:m[3]])
		b.WriteString("redacted-secret-")
		b.WriteString(s.tagHex("secret", userinfo))
		b.WriteByte('@')
		last = m[1]
		changed = true
	}

	if !changed {
		return raw, false
	}
	b.WriteString(raw[last:])
	return b.String(), true
}

func renderPhaseAUserinfo(s string) (string, bool) {
	if !strings.Contains(s, "redacted-secret-") {
		return s, false
	}
	out := phaseAUserinfoDisplayRe.ReplaceAllString(s, "${1}[redacted:secret:${2}]@")
	return out, out != s
}

// RedactValue runs Phase B egress redaction on a label value.
//
// In ModeOff, Phase B Detectors 2-6 are skipped, Phase A URL userinfo
// placeholders are rendered in display form ([redacted:secret:<12-hex>]@), and
// isRedacted remains true whenever alreadyScrubbed is true or a placeholder was
// rendered. Any mode other than ModeOff fails closed to ModeStrict.
func (s *Scrubber) RedactValue(labelName, value string, alreadyScrubbed bool, mode string) (redacted string, isRedacted bool) {
	if value == "" {
		return "", alreadyScrubbed
	}
	if mode == ModeOff {
		out, changed := renderPhaseAUserinfo(value)
		return out, alreadyScrubbed || changed
	}

	cur, changed := s.redactPhaseBContent(value)

	// Detector 6: sensitive label-key catch-all -> id.
	// Skips exempt values (only when untouched by earlier detectors) and values
	// that are wholly a single [redacted:<class>:<12-hex>] token.
	if isSensitiveLabelKey(labelName) {
		exempt := !alreadyScrubbed && !changed && isExemptValue(value)
		if !exempt && !wholeRedactedTokenRe.MatchString(cur) {
			return s.token("id", value), true
		}
	}

	return cur, alreadyScrubbed || changed
}

// RedactHelp runs Phase B egress redaction on metric help text.
//
// In ModeOff, only Phase A URL userinfo placeholders are rendered for display.
// Any mode other than ModeOff fails closed to ModeStrict and runs Detectors 2-5.
func (s *Scrubber) RedactHelp(help string, mode string) string {
	if help == "" {
		return ""
	}
	if mode == ModeOff {
		out, _ := renderPhaseAUserinfo(help)
		return out
	}
	out, _ := s.redactPhaseBContent(help)
	return out
}

func (s *Scrubber) redactPhaseBContent(input string) (string, bool) {
	cur := input
	changed := false

	// Scrub any raw URL userinfo first (defence in depth if Phase A did not
	// run) so RFC 3986 userinfo punctuation such as apostrophes or colons
	// becomes an RFC 3986-safe placeholder before Detector 2 parses the URL.
	if out, c := s.scrubURLUserinfo(cur); c {
		cur = out
		changed = true
	}
	if out, c := s.redactURLs(cur); c {
		cur = out
		changed = true
	}
	if out, c := renderPhaseAUserinfo(cur); c {
		cur = out
		changed = true
	}
	if out, c := s.redactEmails(cur); c {
		cur = out
		changed = true
	}
	if out, c := s.redactIPs(cur); c {
		cur = out
		changed = true
	}
	if out, c := s.redactHostsAndPatterns(cur); c {
		cur = out
		changed = true
	}

	return cur, changed
}

// replaceOutsideRedactedTokens applies fn only to spans outside existing
// [redacted:...] and [redacted] tokens so earlier tokens are never corrupted or
// double-redacted.
func replaceOutsideRedactedTokens(s string, fn func(segment string) (string, bool)) (string, bool) {
	locs := redactedTokenRe.FindAllStringIndex(s, -1)
	if len(locs) == 0 {
		return fn(s)
	}

	var b strings.Builder
	b.Grow(len(s))
	last := 0
	changed := false

	for _, loc := range locs {
		if loc[0] > last {
			out, c := fn(s[last:loc[0]])
			b.WriteString(out)
			if c {
				changed = true
			}
		}
		b.WriteString(s[loc[0]:loc[1]])
		last = loc[1]
	}
	if last < len(s) {
		out, c := fn(s[last:])
		b.WriteString(out)
		if c {
			changed = true
		}
	}
	if !changed {
		return s, false
	}
	return b.String(), true
}

// Detector 2: URL redaction via net/url.Parse.
// Runs directly on input (without splitting on Phase A [redacted:secret:...]
// tokens) so a Phase A secret scrubbed inside a URL path or query does not
// truncate the URL before subsequent query parameters or fragments.
func (s *Scrubber) redactURLs(input string) (string, bool) {
	if !strings.Contains(input, "://") {
		return input, false
	}
	return s.redactURLsSegment(input)
}

func (s *Scrubber) redactURLsSegment(seg string) (string, bool) {
	var b strings.Builder
	last := 0
	pos := 0
	changed := false

	for pos < len(seg) {
		rel := urlCandidateRe.FindStringIndex(seg[pos:])
		if rel == nil {
			break
		}
		start := pos + rel[0]
		end := pos + rel[1]
		if start > 0 && isURLSchemeChar(seg[start-1]) {
			pos = start + 1
			continue
		}

		rawCand := seg[start:end]
		if start > 0 {
			switch seg[start-1] {
			case '\'':
				rawCand = trimAtClosingSingleQuote(rawCand)
			case '(':
				rawCand = trimAtUnbalancedClosingParen(rawCand)
			}
		}
		cand := trimURLTrailingPunct(rawCand)
		candEnd := start + len(cand)

		out, c := s.redactSingleURL(cand)
		if c {
			if !changed {
				b.Grow(len(seg))
			}
			b.WriteString(seg[last:start])
			b.WriteString(out)
			last = candEnd
			changed = true
		}
		if candEnd > pos {
			pos = candEnd
		} else {
			pos = end
		}
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

func (s *Scrubber) redactSingleURL(cand string) (string, bool) {
	u, err := url.Parse(cand)
	if err != nil {
		// Fail closed on malformed URLs that still carry content after ://.
		if _, after, ok := strings.Cut(cand, "://"); ok && after != "" {
			return s.token("url", cand), true
		}
		return cand, false
	}

	hasFragment := strings.Contains(cand, "#")
	if u.Host == "" && u.User == nil && u.RawQuery == "" && !hasFragment {
		return cand, false
	}

	changed := false

	// Userinfo: render Phase A placeholder as [redacted:secret:<12-hex>]@, or
	// scrub raw userinfo directly for defence in depth if Phase A was bypassed.
	userPart := ""
	if u.User != nil {
		username := u.User.Username()
		_, hasPass := u.User.Password()
		if !hasPass {
			if m := phaseAUserinfoExactRe.FindStringSubmatch(username); m != nil {
				userPart = "[redacted:secret:" + m[1] + "]@"
				changed = true
			}
		}
		if userPart == "" {
			userPart = s.token("secret", u.User.String()) + "@"
			changed = true
		}
	}

	// Host and port: run Detectors 4 (IP) and 5 (host) on the host component.
	host := u.Hostname()
	port := u.Port()
	redactedHost := host
	hostIsIPv6Literal := strings.Contains(host, ":")

	if host != "" {
		if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
			if !isExemptAddr(addr) {
				redactedHost = s.token("ip", addr.String())
				hostIsIPv6Literal = false
				changed = true
			}
		} else if !isExemptHost(host) && isSensitiveHost(host) {
			redactedHost = s.token("host", host)
			changed = true
		}
	}

	hostPortPart := redactedHost
	if hostIsIPv6Literal {
		hostPortPart = "[" + redactedHost + "]"
	}
	if port != "" {
		hostPortPart += ":" + port
	}

	// Query parameters: preserve parameter order and names, replace every value
	// with literal [redacted] without URL-encoding brackets.
	redactedQuery := ""
	if u.RawQuery != "" {
		redactedQuery = redactRawQuery(u.RawQuery)
		if redactedQuery != u.RawQuery {
			changed = true
		}
	}

	if hasFragment {
		changed = true
	}

	if !changed {
		return cand, false
	}

	pathPart := u.EscapedPath()
	if strings.Contains(u.Path, "[redacted:") {
		pathPart = encodedRedactedTokenRe.ReplaceAllString(pathPart, "[redacted:$1:$2]")
	}

	var b strings.Builder
	b.Grow(len(cand) + 32)
	b.WriteString(u.Scheme)
	b.WriteString("://")
	b.WriteString(userPart)
	b.WriteString(hostPortPart)
	b.WriteString(pathPart)
	if redactedQuery != "" {
		b.WriteByte('?')
		b.WriteString(redactedQuery)
	}
	return b.String(), true
}

func redactRawQuery(rawQuery string) string {
	parts := strings.Split(rawQuery, "&")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if part == "" {
			continue
		}
		key, _, _ := strings.Cut(part, "=")
		out = append(out, key+"=[redacted]")
	}
	return strings.Join(out, "&")
}

func trimURLTrailingPunct(cand string) string {
	for len(cand) > 0 {
		last := cand[len(cand)-1]
		switch last {
		case '.', ',', ';', ':':
			cand = cand[:len(cand)-1]
		case ')':
			if strings.Count(cand, ")") > strings.Count(cand, "(") {
				cand = cand[:len(cand)-1]
			} else {
				return cand
			}
		case ']':
			if strings.Count(cand, "]") > strings.Count(cand, "[") {
				cand = cand[:len(cand)-1]
			} else {
				return cand
			}
		case '}':
			if strings.Count(cand, "}") > strings.Count(cand, "{") {
				cand = cand[:len(cand)-1]
			} else {
				return cand
			}
		default:
			return cand
		}
	}
	return cand
}

// trimAtClosingSingleQuote ends a URL opened after '\” at the first closing
// single quote (end of candidate or immediately followed by a common delimiter)
// while retaining embedded apostrophes such as "O'Connor" inside the URL.
func trimAtClosingSingleQuote(cand string) string {
	for i := 0; i < len(cand); i++ {
		if cand[i] != '\'' {
			continue
		}
		if i+1 == len(cand) || isClosingQuoteFollower(cand[i+1]) {
			return cand[:i]
		}
	}
	return cand
}

func hasClosingSingleQuote(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] == '\'' && (i+1 == len(s) || isClosingQuoteFollower(s[i+1])) {
			return true
		}
	}
	return false
}

func hasUnbalancedClosingParen(s string) bool {
	return len(trimAtUnbalancedClosingParen(s)) < len(s)
}

func trimAtUnbalancedClosingParen(s string) string {
	depth := 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth == 0 {
				return s[:i]
			}
			depth--
		}
	}
	return s
}

func isClosingQuoteFollower(b byte) bool {
	switch b {
	case ',', ';', ')', ']', '}', '>', '.':
		return true
	default:
		return false
	}
}

func isURLSchemeChar(b byte) bool {
	return isASCIIAlphaNum(b) || b == '+' || b == '.' || b == '-'
}

// Detector 3: RFC 5322-style email address redaction.
func (s *Scrubber) redactEmails(input string) (string, bool) {
	if !strings.ContainsRune(input, '@') {
		return input, false
	}
	return replaceOutsideRedactedTokens(input, s.redactEmailsSegment)
}

func (s *Scrubber) redactEmailsSegment(seg string) (string, bool) {
	locs := emailRe.FindAllStringIndex(seg, -1)
	if len(locs) == 0 {
		return seg, false
	}

	var b strings.Builder
	b.Grow(len(seg))
	last := 0
	changed := false

	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if end < len(seg) && (isASCIIAlphaNum(seg[end]) || seg[end] == '-') {
			continue
		}
		for start < end && seg[start] == '.' {
			start++
		}
		cand := seg[start:end]
		local, domain, ok := strings.Cut(cand, "@")
		if !ok || local == "" || isExemptHost(domain) {
			continue
		}
		b.WriteString(seg[last:start])
		b.WriteString(s.token("email", cand))
		last = end
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

// Detector 4: whole-value and inline IPv4/IPv6/CIDR redaction.
func (s *Scrubber) redactIPs(input string) (string, bool) {
	// Whole-value fast paths preserve port and CIDR suffixes cleanly.
	if !strings.Contains(input, "[redacted") {
		if addr, err := netip.ParseAddr(input); err == nil {
			if isExemptAddr(addr) {
				return input, false
			}
			return s.token("ip", addr.String()), true
		}
		if pfx, err := netip.ParsePrefix(input); err == nil {
			if isExemptPrefix(pfx) {
				return input, false
			}
			_, bits, _ := strings.Cut(input, "/")
			return s.token("ip", pfx.Addr().String()) + "/" + bits, true
		}
		if host, port, err := net.SplitHostPort(input); err == nil && isValidPort(port) {
			if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
				if isExemptAddr(addr) {
					return input, false
				}
				return s.token("ip", addr.String()) + ":" + port, true
			}
		}
	}

	cur := input
	changed := false

	// Run IPv6 before IPv4 so IPv4-mapped IPv6 literals (::ffff:...) are matched
	// as a single IPv6 token rather than partially rewritten as IPv4.
	if strings.ContainsRune(cur, ':') {
		if out, c := replaceOutsideRedactedTokens(cur, s.redactBracketedIPv6Segment); c {
			cur = out
			changed = true
		}
		if out, c := replaceOutsideRedactedTokens(cur, s.redactUnbracketedIPv6Segment); c {
			cur = out
			changed = true
		}
	}
	if strings.ContainsRune(cur, '.') {
		if out, c := replaceOutsideRedactedTokens(cur, s.redactIPv4Segment); c {
			cur = out
			changed = true
		}
	}

	return cur, changed
}

func (s *Scrubber) redactBracketedIPv6Segment(seg string) (string, bool) {
	if !strings.ContainsRune(seg, '[') {
		return seg, false
	}
	locs := bracketedIPv6Re.FindAllStringSubmatchIndex(seg, -1)
	if len(locs) == 0 {
		return seg, false
	}

	var b strings.Builder
	b.Grow(len(seg))
	last := 0
	changed := false

	for _, loc := range locs {
		inner := seg[loc[2]:loc[3]]
		addr, err := netip.ParseAddr(inner)
		if err != nil || !addr.Is6() || isExemptAddr(addr) {
			continue
		}
		b.WriteString(seg[last:loc[0]])
		b.WriteString(s.token("ip", addr.String()))
		last = loc[1]
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

func (s *Scrubber) redactUnbracketedIPv6Segment(seg string) (string, bool) {
	var b strings.Builder
	last := 0
	pos := 0
	changed := false

	for pos < len(seg) {
		rel := ipv6CandidateRe.FindStringIndex(seg[pos:])
		if rel == nil {
			break
		}
		start := pos + rel[0]
		end := pos + rel[1]

		if start > 0 && isASCIIAlphaNum(seg[start-1]) {
			// Match started mid-word (e.g. "c:2001:db8::1" inside
			// "src:2001:db8::1"). Retry after the next ':' inside the match so
			// a real IPv6 following a colon-separated word prefix is not skipped.
			if colon := strings.IndexByte(seg[start:end], ':'); colon >= 0 {
				pos = start + colon + 1
			} else {
				pos = end
			}
			continue
		}

		// Reject a match embedded in a longer colon-hex sequence (such as a
		// MAC address, timestamp, or 9-group hex dump) while allowing word
		// prefixes like "src:", "node:", "ipv6:", or "deadbeef:".
		if start > 0 && seg[start-1] == ':' && isPrecededByHexGroup(seg, start-1) {
			pos = end
			continue
		}

		// Trim trailing sentence period (never part of a valid IPv6 literal).
		candEnd := end
		for candEnd > start && seg[candEnd-1] == '.' {
			candEnd--
		}
		if candEnd < len(seg) && (isASCIIAlphaNum(seg[candEnd]) || seg[candEnd] == ':') {
			pos = end
			continue
		}

		ipPart := seg[start:candEnd]

		// Check for a valid trailing /prefix CIDR suffix with clean boundary.
		if bits, cidrEnd, ok := parseTrailingCIDRBits(seg, candEnd, 3); ok {
			if pfx, err := netip.ParsePrefix(ipPart + "/" + bits); err == nil && pfx.Addr().Is6() {
				if isExemptPrefix(pfx) {
					pos = cidrEnd
					continue
				}
				if !changed {
					b.Grow(len(seg))
				}
				b.WriteString(seg[last:start])
				b.WriteString(s.token("ip", pfx.Addr().String()))
				b.WriteByte('/')
				b.WriteString(bits)
				last = cidrEnd
				pos = cidrEnd
				changed = true
				continue
			}
		}

		addr, err := netip.ParseAddr(ipPart)
		if err != nil {
			// If the leading colon-delimited segment exceeds 4 hex digits
			// (e.g. "deadbeef:2001:db8::1"), it is an identifier prefix rather
			// than an IPv6 hextet; retry immediately after that colon.
			if firstColon := strings.IndexByte(ipPart, ':'); firstColon > 4 {
				pos = start + firstColon + 1
			} else {
				pos = end
			}
			continue
		}
		if !addr.Is6() || isExemptAddr(addr) {
			pos = end
			continue
		}
		if !changed {
			b.Grow(len(seg))
		}
		b.WriteString(seg[last:start])
		b.WriteString(s.token("ip", addr.String()))
		last = candEnd
		pos = candEnd
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

// isPrecededByHexGroup reports whether the token immediately before
// seg[colonIdx] looks like a 1..4 digit IPv6/MAC hex group (or another colon),
// rather than an identifier prefix such as "src:", "node:", or "deadbeef:".
func isPrecededByHexGroup(seg string, colonIdx int) bool {
	if colonIdx <= 0 {
		return false
	}
	if seg[colonIdx-1] == ':' {
		return true
	}
	tokStart := colonIdx
	for tokStart > 0 && isASCIIAlphaNum(seg[tokStart-1]) {
		tokStart--
	}
	tokLen := colonIdx - tokStart
	if tokLen == 0 || tokLen > 4 {
		return false
	}
	for i := tokStart; i < colonIdx; i++ {
		if !isASCIIHex(seg[i]) {
			return false
		}
	}
	return true
}

func (s *Scrubber) redactIPv4Segment(seg string) (string, bool) {
	locs := ipv4CandidateRe.FindAllStringIndex(seg, -1)
	if len(locs) == 0 {
		return seg, false
	}

	var b strings.Builder
	b.Grow(len(seg))
	last := 0
	changed := false

	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if start < last {
			continue
		}
		if start > 0 && (isASCIIAlphaNum(seg[start-1]) || seg[start-1] == '.') {
			continue
		}

		ipPart := seg[start:end]

		// Check for a valid trailing /prefix CIDR suffix with clean boundary.
		if bits, cidrEnd, ok := parseTrailingCIDRBits(seg, end, 2); ok {
			if pfx, err := netip.ParsePrefix(ipPart + "/" + bits); err == nil && pfx.Addr().Is4() {
				if isExemptPrefix(pfx) {
					continue
				}
				b.WriteString(seg[last:start])
				b.WriteString(s.token("ip", pfx.Addr().String()))
				b.WriteByte('/')
				b.WriteString(bits)
				last = cidrEnd
				changed = true
				continue
			}
		}

		// Guard against longer dotted version numbers (1.2.3.4.5) and glued tokens.
		if end < len(seg) {
			next := seg[end]
			if isASCIIAlphaNum(next) {
				continue
			}
			if next == '.' && end+1 < len(seg) && isASCIIDigit(seg[end+1]) {
				continue
			}
		}

		addr, err := netip.ParseAddr(ipPart)
		if err != nil || !addr.Is4() || isExemptAddr(addr) {
			continue
		}
		b.WriteString(seg[last:start])
		b.WriteString(s.token("ip", addr.String()))
		last = end
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

// Detector 5: curated FQDN suffixes and embedded identifier-patterns.txt.
func (s *Scrubber) redactHostsAndPatterns(input string) (string, bool) {
	cur := input
	changed := false

	// Run curated FQDN matching first so full hostnames (including private
	// overlay domains matched by identifier-patterns.txt) are replaced as a
	// single host token rather than partially rewritten by a suffix pattern.
	if strings.ContainsRune(cur, '.') {
		if out, c := replaceOutsideRedactedTokens(cur, s.redactCuratedFQDNSSegment); c {
			cur = out
			changed = true
		}
	}

	for _, re := range identifierPatterns {
		if !re.MatchString(cur) {
			continue
		}
		out, c := replaceOutsideRedactedTokens(cur, func(seg string) (string, bool) {
			return s.redactIdentifierPatternSegment(seg, re)
		})
		if c {
			cur = out
			changed = true
		}
	}

	return cur, changed
}

func (s *Scrubber) redactCuratedFQDNSSegment(seg string) (string, bool) {
	locs := fqdnCandidateRe.FindAllStringIndex(seg, -1)
	if len(locs) == 0 {
		return seg, false
	}

	var b strings.Builder
	b.Grow(len(seg))
	last := 0
	changed := false

	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if start > 0 && (isASCIIAlphaNum(seg[start-1]) || seg[start-1] == '.' || seg[start-1] == '-') {
			continue
		}
		if end < len(seg) {
			next := seg[end]
			if isASCIIAlphaNum(next) || next == '-' {
				continue
			}
			if next == '.' && end+1 < len(seg) && isASCIIAlphaNum(seg[end+1]) {
				continue
			}
		}

		cand := seg[start:end]
		if isExemptHost(cand) || !hasCuratedHostSuffix(cand) {
			continue
		}
		b.WriteString(seg[last:start])
		b.WriteString(s.token("host", cand))
		last = end
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

func (s *Scrubber) redactIdentifierPatternSegment(seg string, re *regexp.Regexp) (string, bool) {
	locs := re.FindAllStringIndex(seg, -1)
	if len(locs) == 0 {
		return seg, false
	}

	var b strings.Builder
	b.Grow(len(seg))
	last := 0
	changed := false

	for _, loc := range locs {
		start, end := loc[0], loc[1]
		if start < last {
			continue
		}
		// If a domain-suffix pattern matched starting at '.', expand leftward
		// over DNS label characters so the host prefix is not leaked. Likewise
		// expand leftward over local-part characters for consumer mailbox
		// patterns starting at '@'.
		switch seg[start] {
		case '.':
			expStart := start
			for expStart > last && isHostLabelChar(seg[expStart-1]) {
				expStart--
			}
			for expStart < start && (seg[expStart] == '.' || seg[expStart] == '-') {
				expStart++
			}
			start = expStart
		case '@':
			expStart := start
			for expStart > last && isEmailLocalChar(seg[expStart-1]) {
				expStart--
			}
			for expStart < start && seg[expStart] == '.' {
				expStart++
			}
			start = expStart
		}

		matched := seg[start:end]
		if isExemptHost(matched) {
			continue
		}
		b.WriteString(seg[last:start])
		b.WriteString(s.token("host", matched))
		last = end
		changed = true
	}

	if !changed {
		return seg, false
	}
	b.WriteString(seg[last:])
	return b.String(), true
}

// ScanRuleLiterals scans every rule's metric, metrics, regex, replacement, and
// comment fields through Detectors 1-5 and returns deduplicated privacy warnings
// in deterministic order.
func ScanRuleLiterals(rules []RuleLiteralInput) []RulePrivacyWarning {
	warnings := make([]RulePrivacyWarning, 0)
	if len(rules) == 0 {
		return warnings
	}

	type dedupKey struct {
		ruleID string
		field  string
		class  string
	}
	seen := make(map[dedupKey]struct{})

	emit := func(ruleID, field, text string, isRegex bool) {
		if text == "" {
			return
		}
		for _, class := range detectClasses1to5(text, isRegex) {
			k := dedupKey{ruleID: ruleID, field: field, class: class}
			if _, ok := seen[k]; ok {
				continue
			}
			seen[k] = struct{}{}
			warnings = append(warnings, RulePrivacyWarning{
				RuleID:       ruleID,
				Field:        field,
				MatchedClass: class,
			})
		}
	}

	for _, r := range rules {
		emit(r.ID, "metric", r.Metric, false)
		for _, m := range r.Metrics {
			emit(r.ID, "metrics", m, false)
		}
		emit(r.ID, "regex", r.Regex, true)
		emit(r.ID, "replacement", r.Replacement, false)
		emit(r.ID, "comment", r.Comment, false)
	}

	return warnings
}

func detectClasses1to5(raw string, isRegex bool) []string {
	input := raw
	if isRegex {
		input = normaliseRegexForScan(raw)
	}

	classes := make([]string, 0, 2)
	cur := input

	if out, c := scanScrubber.ScrubSecrets(cur); c {
		classes = append(classes, "secret")
		cur = out
	}
	if out, c := scanScrubber.redactURLs(cur); c {
		classes = append(classes, "url")
		cur = out
	}
	if out, c := renderPhaseAUserinfo(cur); c {
		cur = out
	}
	if out, c := scanScrubber.redactEmails(cur); c {
		classes = append(classes, "email")
		cur = out
	}
	if out, c := scanScrubber.redactIPs(cur); c {
		classes = append(classes, "ip")
		cur = out
	}
	if _, c := scanScrubber.redactHostsAndPatterns(cur); c {
		classes = append(classes, "host")
	}

	return classes
}

// normaliseRegexForScan unescapes literal RE2 dots (\.) and strips unescaped
// outer ^ / $ anchors so literal IPs, emails, URLs, and hostnames inside
// Prometheus relabel regexes are classified identically to plain text.
func normaliseRegexForScan(pattern string) string {
	s := strings.ReplaceAll(pattern, `\.`, ".")
	s = strings.TrimPrefix(s, "^")
	if strings.HasSuffix(s, "$") && !strings.HasSuffix(s, `\$`) {
		s = strings.TrimSuffix(s, "$")
	}
	return s
}

// TruncateUTF8 returns the longest prefix of s whose byte length is at most
// maxBytes without splitting a multi-byte UTF-8 rune.
func TruncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// Exemptions and classification helpers.

func isExemptAddr(addr netip.Addr) bool {
	if !addr.IsValid() {
		return false
	}
	for _, pfx := range exemptIPPrefixes {
		if pfx.Contains(addr) {
			return true
		}
	}
	return false
}

func isExemptPrefix(pfx netip.Prefix) bool {
	if !pfx.IsValid() {
		return false
	}
	masked := pfx.Masked()
	for _, exempt := range exemptIPPrefixes {
		if masked.Bits() >= exempt.Bits() && exempt.Contains(masked.Addr()) {
			return true
		}
	}
	return false
}

func isExemptHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if !isValidHostname(h) {
		return false
	}
	if h == "localhost" || h == "example.com" || strings.HasSuffix(h, ".example.com") {
		return true
	}
	for _, sfx := range []string{".example", ".invalid", ".test"} {
		if strings.HasSuffix(h, sfx) && len(h) > len(sfx) {
			return true
		}
	}
	return false
}

// isValidHostname checks RFC 1123 whole-hostname syntax on a lowercased
// hostname without a trailing root dot.
func isValidHostname(h string) bool {
	if h == "" || len(h) > 253 {
		return false
	}
	labelStart := 0
	for i := 0; i <= len(h); i++ {
		if i < len(h) && h[i] != '.' {
			b := h[i]
			if (b < 'a' || b > 'z') && (b < '0' || b > '9') && b != '-' {
				return false
			}
			continue
		}
		labelLen := i - labelStart
		if labelLen == 0 || labelLen > 63 {
			return false
		}
		if h[labelStart] == '-' || h[i-1] == '-' {
			return false
		}
		labelStart = i + 1
	}
	return true
}

// isExemptValue reports whether the entire value falls under the Detector 2-6
// exemptions (RFC 5737, loopback, or RFC 2606 example domains).
func isExemptValue(val string) bool {
	s := strings.TrimSpace(val)
	if s == "" {
		return false
	}
	if addr, err := netip.ParseAddr(s); err == nil {
		return isExemptAddr(addr)
	}
	if pfx, err := netip.ParsePrefix(s); err == nil {
		return isExemptPrefix(pfx)
	}
	if host, port, err := net.SplitHostPort(s); err == nil && isValidPort(port) {
		if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
			return isExemptAddr(addr)
		}
		if isExemptHost(host) {
			return true
		}
	}
	if isExemptHost(s) {
		return true
	}
	if emailWholeRe.MatchString(s) {
		if _, domain, ok := strings.Cut(s, "@"); ok && isExemptHost(domain) {
			return true
		}
	}
	if strings.Contains(s, "://") {
		if u, err := url.Parse(s); err == nil && isSupportedURLScheme(u.Scheme) &&
			u.User == nil && u.RawQuery == "" && !strings.Contains(s, "#") && u.Hostname() != "" {
			host := u.Hostname()
			if addr, parseErr := netip.ParseAddr(host); parseErr == nil {
				return isExemptAddr(addr)
			}
			return isExemptHost(host)
		}
	}
	return false
}

func isSupportedURLScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "http", "https", "grpc", "ws", "wss", "postgres":
		return true
	default:
		return false
	}
}

func hasCuratedHostSuffix(host string) bool {
	lower := strings.ToLower(strings.TrimSuffix(host, "."))
	for _, sfx := range curatedHostSuffixes {
		if strings.HasSuffix(lower, sfx) && len(lower) > len(sfx) {
			return true
		}
	}
	return false
}

func isSensitiveHost(host string) bool {
	if hasCuratedHostSuffix(host) {
		return true
	}
	for _, re := range identifierPatterns {
		if re.MatchString(host) {
			return true
		}
	}
	return false
}

func isSensitiveLabelKey(labelName string) bool {
	_, ok := sensitiveLabelKeys[strings.ToLower(labelName)]
	return ok
}

func parseTrailingCIDRBits(seg string, end, maxDigits int) (bits string, cidrEnd int, ok bool) {
	if end >= len(seg) || seg[end] != '/' {
		return "", end, false
	}
	i := end + 1
	for i < len(seg) && i-(end+1) < maxDigits && isASCIIDigit(seg[i]) {
		i++
	}
	if i == end+1 {
		return "", end, false
	}
	if i < len(seg) && (isASCIIAlphaNum(seg[i]) || seg[i] == '.') {
		return "", end, false
	}
	return seg[end+1 : i], i, true
}

func isValidPort(port string) bool {
	if port == "" || len(port) > 5 {
		return false
	}
	for i := 0; i < len(port); i++ {
		if !isASCIIDigit(port[i]) {
			return false
		}
	}
	n, err := strconv.Atoi(port)
	return err == nil && n >= 0 && n <= 65535
}

func isASCIIDigit(b byte) bool {
	return b >= '0' && b <= '9'
}

func isASCIIHex(b byte) bool {
	return isASCIIDigit(b) || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
}

func isASCIIAlphaNum(b byte) bool {
	return isASCIIDigit(b) || (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z')
}

func isHostLabelChar(b byte) bool {
	return isASCIIAlphaNum(b) || b == '-' || b == '.'
}

func isEmailLocalChar(b byte) bool {
	return isASCIIAlphaNum(b) || b == '.' || b == '_' || b == '%' || b == '+' || b == '-'
}
