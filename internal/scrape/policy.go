// SPDX-License-Identifier: Apache-2.0

// Package scrape implements cardiscope's SSRF-hardened active /metrics URL
// scraper, allowlist/IP egress policy, DNS-TOCTOU-safe HTTP client, and
// per-session interval target manager.
package scrape

import (
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"strconv"
	"strings"

	"github.com/rknightion/cardiscope/internal/config"
)

// BlockTier classifies an IP address under cardiscope's egress policy.
type BlockTier uint8

const (
	// TierAllowed permits egress whenever the target matches -scrape-allow-hosts.
	TierAllowed BlockTier = iota
	// TierPrivate requires -scrape-allow-private=true in addition to allowlist matching.
	TierPrivate
	// TierLoopback requires -scrape-allow-private=true AND an explicit literal
	// loopback IP or loopback CIDR rule in -scrape-allow-hosts.
	TierLoopback
	// TierBlockedAlways is unconditionally denied regardless of flags or allowlist.
	TierBlockedAlways
)

// ValidatedURL holds a syntactically validated, canonicalised scrape target URL.
type ValidatedURL struct {
	Raw           string
	Canonical     string
	Scheme        string
	Host          string
	Port          uint16
	IsIP          bool
	Addr          netip.Addr
	AllowLoopback bool
}

type ruleKind uint8

const (
	ruleExactHost ruleKind = iota + 1
	ruleWildcardHost
	ruleExactIP
	ruleCIDR
)

type allowRule struct {
	kind       ruleKind
	host       string       // exact hostname or wildcard suffix (without "*.")
	addr       netip.Addr   // exact IP (unmapped)
	prefix     netip.Prefix // masked CIDR
	port       uint16       // 0 means any valid port 1..65535
	isLoopback bool
}

// Policy holds immutable compiled operator allowlist rules and private-IP
// opt-in configuration.
type Policy struct {
	rules           []allowRule
	allowPrivate    bool
	hasLoopbackRule bool
}

var (
	// IPv4 Tier 1 unconditional deny ranges (constructed via AddrFrom4).
	ipv4Unspecified  = netip.PrefixFrom(netip.AddrFrom4([4]byte{0, 0, 0, 0}), 8)
	ipv4AlibabaIMDS  = netip.PrefixFrom(netip.AddrFrom4([4]byte{100, 100, 100, 200}), 32)
	ipv4LinkLocal    = netip.PrefixFrom(netip.AddrFrom4([4]byte{169, 254, 0, 0}), 16)
	ipv4IETFProtocol = netip.PrefixFrom(netip.AddrFrom4([4]byte{192, 0, 0, 0}), 24)
	ipv4Relay6to4    = netip.PrefixFrom(netip.AddrFrom4([4]byte{192, 88, 99, 0}), 24)
	ipv4Multicast    = netip.PrefixFrom(netip.AddrFrom4([4]byte{224, 0, 0, 0}), 4)
	ipv4Reserved     = netip.PrefixFrom(netip.AddrFrom4([4]byte{240, 0, 0, 0}), 4)
	ipv4Broadcast    = netip.PrefixFrom(netip.AddrFrom4([4]byte{255, 255, 255, 255}), 32)

	ipv4BroadTier1 = []netip.Prefix{
		ipv4Unspecified,
		ipv4LinkLocal,
		ipv4IETFProtocol,
		ipv4Relay6to4,
		ipv4Multicast,
		ipv4Reserved,
	}

	// IPv4 Tier 2 loopback and private ranges.
	ipv4Loopback = netip.PrefixFrom(netip.AddrFrom4([4]byte{127, 0, 0, 0}), 8)
	ipv4RFC1918A = netip.PrefixFrom(netip.AddrFrom4([4]byte{10, 0, 0, 0}), 8)
	ipv4RFC1918B = netip.PrefixFrom(netip.AddrFrom4([4]byte{172, 16, 0, 0}), 12)
	ipv4RFC1918C = netip.PrefixFrom(netip.AddrFrom4([4]byte{192, 168, 0, 0}), 16)
	ipv4CGNAT    = netip.PrefixFrom(netip.AddrFrom4([4]byte{100, 64, 0, 0}), 10)
	ipv4Bench    = netip.PrefixFrom(netip.AddrFrom4([4]byte{198, 18, 0, 0}), 15)

	ipv4PrivateRanges = []netip.Prefix{
		ipv4RFC1918A,
		ipv4RFC1918B,
		ipv4RFC1918C,
		ipv4CGNAT,
		ipv4Bench,
	}

	// IPv6 ranges.
	ipv6Loopback  = netip.MustParsePrefix("::1/128")
	ipv6ULA       = netip.MustParsePrefix("fc00::/7")
	ipv6AWSIMDS   = netip.MustParsePrefix("fd00:ec2::254/128")
	ipv6Global    = netip.MustParsePrefix("2000::/3")
	ipv6Teredo    = netip.MustParsePrefix("2001::/32")
	ipv6To4       = netip.MustParsePrefix("2002::/16")
	ipv6ORCHIDv1  = netip.MustParsePrefix("2001:10::/28")
	ipv6ORCHIDv2  = netip.MustParsePrefix("2001:20::/28")
	ipv6Bench     = netip.MustParsePrefix("2001:2::/48")
	ipv6LinkLocal = netip.MustParsePrefix("fe80::/10")
	ipv6Multicast = netip.MustParsePrefix("ff00::/8")
	ipv6NAT64     = netip.MustParsePrefix("64:ff9b::/96")
	ipv6NAT64Loc  = netip.MustParsePrefix("64:ff9b:1::/48")
	ipv6Compat    = netip.MustParsePrefix("::/96")
	ipv6Discard   = netip.MustParsePrefix("100::/64")
	ipv6SiteLocal = netip.MustParsePrefix("fec0::/10")

	ipv6BroadTier1 = []netip.Prefix{
		ipv6LinkLocal,
		ipv6Multicast,
		ipv6NAT64,
		ipv6NAT64Loc,
		ipv6Teredo,
		ipv6To4,
		ipv6ORCHIDv1,
		ipv6ORCHIDv2,
		ipv6Compat,
		ipv6Discard,
		ipv6SiteLocal,
	}

	ipv6GlobalTier1 = []netip.Prefix{
		ipv6Teredo,
		ipv6To4,
		ipv6ORCHIDv1,
		ipv6ORCHIDv2,
	}
)

// ParsePolicy validates and compiles operator-supplied -scrape-allow-hosts
// entries against Tier 1 and Tier 2 CIDR/IP safety rules. It is the sole
// authoritative startup validator for scrape allowlist grammar and IP tiers.
func ParsePolicy(rawAllowHosts []string, allowPrivate bool) (*Policy, error) {
	if len(rawAllowHosts) == 0 {
		return nil, errors.New("scrape policy: at least one -scrape-allow-hosts entry is required")
	}
	if len(rawAllowHosts) > config.ScrapeMaxAllowHosts {
		return nil, fmt.Errorf("scrape policy: at most %d -scrape-allow-hosts entries are permitted", config.ScrapeMaxAllowHosts)
	}

	p := &Policy{
		rules:        make([]allowRule, 0, len(rawAllowHosts)),
		allowPrivate: allowPrivate,
	}

	for _, raw := range rawAllowHosts {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			return nil, errors.New("scrape policy: empty allowlist entry")
		}
		if err := validateAllowEntryASCII(entry); err != nil {
			return nil, err
		}

		rule, err := parseAllowRule(entry, allowPrivate)
		if err != nil {
			return nil, err
		}
		if rule.isLoopback {
			p.hasLoopbackRule = true
		}
		p.rules = append(p.rules, rule)
	}

	return p, nil
}

func validateAllowEntryASCII(entry string) error {
	if len(entry) > config.ScrapeMaxURLBytes {
		return errors.New("scrape policy: allowlist entry too long")
	}
	for i := range len(entry) {
		b := entry[i]
		if b <= 0x20 || b >= 0x7f || b == '%' || b == '\\' || b == '@' || b == '?' || b == '#' {
			return errors.New("scrape policy: allowlist entry contains invalid characters")
		}
	}
	if strings.Contains(entry, "://") {
		return errors.New("scrape policy: allowlist entries must not include a URL scheme")
	}
	return nil
}

func parseAllowRule(entry string, allowPrivate bool) (allowRule, error) {
	// 1. CIDR prefix (prefix/len).
	if strings.ContainsRune(entry, '/') {
		return parseCIDRRule(entry, allowPrivate)
	}

	// 2. Bare IPv6 literal without brackets or port (e.g. 2001:db8::1 or ::1).
	if strings.Count(entry, ":") >= 2 && !strings.HasPrefix(entry, "[") {
		addr, err := netip.ParseAddr(entry)
		if err != nil || addr.Zone() != "" {
			return allowRule{}, errors.New("scrape policy: invalid IPv6 allowlist entry")
		}
		return buildExactIPRule(addr, 0, allowPrivate)
	}

	// 3. Bracketed IPv6 literal ([ipv6] or [ipv6]:port).
	if strings.HasPrefix(entry, "[") {
		closeIdx := strings.IndexByte(entry, ']')
		if closeIdx <= 1 {
			return allowRule{}, errors.New("scrape policy: malformed bracketed IPv6 allowlist entry")
		}
		rawIP := entry[1:closeIdx]
		rest := entry[closeIdx+1:]
		var port uint16
		if rest != "" {
			if !strings.HasPrefix(rest, ":") {
				return allowRule{}, errors.New("scrape policy: malformed port on bracketed IPv6 allowlist entry")
			}
			var ok bool
			port, ok = parseStrictPort(rest[1:])
			if !ok {
				return allowRule{}, errors.New("scrape policy: invalid port in allowlist entry")
			}
		}
		addr, err := netip.ParseAddr(rawIP)
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return allowRule{}, errors.New("scrape policy: invalid bracketed IPv6 address")
		}
		return buildExactIPRule(addr, port, allowPrivate)
	}

	if strings.ContainsAny(entry, "[]") {
		return allowRule{}, errors.New("scrape policy: unexpected brackets in allowlist entry")
	}

	hostPart := entry
	var port uint16
	if colonIdx := strings.IndexByte(entry, ':'); colonIdx >= 0 {
		if strings.IndexByte(entry[colonIdx+1:], ':') >= 0 {
			return allowRule{}, errors.New("scrape policy: invalid host:port in allowlist entry")
		}
		hostPart = entry[:colonIdx]
		var ok bool
		port, ok = parseStrictPort(entry[colonIdx+1:])
		if !ok {
			return allowRule{}, errors.New("scrape policy: invalid port in allowlist entry")
		}
	}

	hostPart = strings.ToLower(hostPart)
	if hostPart == "" {
		return allowRule{}, errors.New("scrape policy: empty host in allowlist entry")
	}

	// 4. Exact IPv4 literal.
	if addr, err := netip.ParseAddr(hostPart); err == nil && addr.Is4() && addr.Zone() == "" {
		return buildExactIPRule(addr, port, allowPrivate)
	}

	// 5. Subdomain wildcard (*.suffix).
	if strings.HasPrefix(hostPart, "*.") {
		suffix := hostPart[2:]
		if strings.ContainsRune(suffix, '*') {
			return allowRule{}, errors.New("scrape policy: wildcard '*' is only allowed as the leftmost label")
		}
		if !isValidDNSHostname(suffix) || strings.Count(suffix, ".") < 1 {
			return allowRule{}, errors.New("scrape policy: wildcard suffix must contain at least two valid DNS labels")
		}
		return allowRule{
			kind: ruleWildcardHost,
			host: suffix,
			port: port,
		}, nil
	}

	if strings.ContainsRune(hostPart, '*') {
		return allowRule{}, errors.New("scrape policy: bare or partial wildcards are not permitted")
	}

	// 6. Exact DNS hostname.
	if !isValidDNSHostname(hostPart) {
		return allowRule{}, errors.New("scrape policy: invalid hostname in allowlist entry")
	}
	return allowRule{
		kind: ruleExactHost,
		host: hostPart,
		port: port,
	}, nil
}

func buildExactIPRule(addr netip.Addr, port uint16, allowPrivate bool) (allowRule, error) {
	if !addr.IsValid() || addr.Zone() != "" {
		return allowRule{}, errors.New("scrape policy: invalid IP address")
	}
	unmapped := addr.Unmap()
	tier := classifyIP(unmapped)
	switch tier {
	case TierBlockedAlways:
		return allowRule{}, errors.New("scrape policy: unconditionally blocked IP address cannot be allowlisted")
	case TierPrivate:
		if !allowPrivate {
			return allowRule{}, errors.New("scrape policy: private IP allowlist entry requires -scrape-allow-private")
		}
	case TierLoopback:
		if !allowPrivate {
			return allowRule{}, errors.New("scrape policy: loopback IP allowlist entry requires -scrape-allow-private")
		}
	case TierAllowed:
	}
	return allowRule{
		kind:       ruleExactIP,
		addr:       unmapped,
		port:       port,
		isLoopback: tier == TierLoopback,
	}, nil
}

func parseCIDRRule(entry string, allowPrivate bool) (allowRule, error) {
	if strings.ContainsAny(entry, "[]") {
		return allowRule{}, errors.New("scrape policy: CIDR entry must not contain brackets or port")
	}
	prefix, err := netip.ParsePrefix(entry)
	if err != nil || !prefix.IsValid() || prefix.Addr().Zone() != "" {
		return allowRule{}, errors.New("scrape policy: invalid CIDR allowlist entry")
	}
	if prefix.Addr().Is4In6() {
		return allowRule{}, errors.New("scrape policy: IPv4-mapped IPv6 CIDR entries are not permitted; use IPv4 CIDR")
	}
	prefix = prefix.Masked()

	if prefix.Addr().Is4() {
		if prefix.Bits() < 8 {
			return allowRule{}, errors.New("scrape policy: IPv4 CIDR prefix length must be at least /8")
		}
		if prefix.Bits() == 32 && classifyIP(prefix.Addr()) == TierBlockedAlways {
			return allowRule{}, errors.New("scrape policy: unconditionally blocked IP CIDR cannot be allowlisted")
		}
		for _, blocked := range ipv4BroadTier1 {
			if prefix.Overlaps(blocked) {
				return allowRule{}, errors.New("scrape policy: CIDR overlaps an unconditionally blocked IPv4 range")
			}
		}
		isLoopback := prefix.Overlaps(ipv4Loopback)
		isPrivate := false
		for _, priv := range ipv4PrivateRanges {
			if prefix.Overlaps(priv) {
				isPrivate = true
				break
			}
		}
		if (isLoopback || isPrivate) && !allowPrivate {
			return allowRule{}, errors.New("scrape policy: private or loopback CIDR allowlist entry requires -scrape-allow-private")
		}
		return allowRule{
			kind:       ruleCIDR,
			prefix:     prefix,
			isLoopback: isLoopback,
		}, nil
	}

	// IPv6 CIDR.
	if prefix == ipv6Loopback {
		if !allowPrivate {
			return allowRule{}, errors.New("scrape policy: loopback IPv6 CIDR requires -scrape-allow-private")
		}
		return allowRule{
			kind:       ruleCIDR,
			prefix:     prefix,
			isLoopback: true,
		}, nil
	}
	if prefix == ipv6AWSIMDS {
		return allowRule{}, errors.New("scrape policy: unconditionally blocked IPv6 metadata address cannot be allowlisted")
	}
	if prefix != ipv6ULA && prefix.Bits() < 16 {
		return allowRule{}, errors.New("scrape policy: IPv6 CIDR prefix length must be at least /16")
	}
	for _, blocked := range ipv6BroadTier1 {
		if prefix.Overlaps(blocked) {
			return allowRule{}, errors.New("scrape policy: CIDR overlaps an unconditionally blocked IPv6 range")
		}
	}
	if prefixContainedIn(prefix, ipv6ULA) {
		if !allowPrivate {
			return allowRule{}, errors.New("scrape policy: IPv6 ULA CIDR requires -scrape-allow-private")
		}
		return allowRule{
			kind:   ruleCIDR,
			prefix: prefix,
		}, nil
	}
	if prefixContainedIn(prefix, ipv6Global) {
		if prefix.Overlaps(ipv6Bench) && !allowPrivate {
			return allowRule{}, errors.New("scrape policy: private IPv6 CIDR requires -scrape-allow-private")
		}
		return allowRule{
			kind:   ruleCIDR,
			prefix: prefix,
		}, nil
	}
	return allowRule{}, errors.New("scrape policy: IPv6 CIDR must lie within global unicast 2000::/3, ULA fc00::/7, or ::1/128")
}

func prefixContainedIn(child, parent netip.Prefix) bool {
	return parent.Contains(child.Addr()) && child.Bits() >= parent.Bits()
}

// ClassifyIP classifies addr into one of the four disjoint egress tiers after
// validating zone hygiene and unmapping IPv4-mapped IPv6 addresses.
func (p *Policy) ClassifyIP(addr netip.Addr) BlockTier {
	return classifyIP(addr)
}

func classifyIP(addr netip.Addr) BlockTier {
	if !addr.IsValid() || addr.Zone() != "" {
		return TierBlockedAlways
	}
	addr = addr.Unmap()

	if addr.Is4() {
		if ipv4Unspecified.Contains(addr) ||
			ipv4AlibabaIMDS.Contains(addr) ||
			ipv4LinkLocal.Contains(addr) ||
			ipv4IETFProtocol.Contains(addr) ||
			ipv4Relay6to4.Contains(addr) ||
			ipv4Multicast.Contains(addr) ||
			ipv4Reserved.Contains(addr) ||
			ipv4Broadcast.Contains(addr) {
			return TierBlockedAlways
		}
		if addr.IsLoopback() || ipv4Loopback.Contains(addr) {
			return TierLoopback
		}
		if addr.IsPrivate() ||
			ipv4RFC1918A.Contains(addr) ||
			ipv4RFC1918B.Contains(addr) ||
			ipv4RFC1918C.Contains(addr) ||
			ipv4CGNAT.Contains(addr) ||
			ipv4Bench.Contains(addr) {
			return TierPrivate
		}
		return TierAllowed
	}

	// IPv6 (after Unmap).
	if addr.IsLoopback() || ipv6Loopback.Contains(addr) {
		return TierLoopback
	}
	if ipv6AWSIMDS.Contains(addr) {
		return TierBlockedAlways
	}
	if ipv6ULA.Contains(addr) || addr.IsPrivate() {
		return TierPrivate
	}
	if !ipv6Global.Contains(addr) {
		return TierBlockedAlways
	}
	for _, blocked := range ipv6GlobalTier1 {
		if blocked.Contains(addr) {
			return TierBlockedAlways
		}
	}
	if ipv6Bench.Contains(addr) {
		return TierPrivate
	}
	return TierAllowed
}

// CheckIP enforces the compiled egress policy on addr. allowLoopback must only
// be true when the target URL was a literal loopback IP matching an explicit
// literal loopback IP or loopback CIDR allowlist rule.
func (p *Policy) CheckIP(addr netip.Addr, allowLoopback bool) error {
	if p == nil {
		return ErrTargetBlocked
	}
	switch classifyIP(addr) {
	case TierAllowed:
		return nil
	case TierPrivate:
		if p.allowPrivate {
			return nil
		}
		return ErrTargetBlocked
	case TierLoopback:
		if p.allowPrivate && allowLoopback {
			return nil
		}
		return ErrTargetBlocked
	default:
		return ErrTargetBlocked
	}
}

// HasLoopbackRule reports whether the policy includes at least one explicit
// literal loopback IP or loopback CIDR allowlist rule.
func (p *Policy) HasLoopbackRule() bool {
	return p != nil && p.hasLoopbackRule
}

// ValidateURL performs strict ASCII/punycode URL grammar validation,
// canonicalisation, pre-DNS allowlist matching, and literal-IP egress checks.
// Empty raw returns ErrInvalidURL; every other failure returns ErrTargetBlocked.
func (p *Policy) ValidateURL(raw string) (ValidatedURL, error) {
	if raw == "" {
		return ValidatedURL{}, ErrInvalidURL
	}
	if p == nil || len(raw) > config.ScrapeMaxURLBytes {
		return ValidatedURL{}, ErrTargetBlocked
	}
	for i := range len(raw) {
		b := raw[i]
		if b <= 0x20 || b >= 0x7f || b == '\\' {
			return ValidatedURL{}, ErrTargetBlocked
		}
	}

	u, err := url.Parse(raw)
	if err != nil {
		return ValidatedURL{}, ErrTargetBlocked
	}

	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return ValidatedURL{}, ErrTargetBlocked
	}
	if u.User != nil || u.Opaque != "" || u.Fragment != "" || strings.ContainsRune(raw, '#') {
		return ValidatedURL{}, ErrTargetBlocked
	}
	if u.Host == "" || strings.ContainsRune(u.Host, '%') {
		return ValidatedURL{}, ErrTargetBlocked
	}

	// Reject percent-encoded NUL/CR/LF in raw path/query and decoded path.
	if hasForbiddenPathOrQueryChars(raw, u) {
		return ValidatedURL{}, ErrTargetBlocked
	}

	host, port, isIP, addr, ok := parseURLAuthority(u.Host, scheme)
	if !ok {
		return ValidatedURL{}, ErrTargetBlocked
	}

	var allowLoopback bool
	if isIP {
		matched, matchedLoopback := p.matchIP(addr, port)
		if !matched {
			return ValidatedURL{}, ErrTargetBlocked
		}
		allowLoopback = matchedLoopback && addr.IsLoopback()
		if err := p.CheckIP(addr, allowLoopback); err != nil {
			return ValidatedURL{}, ErrTargetBlocked
		}
	} else {
		if !p.matchHostname(host, port) {
			return ValidatedURL{}, ErrTargetBlocked
		}
	}

	canonHost := host
	if isIP && addr.Is6() {
		canonHost = "[" + addr.String() + "]"
	}
	var portSuffix string
	isDefaultPort := (scheme == "http" && port == 80) || (scheme == "https" && port == 443)
	if !isDefaultPort {
		portSuffix = ":" + strconv.Itoa(int(port))
	}
	canonPath := u.EscapedPath()
	if canonPath == "" {
		canonPath = "/"
	}
	canonical := scheme + "://" + canonHost + portSuffix + canonPath
	if u.RawQuery != "" {
		canonical += "?" + u.RawQuery
	}

	return ValidatedURL{
		Raw:           raw,
		Canonical:     canonical,
		Scheme:        scheme,
		Host:          host,
		Port:          port,
		IsIP:          isIP,
		Addr:          addr,
		AllowLoopback: allowLoopback,
	}, nil
}

func hasForbiddenPathOrQueryChars(raw string, u *url.URL) bool {
	if strings.ContainsAny(u.Path, "\x00\r\n") {
		return true
	}
	if containsForbiddenPercent(u.RawPath) || containsForbiddenPercent(u.EscapedPath()) || containsForbiddenPercent(u.RawQuery) {
		return true
	}
	if idx := strings.Index(raw, "://"); idx >= 0 {
		rest := raw[idx+3:]
		if slashOrQuery := strings.IndexAny(rest, "/?"); slashOrQuery >= 0 {
			if containsForbiddenPercent(rest[slashOrQuery:]) {
				return true
			}
		}
	}
	return false
}

func containsForbiddenPercent(s string) bool {
	if !strings.ContainsRune(s, '%') {
		return false
	}
	lower := strings.ToLower(s)
	return strings.Contains(lower, "%00") || strings.Contains(lower, "%0d") || strings.Contains(lower, "%0a")
}

func parseURLAuthority(rawHost, scheme string) (host string, port uint16, isIP bool, addr netip.Addr, ok bool) {
	defaultPort := uint16(80)
	if scheme == "https" {
		defaultPort = 443
	}

	if strings.HasPrefix(rawHost, "[") {
		closeIdx := strings.IndexByte(rawHost, ']')
		if closeIdx <= 1 {
			return "", 0, false, netip.Addr{}, false
		}
		rawIP := rawHost[1:closeIdx]
		rest := rawHost[closeIdx+1:]
		port = defaultPort
		if rest != "" {
			if !strings.HasPrefix(rest, ":") {
				return "", 0, false, netip.Addr{}, false
			}
			var portOK bool
			port, portOK = parseStrictPort(rest[1:])
			if !portOK {
				return "", 0, false, netip.Addr{}, false
			}
		}
		parsed, err := netip.ParseAddr(rawIP)
		if err != nil || !parsed.Is6() || parsed.Zone() != "" {
			return "", 0, false, netip.Addr{}, false
		}
		unmapped := parsed.Unmap()
		return unmapped.String(), port, true, unmapped, true
	}

	if strings.ContainsAny(rawHost, "[]") {
		return "", 0, false, netip.Addr{}, false
	}

	hostPart := rawHost
	port = defaultPort
	if colonIdx := strings.IndexByte(rawHost, ':'); colonIdx >= 0 {
		if strings.IndexByte(rawHost[colonIdx+1:], ':') >= 0 {
			return "", 0, false, netip.Addr{}, false
		}
		hostPart = rawHost[:colonIdx]
		var portOK bool
		port, portOK = parseStrictPort(rawHost[colonIdx+1:])
		if !portOK {
			return "", 0, false, netip.Addr{}, false
		}
	}

	hostPart = strings.ToLower(hostPart)
	if hostPart == "" {
		return "", 0, false, netip.Addr{}, false
	}

	if parsed, err := netip.ParseAddr(hostPart); err == nil && parsed.Is4() && parsed.Zone() == "" {
		unmapped := parsed.Unmap()
		return unmapped.String(), port, true, unmapped, true
	}

	if !isValidDNSHostname(hostPart) {
		return "", 0, false, netip.Addr{}, false
	}
	return hostPart, port, false, netip.Addr{}, true
}

func (p *Policy) matchIP(addr netip.Addr, port uint16) (matched bool, matchedLoopback bool) {
	for _, r := range p.rules {
		switch r.kind {
		case ruleExactIP:
			if r.addr == addr && (r.port == 0 || r.port == port) {
				matched = true
				if r.isLoopback {
					matchedLoopback = true
				}
			}
		case ruleCIDR:
			if r.prefix.Contains(addr) {
				matched = true
				if r.isLoopback {
					matchedLoopback = true
				}
			}
		}
	}
	return matched, matchedLoopback
}

func (p *Policy) matchHostname(host string, port uint16) bool {
	for _, r := range p.rules {
		if r.port != 0 && r.port != port {
			continue
		}
		switch r.kind {
		case ruleExactHost:
			if host == r.host {
				return true
			}
		case ruleWildcardHost:
			if len(host) > len(r.host)+1 && strings.HasSuffix(host, "."+r.host) {
				return true
			}
		}
	}
	return false
}

func parseStrictPort(raw string) (uint16, bool) {
	if raw == "" || raw[0] == '0' || len(raw) > 5 {
		return 0, false
	}
	for i := range len(raw) {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 1 || v > 65535 {
		return 0, false
	}
	return uint16(v), true
}

func isValidDNSHostname(host string) bool {
	if host == "" || len(host) > 253 {
		return false
	}
	if host[0] == '.' || host[len(host)-1] == '.' {
		return false
	}
	labels := strings.Split(host, ".")
	for _, lbl := range labels {
		if !isValidDNSLabel(lbl) {
			return false
		}
	}
	last := labels[len(labels)-1]
	if isAllDigits(last) || strings.HasPrefix(last, "0x") {
		return false
	}
	return true
}

func isValidDNSLabel(lbl string) bool {
	if len(lbl) == 0 || len(lbl) > 63 {
		return false
	}
	if !isLowerAlnum(lbl[0]) || !isLowerAlnum(lbl[len(lbl)-1]) {
		return false
	}
	for i := 1; i < len(lbl)-1; i++ {
		c := lbl[i]
		if !isLowerAlnum(c) && c != '-' {
			return false
		}
	}
	return true
}

func isLowerAlnum(b byte) bool {
	return (b >= 'a' && b <= 'z') || (b >= '0' && b <= '9')
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}
