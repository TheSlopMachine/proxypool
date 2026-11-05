package proxypool

import (
	"net/netip"
	"strings"
)

// sharedAddressSpace is the carrier-grade NAT range (RFC 6598). netip has no
// predicate for it, so it is checked explicitly.
var sharedAddressSpace = netip.MustParsePrefix("100.64.0.0/10")

// reservedPrefixes are ranges that never host a public proxy: benchmarking,
// IPv4 reserved, NAT64 and 6to4 (both embed arbitrary IPv4 targets).
var reservedPrefixes = []netip.Prefix{
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("2002::/16"),
}

// IsPublicAddress reports whether address is a globally routable unicast
// address. Loopback, private, link-local, multicast, unspecified, CGNAT and
// reserved ranges report false. IPv4-mapped IPv6 addresses are unmapped first.
func IsPublicAddress(address netip.Addr) bool {
	address = address.Unmap()
	if !address.IsValid() || !address.IsGlobalUnicast() {
		return false
	}
	if address.IsPrivate() || address.IsLoopback() || address.IsLinkLocalUnicast() ||
		address.IsLinkLocalMulticast() || address.IsInterfaceLocalMulticast() ||
		address.IsMulticast() || address.IsUnspecified() {
		return false
	}
	if sharedAddressSpace.Contains(address) {
		return false
	}
	for _, prefix := range reservedPrefixes {
		if prefix.Contains(address) {
			return false
		}
	}
	return true
}

// isPublicCandidateHost reports whether a feed candidate may enter the pool.
// IP literals must be public; hostnames must not name local zones. Feeds are
// third-party data, so a candidate pointing inside the host network would
// turn health checks into an internal port scan.
func isPublicCandidateHost(host string) bool {
	host = strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if host == "" {
		return false
	}
	if address, err := netip.ParseAddr(host); err == nil {
		return IsPublicAddress(address)
	}
	if host == "localhost" {
		return false
	}
	for _, suffix := range []string{".localhost", ".local", ".internal", ".lan", ".home.arpa"} {
		if strings.HasSuffix(host, suffix) {
			return false
		}
	}
	return true
}
