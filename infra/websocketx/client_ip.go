package websocketx

import (
	"fmt"
	"net/http"
	"net/netip"
	"slices"
	"strings"
)

// TrustedProxies 是可并发复用的只读可信代理列表。零值不信任任何代理。
type TrustedProxies struct {
	prefixes []netip.Prefix
}

// ParseTrustedProxies 校验并解析代理 IP 和 CIDR，不保留传入的切片。
func ParseTrustedProxies(values []string) (TrustedProxies, error) {
	prefixes := make([]netip.Prefix, 0, len(values))
	for i, value := range values {
		prefix, prefixErr := netip.ParsePrefix(value)
		if prefixErr != nil {
			addr, err := netip.ParseAddr(value)
			if err != nil || addr.Zone() != "" {
				return TrustedProxies{}, fmt.Errorf("websocketx: invalid trusted proxy at index %d", i)
			}
			addr = addr.Unmap()
			prefix = netip.PrefixFrom(addr, addr.BitLen())
		} else if prefix.Addr().Is4In6() && prefix.Bits() >= 96 {
			// 对端和转发地址都按 IPv4 表示，映射网段也需使用相同的地址族。
			prefix = netip.PrefixFrom(prefix.Addr().Unmap(), prefix.Bits()-96)
		}
		prefixes = append(prefixes, prefix)
	}
	return TrustedProxies{prefixes: prefixes}, nil
}

func (p TrustedProxies) contains(addr netip.Addr) bool {
	for _, prefix := range p.prefixes {
		if prefix.Contains(addr) {
			return true
		}
	}
	return false
}

func (p TrustedProxies) clientIP(remote string, header http.Header) string {
	address, peerErr := netip.ParseAddrPort(remote)
	if peerErr != nil {
		return ""
	}
	peer := address.Addr().WithZone("").Unmap()
	if !p.contains(peer) {
		return peer.String()
	}
	lines := header.Values("X-Forwarded-For")
	if len(lines) == 0 {
		if realIPs := header.Values("X-Real-IP"); len(realIPs) == 1 {
			if ip, err := netip.ParseAddr(strings.TrimSpace(realIPs[0])); err == nil && ip.Zone() == "" {
				return ip.Unmap().String()
			}
		}
		return peer.String()
	}

	// 多行视为同一条链。遇到不可信节点就停止，不能再采信其左侧的地址。
	// 解析失败时也不改用另一个可能由客户端提供的头。
	for i, line := range slices.Backward(lines) {
		for {
			comma := strings.LastIndexByte(line, ',')
			ip, err := netip.ParseAddr(strings.TrimSpace(line[comma+1:]))
			if err != nil || ip.Zone() != "" {
				return peer.String()
			}
			ip = ip.Unmap()
			if !p.contains(ip) || (i == 0 && comma < 0) {
				return ip.String()
			}
			if comma < 0 {
				break
			}
			line = line[:comma]
		}
	}
	return peer.String()
}
