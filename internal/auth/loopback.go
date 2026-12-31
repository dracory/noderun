package auth

import "net"

// IsLoopbackHost reports whether host names only loopback addresses. Empty
// and wildcard hosts are not loopback because they expose every interface.
func IsLoopbackHost(host string) bool {
	if host == "" || host == "0.0.0.0" || host == "::" || host == "[::]" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	ips, err := net.LookupIP(host)
	if err != nil || len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		if !ip.IsLoopback() {
			return false
		}
	}
	return true
}
