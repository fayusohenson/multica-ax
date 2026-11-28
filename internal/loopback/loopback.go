// Package loopback recognizes loopback hosts, the only hosts plain http is
// allowed to.
package loopback

import (
	"net"
	"net/url"
	"strings"
)

// Host reports whether host is localhost, a localhost subdomain (RFC 6761)
// or a loopback IP.
func Host(host string) bool {
	host = strings.ToLower(host)
	if host == "localhost" || strings.HasSuffix(host, ".localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// AllowedURL reports whether u is https, or plain http to a loopback host.
func AllowedURL(u *url.URL) bool {
	return u.Scheme == "https" || u.Scheme == "http" && Host(u.Hostname())
}
