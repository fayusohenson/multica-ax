package loopback

import (
	"net/url"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHost(t *testing.T) {
	for host, want := range map[string]bool{
		"localhost":         true,
		"LOCALHOST":         true,
		"foo.localhost":     true,
		"Foo.LocalHost":     true,
		"localhost.example": false,
		"notlocalhost":      false,
		"::1":               true,
		"127.0.0.1":         true,
		"127.0.0.2":         true,
		"10.0.0.1":          false,
		"m.example":         false,
	} {
		require.Equalf(t, want, Host(host), "%s", host)
	}
}

func TestAllowedURL(t *testing.T) {
	for raw, want := range map[string]bool{
		"https://m.example/x":   true,
		"http://localhost:8080": true,
		"http://127.0.0.1/x":    true,
		"http://m.example/x":    false,
		"ftp://localhost/x":     false,
		"m.example/x":           false,
	} {
		u, err := url.Parse(raw)
		require.NoError(t, err)
		require.Equalf(t, want, AllowedURL(u), "%s", raw)
	}
}
