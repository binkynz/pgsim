// Package pgsim provides a zero-dependency client SDK for pgsim's NDJSON Control RPC
// protocol and `pgsim proxy --json` / `pgsim replay --json` sidecar lifecycle management.
package pgsim

import (
	"net/url"
	"strings"
)

// DefaultPostgresPort is the default TCP port when a PostgreSQL URL omits an explicit port.
const DefaultPostgresPort = 5432

func encodeAppName(appName string) string {
	escaped := url.QueryEscape(appName)
	escaped = strings.ReplaceAll(escaped, "%3A", ":")
	escaped = strings.ReplaceAll(escaped, "%3a", ":")
	escaped = strings.ReplaceAll(escaped, "+", "%20")
	return escaped
}

// RewriteEndpointWithAppName parses rawURL and target host:port, then rewrites rawURL
// to route through the target while replacing any existing application_name query parameter.
func RewriteEndpointWithAppName(rawURL, host string, port int, appName string) (string, error) {
	ep, err := ParseEndpoint(rawURL)
	if err != nil {
		return "", err
	}
	target, err := NewHostPort(host, port)
	if err != nil {
		return "", err
	}
	return ep.Rewrite(target, appName).String(), nil
}
