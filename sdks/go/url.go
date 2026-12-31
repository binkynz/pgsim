// Package pgsim provides a zero-dependency client SDK for pgsim's NDJSON Control RPC
// protocol and `pgsim proxy` / `pgsim replay` sidecar lifecycle management.
package pgsim

import (
	"net/url"
	"strings"
)

func isSecretKVKey(key string) bool {
	lower := strings.ToLower(strings.TrimSpace(key))
	return lower == "password" || lower == "sslpassword"
}

func redactQueryCredentials(query string) string {
	pairs := strings.Split(query, "&")
	for i, pair := range pairs {
		if eqIdx := strings.IndexByte(pair, '='); eqIdx != -1 {
			key := pair[:eqIdx]
			if isSecretKVKey(key) {
				pairs[i] = key + "=***"
			}
		}
	}
	return strings.Join(pairs, "&")
}

func isKVBoundaryByte(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', '?', '&', ';', ',':
		return true
	default:
		return false
	}
}

func isUnquotedStopByte(b byte) bool {
	switch b {
	case ' ', '\t', '\r', '\n', '&', ';':
		return true
	default:
		return false
	}
}

func redactKVCredentials(text string) string {
	var b strings.Builder
	b.Grow(len(text))
	i := 0
	n := len(text)

	for i < n {
		atBoundary := i == 0 || isKVBoundaryByte(text[i-1])
		if atBoundary {
			matched := false
			end := i + 12
			if end > n {
				end = n
			}
			lowerSlice := strings.ToLower(text[i:end])
			for _, candidate := range [2]string{"sslpassword", "password"} {
				if strings.HasPrefix(lowerSlice, candidate) {
					j := i + len(candidate)
					for j < n && (text[j] == ' ' || text[j] == '\t') {
						j++
					}
					if j < n && text[j] == '=' {
						j++
						for j < n && (text[j] == ' ' || text[j] == '\t') {
							j++
						}
						b.WriteString(text[i:j])
						i = j
						if i < n && (text[i] == '\'' || text[i] == '"') {
							quote := text[i]
							i++
							for i < n {
								ch := text[i]
								if ch == '\\' && i+1 < n {
									i += 2
									continue
								}
								if ch == quote {
									i++
									break
								}
								i++
							}
							b.WriteByte(quote)
							b.WriteString("***")
							b.WriteByte(quote)
						} else {
							for i < n && !isUnquotedStopByte(text[i]) {
								i++
							}
							b.WriteString("***")
						}
						matched = true
						break
					}
				}
			}
			if matched {
				continue
			}
		}
		b.WriteByte(text[i])
		i++
	}

	return b.String()
}

func redactUserinfoSegment(segment string) string {
	colonIdx := strings.IndexByte(segment, ':')
	if colonIdx == -1 {
		return segment
	}
	return segment[:colonIdx] + ":***"
}

func redactSuffixQuery(suffix string) string {
	qIdx := strings.IndexByte(suffix, '?')
	if qIdx == -1 {
		return suffix
	}
	return suffix[:qIdx+1] + redactQueryCredentials(suffix[qIdx+1:])
}

func isASCIIWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\r' || b == '\n' || b == '\v' || b == '\f'
}

// redactURLCredentials redacts passwords from PostgreSQL URLs, malformed URLs
// (including unencoded '/' or '?' before the last '@'), query parameters
// (password/sslpassword), and missing-scheme libpq key-value or user:pass@host strings.
func redactURLCredentials(raw string) string {
	if schemeSep := strings.Index(raw, "://"); schemeSep != -1 {
		scheme := raw[:schemeSep]
		rest := raw[schemeSep+3:]
		beforeFrag := rest
		fragSuffix := ""
		if hashIdx := strings.IndexByte(rest, '#'); hashIdx != -1 {
			beforeFrag = rest[:hashIdx]
			fragSuffix = rest[hashIdx:]
		}

		authEnd := len(beforeFrag)
		if slashIdx := strings.IndexByte(beforeFrag, '/'); slashIdx != -1 && slashIdx < authEnd {
			authEnd = slashIdx
		}
		if queryIdx := strings.IndexByte(beforeFrag, '?'); queryIdx != -1 && queryIdx < authEnd {
			authEnd = queryIdx
		}

		normalAuth := beforeFrag[:authEnd]
		if atIdx := strings.LastIndexByte(normalAuth, '@'); atIdx != -1 {
			userinfo := normalAuth[:atIdx]
			hostPort := normalAuth[atIdx+1:]
			suffix := redactSuffixQuery(beforeFrag[authEnd:])
			return scheme + "://" + redactUserinfoSegment(userinfo) + "@" + hostPort + suffix + fragSuffix
		}

		// Malformed URL with unencoded '/' or '?' inside userinfo before the last '@'.
		if atIdx := strings.LastIndexByte(beforeFrag, '@'); atIdx != -1 {
			userinfo := beforeFrag[:atIdx]
			afterAt := redactSuffixQuery(beforeFrag[atIdx+1:])
			return scheme + "://" + redactUserinfoSegment(userinfo) + "@" + afterAt + fragSuffix
		}

		return scheme + "://" + redactSuffixQuery(beforeFrag) + fragSuffix
	}

	// Missing "://": redact libpq key=value passwords first, then any user:pass@host token.
	redacted := redactKVCredentials(raw)
	if !strings.ContainsRune(redacted, '@') || !strings.ContainsRune(redacted, ':') {
		return redacted
	}

	if !strings.ContainsRune(redacted, '=') {
		atIdx := strings.LastIndexByte(redacted, '@')
		beforeAt := redacted[:atIdx]
		if strings.ContainsRune(beforeAt, ':') {
			return redactUserinfoSegment(beforeAt) + "@" + redacted[atIdx+1:]
		}
		return redacted
	}

	var out strings.Builder
	out.Grow(len(redacted))
	i := 0
	for i < len(redacted) {
		if isASCIIWhitespace(redacted[i]) {
			out.WriteByte(redacted[i])
			i++
			continue
		}
		start := i
		for i < len(redacted) && !isASCIIWhitespace(redacted[i]) {
			i++
		}
		token := redacted[start:i]
		if atIdx := strings.LastIndexByte(token, '@'); atIdx != -1 {
			beforeAt := token[:atIdx]
			if strings.ContainsRune(beforeAt, ':') {
				out.WriteString(redactUserinfoSegment(beforeAt))
				out.WriteByte('@')
				out.WriteString(token[atIdx+1:])
				continue
			}
		}
		out.WriteString(token)
	}
	return out.String()
}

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
