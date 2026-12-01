/*
File:    config_parse.go
Version: 1.1.0 (Split)
Last Updated: 30-Nov-2026 11:32 CET

Description:
  YAML regex-escape pre-sanitization and comma-aware domain/regex key
  tokenizers for `domain_policy` and `rrs`.

Changes:
  1.1.0 - [OPTIMIZE/DEDUP] Extracted shared character-class-aware `/.../`
          delimiter scanner (`scanRegexTokenEnd`) used by both
          `rewriteQuotedRegexTokens` and `splitDomainPolicyKeys`.
  1.0.0 - [REFACTOR] Extracted `isRegexKey`, `compileDomainRegex`,
          `rewriteQuotedRegexTokens`, `sanitizeYAMLRegexEscapes`, and
          `splitDomainPolicyKeys` from `config.go`.
*/

package main

import (
	"bytes"
	"fmt"
	"regexp"
	"strings"
)

func isRegexKey(s string) bool {
	return len(s) >= 2 && s[0] == '/' && s[len(s)-1] == '/'
}

func compileDomainRegex(s string) (*regexp.Regexp, error) {
	if !isRegexKey(s) {
		return nil, fmt.Errorf("regex key %q must start and end with '/'", s)
	}
	pattern := s[1 : len(s)-1]
	if pattern == "" {
		return nil, fmt.Errorf("empty regex pattern in %q", s)
	}
	re, err := regexp.Compile("(?i)" + strings.ReplaceAll(pattern, `\/`, `/`))
	if err != nil {
		return nil, fmt.Errorf("invalid regex %q: %w", s, err)
	}
	return re, nil
}

// scanRegexTokenEnd scans a `/.../` regex literal starting at `start` (where s[start] == '/'),
// honoring `\` escapes and `[...]` character classes. Returns the index past the closing '/'.
func scanRegexTokenEnd(s string, start int) (int, bool) {
	n := len(s)
	j := start + 1
	inCharClass := false
	classStart := 0
	for j < n {
		if s[j] == '\\' && j+1 < n {
			j += 2
			continue
		}
		if s[j] == '[' && !inCharClass {
			inCharClass = true
			classStart = j + 1
			j++
			continue
		}
		if s[j] == ']' && inCharClass {
			if j == classStart || (j == classStart+1 && s[classStart] == '^') {
				j++
				continue
			}
			inCharClass = false
			j++
			continue
		}
		if s[j] == '/' && !inCharClass {
			return j + 1, true
		}
		j++
	}
	return j, false
}

// rewriteQuotedRegexTokens escapes bare regex backslashes inside `/.../` tokens
// within a single-line YAML double-quoted scalar while leaving non-regex tokens intact.
func rewriteQuotedRegexTokens(content []byte) ([]byte, bool) {
	if bytes.IndexByte(content, '\\') < 0 || bytes.IndexByte(content, '/') < 0 {
		return nil, false
	}

	s := string(content)
	type span struct{ start, end int }
	var spans []span
	n := len(s)

	for k := 0; k < n; {
		for k < n && (s[k] == ' ' || s[k] == '\t' || s[k] == ',') {
			k++
		}
		if k >= n {
			break
		}
		if s[k] == '/' {
			if endSpan, closed := scanRegexTokenEnd(s, k); closed && endSpan > k+2 {
				j := endSpan
				onlyWS := true
				for j < n && s[j] != ',' {
					if s[j] != ' ' && s[j] != '\t' {
						onlyWS = false
					}
					j++
				}
				if onlyWS && strings.IndexByte(s[k:endSpan], '\\') >= 0 {
					spans = append(spans, span{start: k, end: endSpan})
				}
				k = j
				continue
			}
		}
		for k < n && s[k] != ',' {
			k++
		}
	}

	if len(spans) == 0 {
		return nil, false
	}

	var buf bytes.Buffer
	buf.Grow(n + 16)
	pos := 0
	for _, sp := range spans {
		buf.Write(content[pos:sp.start])
		for j := sp.start; j < sp.end; j++ {
			if content[j] == '\\' {
				if j+1 < sp.end {
					next := content[j+1]
					if next == '\\' || next == '"' {
						buf.WriteByte('\\')
						buf.WriteByte(next)
					} else {
						buf.WriteByte('\\')
						buf.WriteByte('\\')
						buf.WriteByte(next)
					}
					j++
				} else {
					buf.WriteByte('\\')
					buf.WriteByte('\\')
				}
			} else {
				buf.WriteByte(content[j])
			}
		}
		pos = sp.end
	}
	buf.Write(content[pos:])
	return buf.Bytes(), true
}

func sanitizeYAMLRegexEscapes(data []byte) []byte {
	if bytes.IndexByte(data, '\\') < 0 {
		return data
	}

	var out bytes.Buffer
	out.Grow(len(data) + 64)

	for i, n := 0, len(data); i < n; {
		c := data[i]

		if c == '#' && (i == 0 || data[i-1] == ' ' || data[i-1] == '\t' || data[i-1] == '\n' || data[i-1] == '\r') {
			for i < n && data[i] != '\n' {
				out.WriteByte(data[i])
				i++
			}
			continue
		}

		if c == '\'' {
			out.WriteByte(c)
			i++
			for i < n {
				out.WriteByte(data[i])
				if data[i] == '\'' {
					if i+1 < n && data[i+1] == '\'' {
						i++
						out.WriteByte(data[i])
						i++
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}

		if c == '"' {
			start := i
			i++
			for i < n {
				if data[i] == '\\' {
					if i+1 < n && data[i+1] != '\n' && data[i+1] != '\r' {
						i += 2
						continue
					}
					i++
					continue
				}
				if data[i] == '"' || data[i] == '\n' {
					break
				}
				i++
			}
			if i < n && data[i] == '"' {
				if rewritten, changed := rewriteQuotedRegexTokens(data[start+1 : i]); changed {
					out.WriteByte('"')
					out.Write(rewritten)
					out.WriteByte('"')
				} else {
					out.Write(data[start : i+1])
				}
				i++
				continue
			}
			out.Write(data[start:i])
			continue
		}

		out.WriteByte(c)
		i++
	}

	return out.Bytes()
}

func splitDomainPolicyKeys(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	var out []string
	for i, n := 0, len(trimmed); i < n; {
		for i < n && (trimmed[i] == ' ' || trimmed[i] == '\t' || trimmed[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		if trimmed[i] == '/' {
			if j, closed := scanRegexTokenEnd(trimmed, i); closed {
				for j < n && trimmed[j] != ',' {
					j++
				}
				if tok := strings.TrimSpace(trimmed[i:j]); tok != "" {
					out = append(out, tok)
				}
				i = j
				continue
			}
		}

		start := i
		for i < n && trimmed[i] != ',' {
			i++
		}
		if tok := strings.TrimSpace(trimmed[start:i]); tok != "" {
			out = append(out, tok)
		}
	}
	return out
}
