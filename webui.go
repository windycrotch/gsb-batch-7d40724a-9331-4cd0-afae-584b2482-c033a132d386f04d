/*
File:    webui.go
Version: 1.70.0 (Split)
Last Updated: 30-Nov-2026 12:58 CET

Description:
  Password-protected single-page web admin interface for sdproxy.
  Handles HTTP/HTTPS server initialization, session authentication, security
  middleware, and embedded static assets.

Changes:
  1.70.0 - [OPTIMIZE/DEDUP] Unified dedicated HTTP and HTTPS server startup
           into `startWebUIServer` (reusing `listenLimitedTCP` and
           `closeOnShutdown`), extracted `parseWebUIPeer` and
           `isValidOverrideMode`, and wired `checkACL` into `webUIMiddleware`.
  1.69.0 - [SECURITY/FIX] Matched `webui.listen_https` against `server.listen_doh`
           via `sameListenAddr` and guarded `ForceHTTPS` against empty `r.Host`.
  1.68.0 - [FIX] Explicit `idleTimeout: 30 * time.Second` on `tlsHandshakeListener`.
  1.67.0 - [SECURITY/FIX] Wrapped dedicated listeners in `keepAliveListener`
           and `netutil.LimitListener`.
  1.66.0 - [FIX] Enabled `[WEBUI]` startup status messages when `logSystem` or
           `logWebUI` is active.
  1.65.0 - [SECURITY/FIX] Hardened `isSameOriginPost` to fail closed.
  1.64.0 - [SECURITY/FIX] Enforced CSRF origin validation on `POST` requests.
  1.63.0 - [SECURITY/FIX] Wrapped Web UI listeners in `superviseListener`.
  1.62.0 - [SECURITY/FIX] Hardened source IP normalization and ACL enforcement.
  1.61.0 - [SECURITY/FIX] Constant-time credential checks and read-only API tokens.
*/

package main

import (
	"crypto/rand"
	"crypto/subtle"
	"crypto/tls"
	"encoding/hex"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	_ "embed"
)

//go:embed web/static/script.js
var uiScript string

//go:embed web/static/style.css
var css string

const cookieName = "sdp_sess"

var (
	sessToken string
	sessExp   time.Time
	sessMu    sync.Mutex
)

func newSession() string {
	var b [32]byte
	_, _ = rand.Read(b[:])
	tok := hex.EncodeToString(b[:])
	sessMu.Lock()
	sessToken = tok
	sessExp = time.Now().Add(8 * time.Hour)
	sessMu.Unlock()
	return tok
}

func secretsEqual(given, want string) bool {
	return want != "" && given != "" && subtle.ConstantTimeCompare([]byte(given), []byte(want)) == 1
}

func isSafeMethod(m string) bool {
	return m == http.MethodGet || m == http.MethodHead || m == http.MethodOptions
}

func isValidOverrideMode(m string) bool {
	switch m {
	case "DEFAULT", "LOG", "ALLOW", "FREE", "BLOCK", "CANCEL_TIMER":
		return true
	}
	return false
}

func parseWebUIPeer(remoteAddr string) (string, netip.Addr) {
	ipStr, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		ipStr = remoteAddr
	}
	if a, parseErr := netip.ParseAddr(ipStr); parseErr == nil {
		parsed := a.Unmap().WithZone("")
		return parsed.String(), parsed
	}
	return ipStr, netip.Addr{}
}

func isSameOriginPost(r *http.Request) bool {
	if isSafeMethod(r.Method) {
		return true
	}

	sfs := strings.ToLower(r.Header.Get("Sec-Fetch-Site"))
	if sfs == "cross-site" || sfs == "same-site" {
		return false
	}

	if origin := r.Header.Get("Origin"); origin != "" {
		if origin == "null" {
			return false
		}
		u, err := url.Parse(origin)
		return err == nil && strings.EqualFold(u.Host, r.Host)
	}

	if ref := r.Header.Get("Referer"); ref != "" {
		u, err := url.Parse(ref)
		return err == nil && strings.EqualFold(u.Host, r.Host)
	}

	return sfs == "same-origin" || sfs == "none"
}

func isAuthed(r *http.Request) bool {
	if cfg.WebUI.APIToken != "" && isSafeMethod(r.Method) {
		if authHdr := r.Header.Get("Authorization"); strings.HasPrefix(authHdr, "Bearer ") && secretsEqual(authHdr[7:], cfg.WebUI.APIToken) {
			return true
		}
		if secretsEqual(r.URL.Query().Get("token"), cfg.WebUI.APIToken) {
			return true
		}
	}

	c, err := r.Cookie(cookieName)
	if err != nil {
		return false
	}
	sessMu.Lock()
	tok, exp := sessToken, sessExp
	sessMu.Unlock()

	return time.Now().Before(exp) && secretsEqual(c.Value, tok)
}

func webUIMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("X-XSS-Protection", "1; mode=block")
		h.Set("Referrer-Policy", "strict-origin-when-cross-origin")
		h.Set("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; script-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self';")
		h.Set("Permissions-Policy", "geolocation=(), microphone=(), camera=(), payment=()")
		if r.TLS != nil {
			h.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		}

		ipStr, parsedAddr := parseWebUIPeer(r.RemoteAddr)

		// Brute-Force Lockout Check
		loginStatesMu.Lock()
		if state, exists := loginStates[ipStr]; exists && cfg.WebUI.LoginRatelimit.Enabled && state.attempts >= cfg.WebUI.LoginRatelimit.MaxAttempts {
			if time.Now().After(state.lockoutExpires) {
				delete(loginStates, ipStr)
				if logWebUI || logSystem {
					log.Printf("[WEBUI] SECURITY: IP %s lockout expired. Access restored.", ipStr)
				}
			} else {
				if time.Since(state.lastDropLog) > 10*time.Second {
					state.lastDropLog = time.Now()
					if logWebUI || logSystem {
						log.Printf("[WEBUI] SECURITY: Silently dropping connection from %s (IP is locked out until %s)",
							ipStr, state.lockoutExpires.Format("15:04:05"))
					}
				}
				loginStatesMu.Unlock()
				panic(http.ErrAbortHandler)
			}
		}
		loginStatesMu.Unlock()

		// HTTPS Redirection
		if cfg.WebUI.ForceHTTPS && r.TLS == nil {
			host, _, err := net.SplitHostPort(r.Host)
			if err != nil {
				host = r.Host
			}
			host = strings.TrimSpace(host)
			if host == "" {
				http.Error(w, "Bad Request - Missing Host", http.StatusBadRequest)
				return
			}

			httpsPort := "443"
			for _, list := range [2][]string{filterListeners(cfg.WebUI.ListenHTTPS), filterListeners(cfg.Server.ListenDoH)} {
				if len(list) > 0 {
					if _, p, _ := net.SplitHostPort(list[0]); p != "" {
						httpsPort = p
						break
					}
				}
			}

			targetHost := host
			if httpsPort != "443" {
				targetHost = net.JoinHostPort(host, httpsPort)
			}

			reqURI := r.URL.RequestURI()
			if !strings.HasPrefix(reqURI, "/") || strings.HasPrefix(reqURI, "//") {
				reqURI = "/"
			}
			http.Redirect(w, r, "https://"+targetHost+reqURI, http.StatusMovedPermanently)
			return
		}

		// Access Control List (ACL) Check
		if hasWebUIACL {
			if !parsedAddr.IsValid() {
				http.Error(w, "Forbidden - Invalid Source IP", http.StatusForbidden)
				return
			}
			if !checkACL(parsedAddr, webUIACLAllow, webUIACLDeny) {
				http.Error(w, "Forbidden - ACL Block", http.StatusForbidden)
				return
			}
		}

		if !isSameOriginPost(r) {
			http.Error(w, "Forbidden - Cross-Origin Request Blocked", http.StatusForbidden)
			return
		}

		next(w, r)
	}
}

var WebUIMux *http.ServeMux

const webUIWriteTimeout = 30 * time.Second

func startWebUIServer(protoLabel, scheme, addr string, maxConns int, tlsConf *tls.Config) {
	go superviseListener(protoLabel, addr, func(attempt int) error {
		l, err := listenLimitedTCP(protoLabel, addr, attempt, maxConns)
		if err != nil {
			return err
		}
		if tlsConf != nil {
			uiTLS := tlsConf.Clone()
			uiTLS.NextProtos = []string{"h2", "http/1.1"}
			l = &tlsHandshakeListener{
				Listener:    l,
				tlsConfig:   uiTLS,
				timeout:     5 * time.Second,
				idleTimeout: 30 * time.Second,
			}
		}

		srv := &http.Server{
			Addr:              addr,
			Handler:           WebUIMux,
			ReadTimeout:       10 * time.Second,
			ReadHeaderTimeout: 5 * time.Second,
			WriteTimeout:      webUIWriteTimeout,
			IdleTimeout:       30 * time.Second,
			MaxHeaderBytes:    4096,
			ErrorLog:          log.New(io.Discard, "", 0),
		}
		if logWebUI || logSystem {
			log.Printf("[WEBUI] Admin UI (%s) at %s://%s", strings.ToUpper(scheme), scheme, addr)
		}

		defer closeOnShutdown(func() { _ = srv.Close() })()
		return srv.Serve(l)
	})
}

func StartWebUI(tlsConf *tls.Config) {
	if !cfg.WebUI.Enabled {
		if logWebUI || logSystem {
			log.Println("[WEBUI] Disabled via config (webui.enabled: false).")
		}
		return
	}
	if cfg.WebUI.Password == "" {
		if logWebUI || logSystem {
			log.Println("[WEBUI] WARNING: No password configured — web UI disabled.")
		}
		return
	}

	if cfg.WebUI.APIToken != "" && (logWebUI || logSystem) {
		log.Println("[WEBUI] API token configured: grants READ-ONLY access (GET/HEAD/OPTIONS). " +
			"State-changing requests require an interactive session. " +
			"Prefer the 'Authorization: Bearer <token>' header over the ?token= query parameter — " +
			"a secret in a URL is recorded in proxy logs, browser history and Referer headers.")
	}

	WebUIMux = http.NewServeMux()
	for _, rt := range []struct {
		pattern string
		handler http.HandlerFunc
	}{
		{"/", handleRoot},
		{"/login", handleLogin},
		{"/logout", handleLogout},
		{"/set", handleSet},
		{"/api/set", handleApiSet},
		{"/api/stats", handleApiStats},
		{"/api/reset", handleApiReset},
		{"/api/logs", handleApiLogs},
		{"/api/rules/get", handleApiRulesGet},
		{"/api/rules/set", handleApiRulesSet},
		{"/api/cache/get", handleApiCacheGet},
		{"/api/groups", handleApiGroups},
		{"/api/clients", handleApiClients},
		{"/api/clients/block", handleApiClientBlock},
		{"/api/clients/bulk_block", handleApiClientsBulkBlock},
	} {
		WebUIMux.HandleFunc(rt.pattern, webUIMiddleware(rt.handler))
	}

	maxConns := cfg.Server.MaxTCPConnections
	if maxConns <= 0 {
		maxConns = 250
	}

	httpAddrs := cfg.WebUI.ListenHTTP
	if len(httpAddrs) == 0 && cfg.WebUI.Listen != "" {
		httpAddrs = []string{cfg.WebUI.Listen}
	}
	if len(httpAddrs) == 0 && len(cfg.WebUI.ListenHTTPS) == 0 {
		httpAddrs = []string{"127.0.0.1:8080"}
	}

	for _, addr := range filterListeners(httpAddrs) {
		startWebUIServer("WebUI-HTTP", "http", addr, maxConns, nil)
	}

	filteredDoH := filterListeners(cfg.Server.ListenDoH)
	for _, addr := range filterListeners(cfg.WebUI.ListenHTTPS) {
		if slices.ContainsFunc(filteredDoH, func(dAddr string) bool { return sameListenAddr(dAddr, addr) }) {
			if logWebUI || logSystem {
				log.Printf("[WEBUI] Admin UI (HTTPS) multiplexed natively on DoH listener at https://%s", addr)
			}
			continue
		}
		startWebUIServer("WebUI-HTTPS", "https", addr, maxConns, tlsConf)
	}
}
