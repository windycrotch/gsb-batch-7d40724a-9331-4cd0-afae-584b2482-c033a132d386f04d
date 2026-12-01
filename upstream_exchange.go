/*
File:    upstream_exchange.go
Version: 3.9.0
Last Updated: 01-Dec-2026 13:35 CET
Description:
  Protocol multiplexer and connection fallback orchestrator for sdproxy.
  Evaluates upstream bindings and switches between UDP, TCP, DoT, DoH, DoH3,
  and DoQ transports.

Changes:
  3.9.0 - [OPTIMIZE/DEDUP] Extracted `(u *Upstream) runHTTP` and
          `(u *Upstream) effectiveDialHost` to remove repeated ECH/HTTP closures
          and `{client-name}` host substitutions, and unified `protoLabel` onto
          `u.isECHActive()`.
  3.8.0 - [OPTIMIZE/DEDUP] Consolidated DoH3 consecutive-strike, sticky-DoH
          latch, and exponential cooldown logic into `recordDoH3Failure`.
  3.7.0 - [SECURITY/FIX] Counted `u.h3Fails` on explicit `doh3://` upstreams
          when `u.dohAvailable.Load()` was verified via SVCB/HTTPS ALPN.
  3.6.1 - [FIX] Scoped DoH downgrade on explicit `doh3://` to `DoH3FallbackThreshold > 0`.
  3.6.0 - [FEAT] Configurable sticky DoH fallback (`DoH3FallbackThreshold`).
  3.5.0 - [CRITICAL/FIX] Honored `IsBypassUpstreamThrottle(ctx)` in `Exchange`.
  3.4.0 - [SECURITY/FIX] Cleared stale `serverCookieHex` on `BADCOOKIE` retry.
  3.3.0 - [SECURITY/FIX] Stripped `EDNS0_COOKIE` before UDP->TCP fallback.
  3.2.0 - [SECURITY/FEAT] UDP cache-poisoning and `BADCOOKIE` / `TC=1` defenses.
  3.1.0 - [FIX] Enabled ECH and DoH3 fallback warning logs when `logSystem` or `logTLS`.
*/

package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/miekg/dns"
)

type echAttempt func(fallbackNoECH bool) (msg *dns.Msg, addr string, echAccepted bool, err error)

func echBackoff(fails int32) time.Duration {
	switch fails {
	case 1:
		return 15 * time.Second
	case 2:
		return 60 * time.Second
	default:
		return 5 * time.Minute
	}
}

func (u *Upstream) runWithECHFallback(ctx context.Context, label string, fn echAttempt) (*dns.Msg, string, bool, error) {
	tryMode := cfg.Server.UseUpstreamECH == "try" && len(u.ECHConfigList) > 0
	noECH := tryMode && time.Now().UnixNano() < u.echCooldown.Load()

	msg, addr, ech, err := fn(noECH)
	if err == nil {
		if tryMode && !noECH {
			u.echFails.Store(0)
		}
		return msg, addr, ech, nil
	}
	if !tryMode || noECH || errors.Is(err, context.Canceled) || ctx.Err() != nil {
		return msg, addr, ech, err
	}

	cd := echBackoff(u.echFails.Add(1))
	u.echCooldown.Store(time.Now().Add(cd).UnixNano())
	if logTLS || logSystem {
		log.Printf("[TLS] [ECH] WARNING: Upstream %s: %s connection failed (%v). Falling back to plaintext SNI (%s cooldown).",
			u.RawURL, label, err, cd)
	}
	return fn(true)
}

func (u *Upstream) pickHTTPClient(h3, noECH bool) *http.Client {
	if h3 {
		if noECH && u.h3ClientNoECH != nil {
			return u.h3ClientNoECH
		}
		return u.h3Client
	}
	if noECH && u.h2ClientNoECH != nil {
		return u.h2ClientNoECH
	}
	return u.h2Client
}

func (u *Upstream) runHTTP(ctx context.Context, fwd *dns.Msg, targetURL, label string, h3 bool) (*dns.Msg, string, bool, error) {
	return u.runWithECHFallback(ctx, label, func(noECH bool) (*dns.Msg, string, bool, error) {
		return u.exchangeHTTP(ctx, fwd, targetURL, u.pickHTTPClient(h3, noECH))
	})
}

func (u *Upstream) effectiveDialHost(clientName string) string {
	if u.hasClientNameTemplate {
		return strings.ReplaceAll(u.dialHost, "{client-name}", clientName)
	}
	return u.dialHost
}

func (u *Upstream) protoLabel(base string, echAccepted bool) string {
	if echAccepted || u.isECHActive() {
		return base + "+ECH"
	}
	return base
}

func (u *Upstream) recordDoH3Failure(targetURL string, h3Err error, explicitDoH3, logCooldown bool) {
	fails := u.h3Fails.Add(1)
	if u.DoH3FallbackThreshold > 0 && fails >= u.DoH3FallbackThreshold && u.dohAvailable.Load() {
		if u.dohSticky.CompareAndSwap(false, true) {
			if !explicitDoH3 {
				u.h3Upgraded.Store(false)
			}
			if logTLS || logSystem {
				if explicitDoH3 {
					log.Printf("[TLS] [DOWNGRADE] WARNING: Upstream %s: DoH3 failed %d consecutive times (%v). Verified DoH available; permanently sticking to standard DoH.",
						targetURL, fails, h3Err)
				} else {
					log.Printf("[TLS] [UPGRADE] WARNING: Upstream %s: DoH3 failed %d consecutive times (%v). Permanently sticking to standard DoH.",
						targetURL, fails, h3Err)
				}
			}
		}
		return
	}

	cd := echBackoff(fails)
	u.h3Cooldown.Store(time.Now().Add(cd).UnixNano())
	if logCooldown && (logTLS || logSystem) {
		if explicitDoH3 {
			log.Printf("[TLS] [DOWNGRADE] WARNING: Upstream %s: DoH3 connection failed (%v). Falling back to verified DoH (%s cooldown, strike %d/%d).",
				targetURL, h3Err, cd, fails, u.DoH3FallbackThreshold)
		} else {
			log.Printf("[TLS] [UPGRADE] WARNING: Upstream %s: DoH3 connection failed (%v). Falling back to standard DoH (%s cooldown, strike %d).",
				targetURL, h3Err, cd, fails)
		}
	}
}

func (u *Upstream) Exchange(ctx context.Context, req *dns.Msg, _ string, clientName string, clientAddr netip.Addr) (*dns.Msg, string, error) {
	if !IsBypassUpstreamThrottle(ctx) {
		if !AcquireUpstream() {
			return nil, u.Proto + "://" + u.RawURL, errors.New("upstream throttled: concurrency limit reached")
		}
		defer ReleaseUpstream()
	}

	switch u.Proto {
	case "udp", "tcp", "dot", "doq":
		if len(u.dialAddrs) == 0 {
			return nil, u.Proto + "://" + u.RawURL,
				fmt.Errorf("no dial addresses for %s://%s (hostname resolution failed at startup)", u.Proto, u.RawURL)
		}
	}

	targetURL := u.RawURL
	if u.hasClientNameTemplate {
		targetURL = strings.ReplaceAll(u.RawURL, "{client-name}", clientName)
	}

	encrypted := u.Proto == "dot" || u.Proto == "doh" || u.Proto == "doh3" || u.Proto == "doq"
	fwd := prepareForwardQuery(req, encrypted, u, clientAddr)

	switch u.Proto {
	case "udp":
		var (
			resp         *dns.Msg
			err          error
			lastDialAddr string
		)
		for _, dialAddr := range u.dialAddrs {
			lastDialAddr = dialAddr
			resp, _, err = u.udpClient.ExchangeContext(ctx, fwd, dialAddr)
			if err != nil || resp == nil {
				continue
			}

			prevCookie, _ := u.serverCookieHex.Load().(string)
			if valErr := u.validateUpstreamResponse(fwd, resp, true, u.DNS0x20, true); valErr != nil {
				err, resp = valErr, nil
				continue
			}

			if u.DNSCookies && resp.Rcode == dns.RcodeBadCookie {
				if curCookie, _ := u.serverCookieHex.Load().(string); curCookie == prevCookie {
					u.serverCookieHex.Store("")
				}
				fwdRetry := prepareForwardQuery(req, false, u, clientAddr)
				respRetry, _, retryErr := u.udpClient.ExchangeContext(ctx, fwdRetry, dialAddr)
				if retryErr != nil || respRetry == nil {
					err, resp = fmt.Errorf("badcookie retry failed: %v", retryErr), nil
					continue
				}
				if valErr := u.validateUpstreamResponse(fwdRetry, respRetry, true, u.DNS0x20, true); valErr != nil {
					err, resp = valErr, nil
					continue
				}
				if respRetry.Rcode == dns.RcodeBadCookie {
					err, resp = errors.New("upstream returned persistent BADCOOKIE"), nil
					continue
				}
				resp, fwd = respRetry, fwdRetry
			}

			if resp.Truncated {
				tcpFwd := prepareForwardQuery(req, false, u, clientAddr)
				stripEDNS0Cookie(tcpFwd)
				if tcpResp, _, tcpErr := u.exchangeStream(ctx, tcpFwd, dialAddr, "", false); tcpErr == nil && tcpResp != nil {
					return tcpResp, formatUpstreamLog("tcp", targetURL, dialAddr), nil
				}
			}

			return resp, formatUpstreamLog(u.Proto, targetURL, dialAddr), nil
		}
		if err != nil {
			return nil, formatUpstreamLog(u.Proto, targetURL, lastDialAddr), fmt.Errorf("udp exchange: %w", err)
		}
		return nil, formatUpstreamLog(u.Proto, targetURL, lastDialAddr), errors.New("udp exchange failed")

	case "tcp", "dot":
		effectiveHost := u.effectiveDialHost(clientName)
		var lastAddr string
		resp, addr, ech, err := u.runWithECHFallback(ctx, u.Proto, func(noECH bool) (*dns.Msg, string, bool, error) {
			var lastErr error
			for _, dialAddr := range u.dialAddrs {
				lastAddr = dialAddr
				if r, e, dErr := u.exchangeStream(ctx, fwd, dialAddr, effectiveHost, noECH); dErr == nil && r != nil {
					return r, dialAddr, e, nil
				} else {
					lastErr = dErr
				}
			}
			if lastErr == nil {
				lastErr = errors.New("stream exchange failed")
			}
			return nil, lastAddr, false, lastErr
		})
		label := u.protoLabel(u.Proto, ech)
		if err != nil {
			return nil, formatUpstreamLog(label, targetURL, addr), fmt.Errorf("stream exchange: %w", err)
		}
		return resp, formatUpstreamLog(label, targetURL, addr), nil

	case "doh":
		tryH3 := cfg.Server.UpgradeDoH3 &&
			u.h3Upgraded.Load() &&
			!u.dohSticky.Load() &&
			time.Now().UnixNano() > u.h3Cooldown.Load() &&
			u.h3Client != nil

		var (
			resp   *dns.Msg
			remote string
			ech    bool
			err    error
		)
		if tryH3 {
			resp, remote, ech, err = u.runHTTP(ctx, fwd, targetURL, "DoH3", true)
			if err != nil {
				if errors.Is(err, context.Canceled) || ctx.Err() != nil {
					return nil, formatUpstreamLog(u.protoLabel("DoH3", ech), targetURL, remote), err
				}
				u.recordDoH3Failure(targetURL, err, false, true)
				tryH3 = false
			} else {
				u.h3Fails.Store(0)
			}
		}
		if !tryH3 {
			resp, remote, ech, err = u.runHTTP(ctx, fwd, targetURL, "DoH", false)
		}

		base := u.Proto
		if tryH3 {
			base = "DoH3"
		}
		label := u.protoLabel(base, ech)
		if err != nil {
			return nil, formatUpstreamLog(label, targetURL, remote), fmt.Errorf("doh exchange: %w", err)
		}
		return resp, formatUpstreamLog(label, targetURL, remote), nil

	case "doh3":
		tryH3 := !u.dohSticky.Load() && (u.DoH3FallbackThreshold <= 0 || time.Now().UnixNano() > u.h3Cooldown.Load())
		if tryH3 {
			resp, remote, ech, err := u.runHTTP(ctx, fwd, targetURL, "DoH3", true)
			if err == nil {
				u.h3Fails.Store(0)
				return resp, formatUpstreamLog(u.protoLabel("doh3", ech), targetURL, remote), nil
			}
			if errors.Is(err, context.Canceled) || ctx.Err() != nil || u.DoH3FallbackThreshold <= 0 || u.h2Client == nil {
				return nil, formatUpstreamLog(u.protoLabel("doh3", ech), targetURL, remote), fmt.Errorf("doh3 exchange: %w", err)
			}

			h3Err := err
			resp, remote, ech, err = u.runHTTP(ctx, fwd, targetURL, "DoH", false)
			if err != nil {
				if u.dohAvailable.Load() {
					u.recordDoH3Failure(targetURL, h3Err, true, false)
				}
				return nil, formatUpstreamLog(u.protoLabel("doh3", ech), targetURL, remote), fmt.Errorf("doh3 exchange: %w", h3Err)
			}

			u.dohAvailable.Store(true)
			u.recordDoH3Failure(targetURL, h3Err, true, true)
			return resp, formatUpstreamLog(u.protoLabel("doh", ech), targetURL, remote), nil
		}

		resp, remote, ech, err := u.runHTTP(ctx, fwd, targetURL, "DoH", false)
		label := u.protoLabel("doh", ech)
		if err != nil {
			return nil, formatUpstreamLog(label, targetURL, remote), fmt.Errorf("doh fallback exchange: %w", err)
		}
		return resp, formatUpstreamLog(label, targetURL, remote), nil

	case "doq":
		resp, dialAddr, ech, err := u.runWithECHFallback(ctx, "DoQ", func(noECH bool) (*dns.Msg, string, bool, error) {
			return u.exchangeDoQ(ctx, fwd, u.effectiveDialHost(clientName), noECH)
		})
		label := u.protoLabel(u.Proto, ech)
		if err != nil {
			return nil, formatUpstreamLog(label, targetURL, dialAddr), fmt.Errorf("doq exchange: %w", err)
		}
		return resp, formatUpstreamLog(label, targetURL, dialAddr), nil

	default:
		return nil, targetURL, fmt.Errorf("unknown protocol: %s", u.Proto)
	}
}
