/*
File:    upstream_ddr.go
Version: 2.65.0
Last Updated: 01-Dec-2026 13:35 CET
Description:
  Discovery of Designated Resolvers (DDR), Encrypted Client Hello (ECH), and
  Application-Layer Protocol Negotiation (ALPN) extraction mechanics.

Changes:
  2.65.0 - [FIX/SECURITY] Switched `probeDoQOnce` to shared `doqWriteRead`
           (fixing unbounded QUIC stream read hangs during DDR bootstrap),
           enforced socket deadlines on DoT DDR probes, validated DDR responses
           via `validateUpstreamResponse`, and wired `newProbeQuery`.
  2.64.0 - [OPTIMIZE/DEDUP] Extracted `newOneShotProbeClient` and `doDDRPost`.
  2.63.0 - [OPTIMIZE/DEDUP] Collapsed SVCB/HTTPS ECH+ALPN loops into `scanSVCBValues`.
  2.62.0 - [SECURITY/FIX] Added CNAME/DNAME chain awareness to `extractSVCBParams`.
  2.61.0 - [CRITICAL/FIX] Substituted `{client-name}` on `echDomain` L7 probes.
  2.60.0 - [FEAT/FIX] Routed QUIC dials through `u.dialQUIC` with `no0RTT` retry.
  2.59.0 - [SECURITY/FIX] Unified `matchSVCBTarget` and `extractSVCBParams`.
  2.58.0 - [FEAT/PERF] Optimized `fetchDDRParams` when `echDomain` is set.
  2.57.0 - [FEAT/SECURITY] Queried `expectedHost` (`HTTPS`) directly over native proto.
  2.56.0 - [FEAT] Detected standard DoH (`h2`/`http/1.1` ALPN) in SVCB/HTTPS.
*/

package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"github.com/miekg/dns"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func matchSVCBTarget(svcbTarget, expectedHost string, isDDR bool, validChainNames []string) bool {
	if expectedHost == "" && len(validChainNames) == 0 {
		return true
	}
	targetFqdn := strings.ToLower(dns.Fqdn(svcbTarget))
	if svcbTarget == "." || svcbTarget == "" {
		targetFqdn = "."
	}

	switch cfg.Server.HostnameECH {
	case "any":
		return true
	case "apex":
		if targetFqdn == "." {
			return true
		}
		targetApex, _ := extractETLDPlusOne(strings.TrimSuffix(targetFqdn, "."))
		if expectedHost != "" {
			expectedFqdn := strings.ToLower(dns.Fqdn(expectedHost))
			if targetFqdn == expectedFqdn {
				return true
			}
			if expectedApex, _ := extractETLDPlusOne(strings.TrimSuffix(expectedFqdn, ".")); targetApex != "" && targetApex == expectedApex {
				return true
			}
		}
		for _, cn := range validChainNames {
			if targetFqdn == cn {
				return true
			}
			if cnApex, _ := extractETLDPlusOne(strings.TrimSuffix(cn, ".")); targetApex != "" && targetApex == cnApex {
				return true
			}
		}
		return false
	case "loose":
		if targetFqdn == "." || (expectedHost != "" && targetFqdn == strings.ToLower(dns.Fqdn(expectedHost))) {
			return true
		}
		return isValidBailiwickName(validChainNames, targetFqdn)
	default: // "strict"
		if !isDDR && targetFqdn == "." {
			return true
		}
		if targetFqdn == "." {
			return false
		}
		if expectedHost != "" && targetFqdn == strings.ToLower(dns.Fqdn(expectedHost)) {
			return true
		}
		return !isDDR && isValidBailiwickName(validChainNames, targetFqdn)
	}
}

func extractSVCBParams(rr dns.RR, expectedHost string, isDDR bool, validChainNames []string) (priority uint16, target string, values []dns.SVCBKeyValue, matched bool) {
	if len(validChainNames) > 0 && !isValidBailiwickName(validChainNames, strings.ToLower(dns.Fqdn(rr.Header().Name))) {
		return 0, "", nil, false
	}
	switch r := rr.(type) {
	case *dns.HTTPS:
		if r.Priority == 0 {
			return 0, r.Target, nil, false
		}
		return r.Priority, r.Target, r.Value, matchSVCBTarget(r.Target, expectedHost, isDDR, validChainNames)
	case *dns.SVCB:
		if r.Priority == 0 {
			return 0, r.Target, nil, false
		}
		return r.Priority, r.Target, r.Value, matchSVCBTarget(r.Target, expectedHost, isDDR, validChainNames)
	default:
		return 0, "", nil, false
	}
}

func scanSVCBValues(values []dns.SVCBKeyValue, checkALPN bool) (ech []byte, h3, h2 bool) {
	for _, v := range values {
		switch kv := v.(type) {
		case *dns.SVCBECHConfig:
			ech = kv.ECH
		case *dns.SVCBAlpn:
			if checkALPN {
				for _, a := range kv.Alpn {
					switch a {
					case "h3":
						h3 = true
					case "h2", "http/1.1":
						h2 = true
					}
				}
			}
		}
	}
	return ech, h3, h2
}

func (u *Upstream) runProbeWith0RTT(ctx context.Context, protoDesc string, fn func() (*dns.Msg, error)) (*dns.Msg, error) {
	was0RTT := u != nil && !u.no0RTT.Load() && !u.no0RTTVerified.Load()
	resp, err := fn()
	if err != nil && was0RTT && ctx.Err() == nil {
		u.no0RTT.Store(true)
		resp, err = fn()
		if err == nil {
			u.lockNo0RTT()
			if logTLS || logSystem {
				log.Printf("[TLS] [QUIC] Upstream %s: %s probe succeeded after disabling Allow0RTT; keeping 0-RTT disabled.", u.RawURL, protoDesc)
			}
		} else {
			u.revertUnverifiedNo0RTT()
		}
	}
	return resp, err
}

func newOneShotProbeClient(u *Upstream, sni, dialAddr string, useH3 bool) (*http.Client, func()) {
	tlsConf := getHardenedTLSConfig()
	tlsConf.ServerName = sni
	if useH3 {
		tr := &http3.Transport{
			TLSClientConfig: tlsConf,
			QUICConfig:      &quic.Config{HandshakeIdleTimeout: 3 * time.Second},
			Dial: func(dCtx context.Context, _ string, tlsCfg *tls.Config, qCfg *quic.Config) (*quic.Conn, error) {
				return u.dialQUIC(dCtx, dialAddr, tlsCfg, qCfg)
			},
		}
		return &http.Client{Timeout: 5 * time.Second, Transport: tr}, func() { _ = tr.Close() }
	}

	dialer := &net.Dialer{Timeout: 3 * time.Second}
	tr := &http.Transport{
		TLSClientConfig:   tlsConf,
		ForceAttemptHTTP2: true,
		DisableKeepAlives: true,
		DialContext: func(dCtx context.Context, network, _ string) (net.Conn, error) {
			return dialer.DialContext(dCtx, network, dialAddr)
		},
	}
	return &http.Client{Timeout: 5 * time.Second, Transport: tr}, tr.CloseIdleConnections
}

func doDDRPost(ctx context.Context, u *Upstream, sni, dialAddr, targetURL string, fwdBytes []byte, useH3 bool) (*dns.Msg, error) {
	client, cleanup := newOneShotProbeClient(u, sni, dialAddr, useH3)
	defer cleanup()

	hReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(fwdBytes))
	if err != nil {
		return nil, err
	}
	hReq.Header.Set("Content-Type", dohMediaType)
	hReq.Header.Set("Accept", dohMediaType)
	hReq.Header.Set("User-Agent", cfg.Server.UserAgent)

	httpResp, err := client.Do(hReq)
	if err != nil {
		return nil, err
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("http status %d", httpResp.StatusCode)
	}
	bodyBytes, err := readBoundedPayload(httpResp.Body, minDNSHeaderBytes)
	if err != nil {
		return nil, fmt.Errorf("read DDR payload: %w", err)
	}
	resp := new(dns.Msg)
	return resp, resp.Unpack(bodyBytes)
}

func fetchDDRParams(u *Upstream, expectedHost, echDomain string) ([]byte, bool, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	targetURL := u.RawURL
	if u.hasClientNameTemplate {
		targetURL = strings.ReplaceAll(targetURL, "{client-name}", "bootstrap")
		expectedHost = strings.ReplaceAll(expectedHost, "{client-name}", "bootstrap")
	}
	echDomain = strings.ReplaceAll(echDomain, "{client-name}", "bootstrap")

	probeSNI := expectedHost
	if probeSNI == "" && echDomain != "" {
		probeSNI = echDomain
	}

	if logDDR {
		log.Printf("[DDR] Initiating extended bootstrap for upstream %s via %s", probeSNI, u.Proto)
	}

	_, defPort := parseHostPort(u.RawURL, u.Proto)
	var targets []string
	switch {
	case len(u.dialAddrs) > 0:
		for _, da := range u.dialAddrs {
			if _, _, err := net.SplitHostPort(da); err == nil {
				targets = append(targets, da)
			} else {
				targets = append(targets, net.JoinHostPort(da, defPort))
			}
		}
	case len(u.BootstrapIPs) > 0:
		for _, ip := range u.BootstrapIPs {
			targets = append(targets, net.JoinHostPort(ip, defPort))
		}
	default:
		h, port := parseHostPort(u.RawURL, u.Proto)
		if expectedHost != "" {
			h = expectedHost
		}
		targets = []string{net.JoinHostPort(h, port)}
	}

	probeDoQOnce := func(dialCtx context.Context, dialAddr string, fwdBytes []byte) (*dns.Msg, error) {
		tlsConf := getHardenedTLSConfig()
		tlsConf.ServerName = probeSNI
		tlsConf.NextProtos = []string{"doq"}

		conn, err := u.dialQUIC(dialCtx, dialAddr, tlsConf, &quic.Config{HandshakeIdleTimeout: 3 * time.Second})
		if err != nil {
			return nil, err
		}
		defer conn.CloseWithError(0, "ddr complete")
		return doqWriteRead(dialCtx, conn, fwdBytes)
	}

	sendProbe := func(qName string, qType uint16) (*dns.Msg, error) {
		req := newProbeQuery(qName, qType)
		fwd := prepareForwardQuery(req, true, nil, netip.Addr{})
		if u.Proto == "doh" || u.Proto == "doh3" || u.Proto == "doq" {
			fwd.Id = 0
		}
		fwdBytes, packErr := fwd.Pack()
		if packErr != nil {
			if logDDR || logSystem {
				log.Printf("[DDR] WARNING: Failed to pack SVCB/HTTPS query payload: %v", packErr)
			}
			return nil, packErr
		}

		var resp *dns.Msg
		var err error
		checkID := u.Proto == "dot"

		for _, dialAddr := range targets {
			err, resp = nil, nil
			dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)

			switch u.Proto {
			case "dot":
				tlsConf := getHardenedTLSConfig()
				tlsConf.ServerName = probeSNI
				tlsConf.NextProtos = []string{"dot"}
				if conn, dErr := dns.DialTimeoutWithTLS("tcp-tls", dialAddr, tlsConf, 5*time.Second); dErr == nil {
					_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
					if err = conn.WriteMsg(fwd); err == nil {
						resp, err = conn.ReadMsg()
					}
					_ = conn.Close()
				} else {
					err = dErr
				}

			case "doh":
				if cfg.Server.UpgradeDoH3 {
					resp, err = u.runProbeWith0RTT(dialCtx, "DDR HTTP/3", func() (*dns.Msg, error) {
						return doDDRPost(dialCtx, u, probeSNI, dialAddr, targetURL, fwdBytes, true)
					})
				}
				if !cfg.Server.UpgradeDoH3 || err != nil || resp == nil {
					resp, err = doDDRPost(dialCtx, u, probeSNI, dialAddr, targetURL, fwdBytes, false)
				}

			case "doh3":
				resp, err = u.runProbeWith0RTT(dialCtx, "DDR HTTP/3", func() (*dns.Msg, error) {
					return doDDRPost(dialCtx, u, probeSNI, dialAddr, targetURL, fwdBytes, true)
				})

			case "doq":
				resp, err = u.runProbeWith0RTT(dialCtx, "DDR DoQ", func() (*dns.Msg, error) {
					return probeDoQOnce(dialCtx, dialAddr, fwdBytes)
				})
			}

			dialCancel()
			if err == nil && resp != nil {
				if valErr := (*Upstream)(nil).validateUpstreamResponse(fwd, resp, checkID, false, false); valErr != nil {
					err, resp = valErr, nil
					continue
				}
				break
			}
		}
		return resp, err
	}

	var extractedECH []byte
	var supportsH3, supportsH2 bool

	absorbSVCB := func(resp *dns.Msg, qName, matchHost string, isDDR, checkALPN bool) {
		var chainBuf [64]string
		validChain, _, _ := walkBailiwickChain(resp.Answer, qName, 8, &chainBuf)
		expectedHostFqdn := dns.Fqdn(matchHost)
		for _, rr := range resp.Answer {
			prio, target, values, isMatch := extractSVCBParams(rr, matchHost, isDDR, validChain)
			if prio == 0 {
				continue
			}
			if isDDR && logDDR {
				log.Printf("[DDR] Found SVCB record for Target: %s (Expected: %s)", target, expectedHostFqdn)
			}
			if isMatch {
				ech, h3, h2 := scanSVCBValues(values, checkALPN)
				if len(ech) > 0 {
					extractedECH = ech
				}
				supportsH3 = supportsH3 || h3
				supportsH2 = supportsH2 || h2
			} else if isDDR && logDDR {
				log.Printf("[DDR] Skipping SVCB record: Target mismatch (Target: %s, Expected: %s, Mode: %s)", target, expectedHostFqdn, cfg.Server.HostnameECH)
			}
		}
	}

	needsALPN := (u.Proto == "doh" && cfg.Server.UpgradeDoH3 && !u.h3Upgraded.Load()) ||
		(u.Proto == "doh3" && !u.dohAvailable.Load())

	if expectedHost != "" && (echDomain == "" || needsALPN) {
		if logDDR {
			log.Printf("[DDR] Executing _dns.resolver.arpa SVCB query against %s using native protocol %s", expectedHost, u.Proto)
		}
		resp, err := sendProbe("_dns.resolver.arpa.", dns.TypeSVCB)
		switch {
		case err != nil:
			if logDDR || logSystem {
				log.Printf("[DDR] WARNING: Failed to query upstream %s for DDR parameters via DNS: %v", expectedHost, err)
			}
		case resp == nil:
			if logDDR {
				log.Printf("[DDR] Received empty DNS response from upstream %s", expectedHost)
			}
		default:
			if logDDR {
				log.Printf("[DDR] Received response (RCODE: %s) with %d Answer records from %s", RcodeStr(resp.Rcode), len(resp.Answer), expectedHost)
			}
			absorbSVCB(resp, "_dns.resolver.arpa.", expectedHost, true, true)
		}
	}

	if echDomain != "" {
		if logDDR {
			log.Printf("[DDR] Executing explicit ECH discovery query for %s (HTTPS) directly via %s", echDomain, u.Proto)
		}
		echFqdn := dns.Fqdn(echDomain)
		if respEch, errEch := sendProbe(echFqdn, dns.TypeHTTPS); errEch == nil && respEch != nil {
			absorbSVCB(respEch, echFqdn, echDomain, false, echDomain == expectedHost)
		} else if logDDR || logSystem {
			log.Printf("[DDR] WARNING: Explicit ECH discovery query for %s failed: %v", echDomain, errEch)
		}
	} else if len(extractedECH) == 0 && expectedHost != "" {
		if logDDR {
			log.Printf("[DDR] Executing direct HTTPS record query for %s via %s", expectedHost, u.Proto)
		}
		hostFqdn := dns.Fqdn(expectedHost)
		if respHost, errHost := sendProbe(hostFqdn, dns.TypeHTTPS); errHost == nil && respHost != nil {
			absorbSVCB(respHost, hostFqdn, expectedHost, false, true)
		}
	}

	if logDDR {
		if len(extractedECH) > 0 {
			log.Printf("[DDR] Successfully extracted ECH Config payload (%d bytes) via DNS SVCB/HTTPS for %s", len(extractedECH), probeSNI)
		}
		if supportsH3 {
			log.Printf("[DDR] Successfully discovered HTTP/3 (ALPN: h3) support via DNS SVCB for %s", probeSNI)
		}
		if supportsH2 {
			log.Printf("[DDR] Successfully discovered DoH (ALPN: h2/http/1.1) support via DNS SVCB for %s", probeSNI)
		}
	}

	if len(extractedECH) == 0 && (u.Proto == "doh" || u.Proto == "doh3") {
		l7Host := expectedHost
		if echDomain != "" {
			l7Host = echDomain
		}
		if l7Host != "" {
			tryH3 := u.Proto == "doh3" || (u.Proto == "doh" && cfg.Server.UpgradeDoH3)
			allowH2Fallback := u.Proto == "doh" || u.dohAvailable.Load() || u.DoH3FallbackThreshold > 0

			for _, ep := range [2]struct {
				path   string
				isJSON bool
			}{
				{"/.well-known/origin-svcb", true},
				{"/.well-known/ech", false},
			} {
				if logDDR {
					log.Printf("[DDR] Attempting Out-of-Band L7 ECH fallback for %s via %s", l7Host, ep.path)
				}
				wkECH, wkErr := fetchWellKnownFallback(ctx, u, l7Host, targets, tryH3, allowH2Fallback, ep.path, ep.isJSON)
				if wkErr == nil && len(wkECH) > 0 {
					extractedECH = wkECH
					if logDDR {
						log.Printf("[DDR] Successfully extracted ECH Config payload (%d bytes) for %s via Out-of-Band L7 %s", len(extractedECH), l7Host, ep.path)
					}
					break
				}
				if logDDR {
					log.Printf("[DDR] L7 fallback via %s failed for %s: %v", ep.path, l7Host, wkErr)
				}
			}
		}
	}

	if len(extractedECH) > 0 || supportsH3 || supportsH2 {
		return extractedECH, supportsH3, supportsH2
	}
	if logDDR {
		log.Printf("[DDR] No valid ECH/ALPN configurations discovered for upstream %s", probeSNI)
	}
	return nil, false, false
}

func bootstrapResolveECH(host, echDomain string, servers []*Upstream) ([]byte, []string, bool, bool) {
	var ech []byte
	var hints []string
	var supportsH3, supportsH2 bool
	seenMap := make(map[string]struct{})

	addHint := func(ip net.IP) {
		ipStr := ip.String()
		if _, dup := seenMap[ipStr]; !dup {
			seenMap[ipStr] = struct{}{}
			hints = append(hints, ipStr)
		}
	}

	queryHTTPS := func(target string, extractECHOnly bool) {
		fqdn := dns.Fqdn(target)
		m := newProbeQuery(fqdn, dns.TypeHTTPS)

		for _, u := range servers {
			if u == nil {
				continue
			}
			ctx, cancel := context.WithTimeout(WithBypassUpstreamThrottle(context.Background()), 3*time.Second)
			resp, _, err := u.Exchange(ctx, m, "bootstrap", "bootstrap", netip.Addr{})
			cancel()
			if err != nil || resp == nil {
				continue
			}

			var chainBuf [64]string
			validChain, _, _ := walkBailiwickChain(resp.Answer, fqdn, 8, &chainBuf)

			for _, rr := range resp.Answer {
				prio, _, values, isMatch := extractSVCBParams(rr, target, false, validChain)
				if prio == 0 || !isMatch {
					continue
				}
				gotECH, h3, h2 := scanSVCBValues(values, !extractECHOnly)
				if len(gotECH) > 0 {
					ech = gotECH
				}
				supportsH3 = supportsH3 || h3
				supportsH2 = supportsH2 || h2

				if !extractECHOnly {
					for _, v := range values {
						switch kv := v.(type) {
						case *dns.SVCBIPv4Hint:
							if ipVersionSupport != "ipv6" {
								for _, ip := range kv.Hint {
									addHint(ip)
								}
							}
						case *dns.SVCBIPv6Hint:
							if ipVersionSupport != "ipv4" {
								for _, ip := range kv.Hint {
									addHint(ip)
								}
							}
						}
					}
				}
			}
			break
		}
	}

	if host != "" {
		queryHTTPS(host, false)
	}
	if echDomain != "" && echDomain != host {
		queryHTTPS(echDomain, true)
	}
	return ech, hints, supportsH3, supportsH2
}

func fetchWellKnownFallback(ctx context.Context, u *Upstream, l7Host string, targets []string, tryH3, allowH2Fallback bool, uriPath string, isJSON bool) ([]byte, error) {
	if l7Host == "" {
		return nil, errors.New("empty L7 discovery host")
	}
	wkURL := "https://" + l7Host + uriPath

	modes := []bool{false}
	if tryH3 {
		modes = []bool{true}
		if allowH2Fallback {
			modes = append(modes, false)
		}
	}

	doL7Attempt := func(dialAddr string, useH3 bool) ([]byte, error) {
		dialCtx, dialCancel := context.WithTimeout(ctx, 5*time.Second)
		defer dialCancel()

		client, cleanup := newOneShotProbeClient(u, l7Host, dialAddr, useH3)
		defer cleanup()

		req, err := http.NewRequestWithContext(dialCtx, http.MethodGet, wkURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("User-Agent", cfg.Server.UserAgent)
		req.Header.Set("Accept", "application/json, application/echconfig-list, application/octet-stream")

		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("http status %d", resp.StatusCode)
		}

		bodyBytes, readErr := readBoundedPayload(resp.Body, 1)
		if readErr != nil {
			return nil, fmt.Errorf("read L7 fallback body: %w", readErr)
		}

		if isJSON {
			var svcbResp struct {
				Endpoints []struct {
					ECH string `json:"ech"`
				} `json:"endpoints"`
			}
			if err := json.Unmarshal(bodyBytes, &svcbResp); err != nil {
				return nil, fmt.Errorf("failed to parse origin-svcb JSON: %v", err)
			}
			for _, ep := range svcbResp.Endpoints {
				if ep.ECH != "" {
					if echBytes, decErr := decodeBase64Flex(ep.ECH); decErr == nil && len(echBytes) > 0 {
						return echBytes, nil
					}
				}
			}
			return nil, errors.New("no valid ECH config in origin-svcb endpoints")
		}
		return bodyBytes, nil
	}

	var lastErr error
	for _, dialAddr := range targets {
		for _, useH3 := range modes {
			was0RTT := useH3 && u != nil && !u.no0RTT.Load() && !u.no0RTTVerified.Load()
			b, err := doL7Attempt(dialAddr, useH3)
			if err == nil && len(b) > 0 {
				return b, nil
			}
			if err != nil && was0RTT && ctx.Err() == nil {
				u.no0RTT.Store(true)
				b, err = doL7Attempt(dialAddr, true)
				if err == nil && len(b) > 0 {
					u.lockNo0RTT()
					if logTLS || logSystem {
						log.Printf("[TLS] [QUIC] Upstream %s: L7 well-known HTTP/3 probe succeeded after disabling Allow0RTT; keeping 0-RTT disabled.", u.RawURL)
					}
					return b, nil
				}
				u.revertUnverifiedNo0RTT()
			}
			lastErr = err
		}
	}

	if lastErr != nil {
		return nil, lastErr
	}
	return nil, errors.New("no responsive targets for L7 discovery")
}
