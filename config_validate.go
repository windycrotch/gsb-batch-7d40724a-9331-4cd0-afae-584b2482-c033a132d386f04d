/*
File:    config_validate.go
Version: 1.3.0 (Split)
Last Updated: 30-Nov-2026 11:32 CET

Description:
  Strict fail-closed configuration validation and default normalization
  executed at startup and during `--test` CLI runs.

Changes:
  1.3.0 - [OPTIMIZE/DEDUP] Consolidated 12 enum validation switches, 4 optional
          feature-action switches, 3 security-toggle action checks, 6 CIDR mask
          bounds checks, and duplicated inline/file RType and DomainPolicy
          validators into `normEnum`, `validateOptionalFeatureAction`,
          `validateToggleSecurityAction`, `validateMaskBounds`,
          `validateRtypeKey`, and `validateDomainPolicyKey`.
  1.2.0 - [SECURITY/FIX] Validated `server.ddr.hostnames`, `identity.poll_interval`,
          `?ech=`, and `?echdomain=`.
  1.1.0 - [SECURITY/FIX] Failed closed on empty `webui.password`, unknown budget
          categories, groups, or upstream references, and defaulted `max_tracked_ips`.
  1.0.0 - [REFACTOR] Extracted `validateConfig` and helpers from `config.go`.
*/

package main

import (
	"fmt"
	"log"
	"net"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/miekg/dns"
)

func normEnum(field, raw, emptyDefault string, allowed ...string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if v == "" {
		return emptyDefault, nil
	}
	for _, a := range allowed {
		if v == a {
			return v, nil
		}
	}
	return "", fmt.Errorf("%s %q must be one of: %s", field, raw, strings.Join(allowed, ", "))
}

func validateMaskBounds(field string, val, maxBits int) error {
	if val < 0 || val > maxBits {
		return fmt.Errorf("%s (%d) must be between 0 and %d", field, val, maxBits)
	}
	return nil
}

func validateSecurityAction(field, raw, defaultAct string) (string, error) {
	act := strings.ToUpper(strings.TrimSpace(raw))
	if act == "" {
		return defaultAct, nil
	}
	switch act {
	case "BLOCK", "DROP", "LOG":
		return act, nil
	default:
		if _, ok := dns.StringToRcode[act]; !ok {
			return "", fmt.Errorf("%s %q must be 'BLOCK', 'DROP', 'LOG', or a valid DNS RCODE", field, raw)
		}
		return act, nil
	}
}

func validateToggleSecurityAction(field string, enabled bool, action *string, defaultAct string) error {
	if !enabled && *action == "" {
		return nil
	}
	act, err := validateSecurityAction(field, *action, defaultAct)
	if err != nil {
		return err
	}
	if enabled {
		*action = act
	}
	return nil
}

func validateOptionalFeatureAction(field, raw string, allowDropAndRcode bool) (string, error) {
	act := strings.ToUpper(strings.TrimSpace(raw))
	switch act {
	case "", "DISABLE", "DISABLED", "OFF", "FALSE", "NONE":
		return "disabled", nil
	case "BLOCK", "LOG":
		return act, nil
	case "DROP":
		if allowDropAndRcode {
			return act, nil
		}
	default:
		if allowDropAndRcode {
			if _, ok := dns.StringToRcode[act]; ok {
				return act, nil
			}
		}
	}
	if allowDropAndRcode {
		return "", fmt.Errorf("%s %q must be 'disabled', 'BLOCK', 'DROP', 'LOG', or a valid DNS RCODE", field, raw)
	}
	return "", fmt.Errorf("%s %q must be 'disabled', 'LOG', or 'BLOCK'", field, raw)
}

func validatePolicyActionStr(field, raw string) error {
	act := strings.ToUpper(strings.TrimSpace(raw))
	if act == "BLOCK" || act == "DROP" {
		return nil
	}
	if _, ok := dns.StringToRcode[act]; !ok {
		return fmt.Errorf("%s %q must be 'BLOCK', 'DROP', or a valid DNS RCODE", field, raw)
	}
	return nil
}

func validateListenAddrs(field string, addrs []string) error {
	for _, raw := range addrs {
		a := strings.TrimSpace(raw)
		if a == "" {
			return fmt.Errorf("%s contains an empty listener address", field)
		}
		_, portStr, err := net.SplitHostPort(a)
		if err != nil {
			return fmt.Errorf("%s %q must be in host:port format: %w", field, raw, err)
		}
		if p, err := strconv.ParseUint(portStr, 10, 16); err != nil || p == 0 {
			return fmt.Errorf("%s %q has invalid port %q", field, raw, portStr)
		}
	}
	return nil
}

func validatePrefixEntries(field string, entries []string) error {
	for _, raw := range entries {
		s := strings.TrimSpace(raw)
		if s == "" {
			continue
		}
		if !strings.Contains(s, "/") {
			if _, err := netip.ParseAddr(s); err != nil {
				return fmt.Errorf("%s: invalid IP address %q: %w", field, raw, err)
			}
			continue
		}
		if _, err := ParsePrefixUnmapped(s); err != nil {
			return fmt.Errorf("%s: invalid CIDR prefix %q: %w", field, raw, err)
		}
	}
	return nil
}

func validateOptionalDuration(field, raw string, allowZero bool) error {
	s := strings.TrimSpace(raw)
	if s == "" || (allowZero && (s == "0" || s == "0s")) {
		return nil
	}
	if d, err := time.ParseDuration(s); err != nil || d <= 0 {
		if allowZero {
			return fmt.Errorf("%s %q must be a positive duration or 0s", field, raw)
		}
		return fmt.Errorf("%s %q must be a positive duration", field, raw)
	}
	return nil
}

func validateUpstreamURLSyntax(field, raw string, requireBootstrapIP bool) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		if requireBootstrapIP {
			return nil
		}
		return fmt.Errorf("%s contains an empty upstream URL", field)
	}

	full := trimmed
	if requireBootstrapIP && !strings.Contains(full, "://") {
		addrPart, hashSuffix, hasHash := strings.Cut(full, "#")
		if hasHash {
			hashSuffix = "#" + hashSuffix
		}
		host, port, err := net.SplitHostPort(addrPart)
		if err != nil {
			host = strings.TrimPrefix(strings.TrimSuffix(addrPart, "]"), "[")
			port = "53"
		}
		full = "udp://" + net.JoinHostPort(host, port) + hashSuffix
	}

	urlPart, bootPart, hasBoot := strings.Cut(full, "#")

	isHTTP := false
	switch {
	case strings.HasPrefix(urlPart, "udp://"),
		strings.HasPrefix(urlPart, "tcp://"),
		strings.HasPrefix(urlPart, "dot://"),
		strings.HasPrefix(urlPart, "tls://"),
		strings.HasPrefix(urlPart, "doq://"):
	case strings.HasPrefix(urlPart, "doh://"),
		strings.HasPrefix(urlPart, "https://"),
		strings.HasPrefix(urlPart, "doh3://"):
		isHTTP = true
	default:
		return fmt.Errorf("%s: unsupported upstream scheme in %q", field, raw)
	}

	var hasExplicitIP bool
	if hasBoot && strings.TrimSpace(bootPart) != "" {
		for _, rip := range strings.Split(bootPart, ",") {
			rip = strings.TrimSpace(rip)
			if rip == "" {
				continue
			}
			if _, err := netip.ParseAddr(rip); err != nil {
				return fmt.Errorf("%s: invalid bootstrap IP %q in %q: %w", field, rip, raw, err)
			}
			hasExplicitIP = true
		}
	}

	clean := urlPart
	if idx := strings.Index(clean, "://"); idx >= 0 {
		clean = clean[idx+3:]
	}
	if base, queryPart, hasQ := strings.Cut(clean, "?"); hasQ {
		clean = base
		for _, param := range strings.Split(queryPart, "&") {
			switch {
			case strings.HasPrefix(param, "ech="):
				decoded, decErr := decodeBase64Flex(param[4:])
				if decErr != nil || len(decoded) == 0 {
					return fmt.Errorf("%s: invalid base64 in ?ech= parameter of %q: %v", field, raw, decErr)
				}
				if cfgs, cfgErr := extractECHConfigs(decoded); cfgErr != nil || len(cfgs) == 0 {
					return fmt.Errorf("%s: malformed ECHConfigList in ?ech= parameter of %q: %v", field, raw, cfgErr)
				}
			case strings.HasPrefix(param, "echdomain="):
				echDom := lowerTrimDot(strings.TrimSpace(strings.ReplaceAll(param[10:], "{client-name}", "client")))
				if echDom == "" || strings.Contains(echDom, "*") || net.ParseIP(echDom) != nil || !isValidQNAME(echDom, dns.TypeHTTPS) {
					return fmt.Errorf("%s: invalid domain in ?echdomain= parameter of %q", field, raw)
				}
			}
		}
	}
	clean, _ = stripMethodModifier(clean)

	if isHTTP {
		parsedURL, uErr := url.Parse("https://" + strings.ReplaceAll(clean, "{client-name}", "client"))
		if uErr != nil || parsedURL.Host == "" {
			return fmt.Errorf("%s: malformed HTTP/DoH URL %q", field, raw)
		}
	}

	hostPart, _, _ := strings.Cut(clean, "/")
	if strings.TrimSpace(hostPart) == "" {
		return fmt.Errorf("%s: missing host in %q", field, raw)
	}
	hostOnly, portStr, splitErr := net.SplitHostPort(hostPart)
	if splitErr == nil {
		if p, pErr := strconv.ParseUint(portStr, 10, 16); pErr != nil || p == 0 {
			return fmt.Errorf("%s: invalid port %q in %q", field, portStr, raw)
		}
	} else {
		hostOnly = strings.TrimPrefix(strings.TrimSuffix(hostPart, "]"), "[")
	}

	if _, err := netip.ParseAddr(hostOnly); err == nil {
		hasExplicitIP = true
	}
	if requireBootstrapIP && !hasExplicitIP {
		return fmt.Errorf("%s: bootstrap server %q must contain an explicit IP address (e.g. #1.1.1.1)", field, raw)
	}
	return nil
}

func validateScheduleSpec(groupName, entry string) error {
	parts := strings.Fields(strings.TrimSpace(entry))
	if len(parts) == 0 || len(parts) > 2 {
		return fmt.Errorf("groups.%s.schedule: invalid entry %q", groupName, entry)
	}
	var dayPart, timePart string
	if len(parts) == 1 {
		timePart = parts[0]
	} else {
		dayPart, timePart = parts[0], parts[1]
	}
	if dayPart != "" {
		spec := strings.ReplaceAll(strings.ReplaceAll(strings.ToLower(dayPart), "weekdays", "mon-fri"), "weekend", "sat,sun")
		for _, tok := range strings.Split(spec, ",") {
			tok = strings.TrimSpace(tok)
			if tok == "" {
				return fmt.Errorf("groups.%s.schedule: empty day token in %q", groupName, entry)
			}
			if d1, d2, hasRange := strings.Cut(tok, "-"); hasRange {
				_, ok1 := dayNamesMap[d1]
				_, ok2 := dayNamesMap[d2]
				if !ok1 || !ok2 {
					return fmt.Errorf("groups.%s.schedule: invalid day range %q in %q", groupName, tok, entry)
				}
			} else if _, ok := dayNamesMap[tok]; !ok {
				return fmt.Errorf("groups.%s.schedule: unknown day %q in %q", groupName, tok, entry)
			}
		}
	}
	startStr, endStr, ok := strings.Cut(timePart, "-")
	if !ok || startStr == "" {
		return fmt.Errorf("groups.%s.schedule: invalid time range %q in %q (expected HH:MM-HH:MM)", groupName, timePart, entry)
	}
	if _, _, ok1 := parseHHMM(startStr); !ok1 {
		return fmt.Errorf("groups.%s.schedule: invalid start time in %q", groupName, entry)
	}
	if _, _, ok2 := parseHHMM(endStr); !ok2 {
		return fmt.Errorf("groups.%s.schedule: invalid end time in %q", groupName, entry)
	}
	return nil
}

func validateBudgetValue(groupName, key, val string) error {
	trimmed := strings.TrimSpace(val)
	if trimmed == "" {
		return fmt.Errorf("groups.%s.budget.%s cannot be empty", groupName, key)
	}
	upper := strings.ToUpper(trimmed)
	switch {
	case upper == "ALLOW", upper == "BLOCK", upper == "FREE", upper == "LOG", upper == "UNLIMITED", upper == "UNTRIGGER":
		return nil
	case strings.HasPrefix(upper, "UNTRIGGER "):
		if d, err := time.ParseDuration(strings.TrimSpace(trimmed[len("UNTRIGGER "):])); err != nil || d <= 0 {
			return fmt.Errorf("groups.%s.budget.%s: invalid UNTRIGGER duration %q", groupName, key, val)
		}
		return nil
	default:
		if d, err := time.ParseDuration(trimmed); err != nil || d < 0 {
			return fmt.Errorf("groups.%s.budget.%s: invalid budget %q (expected duration, ALLOW, BLOCK, FREE, LOG, UNLIMITED, or UNTRIGGER)", groupName, key, val)
		}
		return nil
	}
}

func validateRRMap(field string, source map[string]interface{}) error {
	for rawKey, rawVal := range source {
		keys := splitDomainPolicyKeys(rawKey)
		if len(keys) == 0 {
			return fmt.Errorf("%s: empty domain key", field)
		}
		for _, tok := range keys {
			if isRegexKey(tok) {
				if _, err := compileDomainRegex(tok); err != nil {
					return fmt.Errorf("%s: %w", field, err)
				}
			}
		}
		switch val := rawVal.(type) {
		case string:
			if strings.TrimSpace(val) == "" {
				return fmt.Errorf("%s[%q]: target cannot be empty", field, rawKey)
			}
		case []interface{}:
			validIPs := 0
			for _, item := range val {
				str, ok := item.(string)
				if !ok {
					return fmt.Errorf("%s[%q]: list elements must be IP strings", field, rawKey)
				}
				if _, err := netip.ParseAddr(strings.TrimSpace(str)); err != nil {
					return fmt.Errorf("%s[%q]: invalid IP %q in list (lists only support A/AAAA IPs, not CNAMEs)", field, rawKey, str)
				}
				validIPs++
			}
			if validIPs == 0 {
				return fmt.Errorf("%s[%q]: IP list cannot be empty", field, rawKey)
			}
		default:
			return fmt.Errorf("%s[%q]: value must be a string (IP/CNAME) or list of IP strings", field, rawKey)
		}
	}
	return nil
}

func validateRtypeKey(field, raw string) error {
	for _, typeName := range strings.Split(raw, ",") {
		typeName = strings.TrimSpace(typeName)
		if typeName == "" {
			continue
		}
		if _, ok := dns.StringToType[strings.ToUpper(typeName)]; !ok {
			return fmt.Errorf("%s: unknown DNS RR type %q", field, typeName)
		}
	}
	return nil
}

func validateDomainPolicyKey(field, raw string) error {
	for _, tok := range splitDomainPolicyKeys(raw) {
		if isRegexKey(tok) {
			if _, err := compileDomainRegex(tok); err != nil {
				return fmt.Errorf("%s: %w", field, err)
			}
		}
	}
	return nil
}

// ---------------------------------------------------------------------------
// Master Configuration Validation
// ---------------------------------------------------------------------------

func validateConfig() error {
	for _, l := range []struct {
		name  string
		addrs []string
	}{
		{"server.listen_udp", cfg.Server.ListenUDP},
		{"server.listen_tcp", cfg.Server.ListenTCP},
		{"server.listen_dot", cfg.Server.ListenDoT},
		{"server.listen_doh", cfg.Server.ListenDoH},
		{"server.listen_doq", cfg.Server.ListenDoQ},
		{"webui.listen_http", cfg.WebUI.ListenHTTP},
		{"webui.listen_https", cfg.WebUI.ListenHTTPS},
	} {
		if err := validateListenAddrs(l.name, l.addrs); err != nil {
			return err
		}
	}
	if cfg.WebUI.Listen != "" {
		if err := validateListenAddrs("webui.listen", []string{cfg.WebUI.Listen}); err != nil {
			return err
		}
	}

	var err error
	if cfg.Server.SupportIPVersion, err = normEnum("server.support_ip_version", cfg.Server.SupportIPVersion, "both", "both", "ipv4", "ipv6"); err != nil {
		return err
	}

	blkAct := strings.ToUpper(strings.TrimSpace(cfg.Server.BlockAction))
	switch blkAct {
	case "", "NULL":
		cfg.Server.BlockAction = "NULL"
	case "DROP", "LOG", "IP":
		cfg.Server.BlockAction = blkAct
	default:
		if _, ok := dns.StringToRcode[blkAct]; !ok {
			return fmt.Errorf("server.block_action %q must be 'NULL', 'DROP', 'LOG', 'IP', or a valid DNS RCODE", cfg.Server.BlockAction)
		}
		cfg.Server.BlockAction = blkAct
	}

	for _, ipStr := range cfg.Server.BlockIPs {
		if _, err := netip.ParseAddr(strings.TrimSpace(ipStr)); err != nil {
			return fmt.Errorf("server.block_ips: invalid IP address %q: %w", ipStr, err)
		}
	}

	if cfg.Server.UDPWorkers < 0 || cfg.Server.MemoryLimitMB < 0 || cfg.Server.MaxTCPConnections < 0 ||
		cfg.Server.UpstreamStaggerMs < 0 || cfg.Server.UpstreamTimeoutMs < 0 || cfg.Server.SyntheticTTL < 0 {
		return fmt.Errorf("server worker, memory, connection, timeout, and TTL settings must not be negative")
	}

	if (cfg.Server.TLSCert != "") != (cfg.Server.TLSKey != "") {
		return fmt.Errorf("server.tls_cert and server.tls_key must both be set or both be empty")
	}
	if (cfg.Server.ECHConfigList != "") != (cfg.Server.ECHKey != "") {
		return fmt.Errorf("server.ech_config_list and server.ech_key must both be set or both be empty")
	}

	for _, p := range []struct {
		name string
		list []string
	}{
		{"server.acl.allow", cfg.Server.ACL.Allow},
		{"server.acl.deny", cfg.Server.ACL.Deny},
		{"server.trusted_proxies", cfg.Server.TrustedProxies},
		{"server.rate_limit.exempt", cfg.Server.RateLimit.Exempt},
		{"server.exfiltration.exempt", cfg.Server.Exfiltration.Exempt},
		{"webui.acl.allow", cfg.WebUI.ACL.Allow},
		{"webui.acl.deny", cfg.WebUI.ACL.Deny},
	} {
		if err := validatePrefixEntries(p.name, p.list); err != nil {
			return err
		}
	}

	if cfg.Server.RateLimit.QPS < 0 || cfg.Server.RateLimit.Burst < 0 || cfg.Server.RateLimit.MaxTrackedIPs < 0 ||
		cfg.Server.RateLimit.PenaltyBox.StrikeThreshold < 0 || cfg.Server.RateLimit.PenaltyBox.BanDurationMin < 0 {
		return fmt.Errorf("server.rate_limit settings must not be negative")
	}
	if err := validateMaskBounds("server.rate_limit.ipv4_prefix_length", cfg.Server.RateLimit.IPv4PrefixLength, 32); err != nil {
		return err
	}
	if err := validateMaskBounds("server.rate_limit.ipv6_prefix_length", cfg.Server.RateLimit.IPv6PrefixLength, 128); err != nil {
		return err
	}
	if cfg.Server.RateLimit.Enabled && cfg.Server.RateLimit.MaxTrackedIPs == 0 {
		cfg.Server.RateLimit.MaxTrackedIPs = 1000
	}

	if cfg.Server.Exfiltration.MinThresholdBPS < 0 || cfg.Server.Exfiltration.AnomalyMultiplier < 0 ||
		cfg.Server.Exfiltration.MaxTrackedIPs < 0 || cfg.Server.Exfiltration.PenaltyBox.StrikeThreshold < 0 ||
		cfg.Server.Exfiltration.PenaltyBox.BanDurationMin < 0 {
		return fmt.Errorf("server.exfiltration settings must not be negative")
	}
	if err := validateMaskBounds("server.exfiltration.ipv4_prefix_length", cfg.Server.Exfiltration.IPv4PrefixLength, 32); err != nil {
		return err
	}
	if err := validateMaskBounds("server.exfiltration.ipv6_prefix_length", cfg.Server.Exfiltration.IPv6PrefixLength, 128); err != nil {
		return err
	}

	if cfg.Server.UpstreamSelection, err = normEnum("server.upstream_selection", cfg.Server.UpstreamSelection, "stagger", "stagger", "round-robin", "random", "fastest", "secure"); err != nil {
		return err
	}
	if cfg.Server.UseUpstreamECH, err = normEnum("server.use_upstream_ech", cfg.Server.UseUpstreamECH, "disable", "disable", "try", "strict"); err != nil {
		return err
	}
	if cfg.Server.HostnameECH, err = normEnum("server.hostname_ech", cfg.Server.HostnameECH, "strict", "strict", "loose", "apex", "any"); err != nil {
		return err
	}
	if cfg.Server.DDR.HostnameSource, err = normEnum("server.ddr.hostname_source", cfg.Server.DDR.HostnameSource, "strict", "strict", "tls", "both"); err != nil {
		return err
	}

	for _, h := range cfg.Server.DDR.Hostnames {
		clean := lowerTrimDot(strings.TrimSpace(h))
		if clean == "" || strings.Contains(clean, "*") || net.ParseIP(clean) != nil || !isValidQNAME(clean, dns.TypeA) {
			return fmt.Errorf("server.ddr.hostnames: invalid resolver hostname %q", h)
		}
	}
	for _, s := range cfg.Server.DDR.IPv4 {
		if a, err := netip.ParseAddr(strings.TrimSpace(s)); err != nil || !a.Unmap().Is4() {
			return fmt.Errorf("server.ddr.ipv4: invalid IPv4 address %q", s)
		}
	}
	for _, s := range cfg.Server.DDR.IPv6 {
		if a, err := netip.ParseAddr(strings.TrimSpace(s)); err != nil || !a.Is6() || a.Is4In6() {
			return fmt.Errorf("server.ddr.ipv6: invalid IPv6 address %q", s)
		}
	}

	if cfg.Server.UserAgent == "" {
		cfg.Server.UserAgent = "sdproxy/1.0"
	}
	if cfg.Server.MaxSecureUpstreams < 0 {
		return fmt.Errorf("server.max_secure_upstreams must not be negative")
	}
	if cfg.Server.MaxSecureUpstreams == 0 {
		cfg.Server.MaxSecureUpstreams = 5
	}
	if cfg.Server.DoH3FallbackThreshold < 0 {
		return fmt.Errorf("server.doh3_fallback_threshold must not be negative")
	}
	if err := validateOptionalDuration("server.policy_poll_interval", cfg.Server.PolicyPollInterval, true); err != nil {
		return err
	}
	for _, bs := range cfg.Server.BootstrapServers {
		if err := validateUpstreamURLSyntax("server.bootstrap_servers", bs, true); err != nil {
			return err
		}
	}

	if cfg.Server.ForSale, err = validateOptionalFeatureAction("server.for_sale", cfg.Server.ForSale, true); err != nil {
		return err
	}
	if cfg.Server.Parked, err = validateOptionalFeatureAction("server.parked", cfg.Server.Parked, true); err != nil {
		return err
	}
	if cfg.Server.RFCCompliance.Action, err = validateOptionalFeatureAction("server.rfc_compliance.action", cfg.Server.RFCCompliance.Action, false); err != nil {
		return err
	}
	if len(cfg.Server.RFCCompliance.Checks) > 0 {
		normChecks := make([]string, 0, len(cfg.Server.RFCCompliance.Checks))
		for _, raw := range cfg.Server.RFCCompliance.Checks {
			for _, tok := range strings.Split(raw, ",") {
				c := strings.ToUpper(strings.TrimSpace(tok))
				if c == "" {
					continue
				}
				switch c {
				case "NS", "MX", "SRV", "SOA", "PTR", "CNAME", "ALL", "*":
					normChecks = append(normChecks, c)
				default:
					return fmt.Errorf("server.rfc_compliance.checks: unknown check %q (valid: NS, MX, SRV, SOA, PTR, CNAME, ALL)", tok)
				}
			}
		}
		cfg.Server.RFCCompliance.Checks = normChecks
	}
	if cfg.Server.IDNHomograph.Action, err = validateOptionalFeatureAction("server.idn_homograph.action", cfg.Server.IDNHomograph.Action, true); err != nil {
		return err
	}

	if cfg.Server.DGA.Threshold < 0 || cfg.Server.DGA.Threshold > 100 {
		return fmt.Errorf("server.dga.threshold (%.1f) must be between 0.0 and 100.0", cfg.Server.DGA.Threshold)
	}
	if err := validateToggleSecurityAction("server.dga.action", cfg.Server.DGA.Enabled, &cfg.Server.DGA.Action, "BLOCK"); err != nil {
		return err
	}
	if err := validateToggleSecurityAction("server.exfiltration.action", cfg.Server.Exfiltration.Enabled, &cfg.Server.Exfiltration.Action, "LOG"); err != nil {
		return err
	}
	if cfg.Server.Exfiltration.Enabled {
		if cfg.Server.Exfiltration.MinThresholdBPS <= 0 {
			cfg.Server.Exfiltration.MinThresholdBPS = 1500
		}
		if cfg.Server.Exfiltration.AnomalyMultiplier <= 0 {
			cfg.Server.Exfiltration.AnomalyMultiplier = 3.0
		}
		if cfg.Server.Exfiltration.MaxTrackedIPs <= 0 {
			cfg.Server.Exfiltration.MaxTrackedIPs = 50000
		}
		if cfg.Server.Exfiltration.PenaltyBox.Enabled {
			if cfg.Server.Exfiltration.PenaltyBox.StrikeThreshold <= 0 {
				cfg.Server.Exfiltration.PenaltyBox.StrikeThreshold = 3
			}
			if cfg.Server.Exfiltration.PenaltyBox.BanDurationMin <= 0 {
				cfg.Server.Exfiltration.PenaltyBox.BanDurationMin = 15
			}
		}
	}

	mergeSubdomainLimitConfig(&cfg.Server.SubdomainLimit, cfg.Server.SubdomainLimiter)
	mergeSubdomainLimitConfig(&cfg.Server.SubdomainLimit, cfg.Server.SubnetLimiter)
	mergeSubdomainLimitConfig(&cfg.Server.SubdomainLimit, cfg.Server.SubnetLimit)

	if cfg.Server.SubdomainLimit.Threshold < 0 || cfg.Server.SubdomainLimit.WindowMinutes < 0 || cfg.Server.SubdomainLimit.MaxTrackedApexes < 0 {
		return fmt.Errorf("server.subdomain_limit numeric settings must not be negative")
	}
	if err := validateToggleSecurityAction("server.subdomain_limit.action", cfg.Server.SubdomainLimit.Enabled, &cfg.Server.SubdomainLimit.Action, "BLOCK"); err != nil {
		return err
	}
	if cfg.Server.SubdomainLimit.Enabled {
		if cfg.Server.SubdomainLimit.Threshold <= 0 {
			cfg.Server.SubdomainLimit.Threshold = 100
		}
		if cfg.Server.SubdomainLimit.WindowMinutes <= 0 {
			cfg.Server.SubdomainLimit.WindowMinutes = 60
		}
		if cfg.Server.SubdomainLimit.MaxTrackedApexes <= 0 {
			cfg.Server.SubdomainLimit.MaxTrackedApexes = 10000
		}
	}

	if cfg.Server.ECS.Action, err = normEnum("server.ecs.action", cfg.Server.ECS.Action, "remove", "remove", "add", "pass"); err != nil {
		return err
	}
	if err := validateMaskBounds("server.ecs.ipv4_mask", cfg.Server.ECS.IPv4Mask, 32); err != nil {
		return err
	}
	if err := validateMaskBounds("server.ecs.ipv6_mask", cfg.Server.ECS.IPv6Mask, 128); err != nil {
		return err
	}
	if cfg.Server.ECS.IPv4Mask == 0 {
		cfg.Server.ECS.IPv4Mask = 24
	}
	if cfg.Server.ECS.IPv6Mask == 0 {
		cfg.Server.ECS.IPv6Mask = 56
	}

	if cfg.Server.QnameMinLabels < 0 || cfg.Server.QnameMaxLabels < 0 {
		return fmt.Errorf("server.qname_min_labels and server.qname_max_labels must not be negative")
	}
	if cfg.Server.QnameMinLabels == 0 {
		cfg.Server.QnameMinLabels = 1
	}
	if cfg.Server.QnameMaxLabels == 0 {
		cfg.Server.QnameMaxLabels = 20
	}
	cfg.Server.QnameMaxLabels = min(cfg.Server.QnameMaxLabels, 127)
	cfg.Server.QnameMinLabels = min(cfg.Server.QnameMinLabels, 126)
	if cfg.Server.QnameMinLabels >= cfg.Server.QnameMaxLabels {
		cfg.Server.QnameMaxLabels = cfg.Server.QnameMinLabels + 1
	}

	if cfg.Cache.Enabled {
		if cfg.Cache.Size == 0 {
			cfg.Cache.Size = 5000
		}
		if cfg.Cache.Size < 1 {
			return fmt.Errorf("cache.size must be >= 1 when cache is enabled")
		}
	} else if cfg.Cache.Size < 0 {
		return fmt.Errorf("cache.size must not be negative")
	}

	if cfg.Cache.MinTTL < 0 || cfg.Cache.MaxTTL < 0 || cfg.Cache.NegativeTTL < 0 ||
		cfg.Cache.RcodeTTL < 0 || cfg.Cache.RcodeMinTTL < 0 || cfg.Cache.RcodeMaxTTL < 0 ||
		cfg.Cache.StaleTTL < 0 || cfg.Cache.PrefetchBefore < 0 ||
		cfg.Cache.PrefetchMinHits < 0 || cfg.Cache.SweepIntervalS < 0 {
		return fmt.Errorf("cache TTL, prefetch, and sweep settings must not be negative")
	}
	if cfg.Cache.MaxTTL > 0 && cfg.Cache.MinTTL > cfg.Cache.MaxTTL {
		return fmt.Errorf("cache.min_ttl (%d) cannot exceed cache.max_ttl (%d)", cfg.Cache.MinTTL, cfg.Cache.MaxTTL)
	}
	if cfg.Cache.RcodeMaxTTL > 0 && cfg.Cache.RcodeMinTTL > cfg.Cache.RcodeMaxTTL {
		return fmt.Errorf("cache.rcode_min_ttl (%d) cannot exceed cache.rcode_max_ttl (%d)", cfg.Cache.RcodeMinTTL, cfg.Cache.RcodeMaxTTL)
	}

	if cfg.Cache.Persist {
		if cfg.Cache.PersistFile == "" {
			cfg.Cache.PersistFile = "/var/lib/sdproxy/dns_cache.bin"
		}
		if cfg.Cache.PersistSaveInterval == "" {
			cfg.Cache.PersistSaveInterval = "5m"
		}
		if err := validateOptionalDuration("cache.persist_save_interval", cfg.Cache.PersistSaveInterval, true); err != nil {
			return err
		}
	}

	if cfg.Identity.PollInterval < 0 {
		return fmt.Errorf("identity.poll_interval (%d) must not be negative", cfg.Identity.PollInterval)
	}
	if err := validateOptionalDuration("identity.asn_poll_interval", cfg.Identity.ASNPollInterval, true); err != nil {
		return err
	}

	if cfg.Cache.CacheLocalIdentity && !quietInit {
		st := cfg.Server.SyntheticTTL
		if st == 0 {
			st = 60
		}
		if pi := cfg.Identity.PollInterval; pi > 0 && st > pi {
			log.Printf("[WARN] cache_local_identity: synthetic_ttl (%ds) > identity.poll_interval (%ds) — stale local addresses may be served; lower synthetic_ttl or raise poll_interval\n", st, pi)
		}
	}

	if cfg.Cache.AnswerSort, err = normEnum("cache.answer_sort", cfg.Cache.AnswerSort, "none", "none", "round-robin", "random", "ip-sort", "proximity"); err != nil {
		return err
	}

	if cfg.Parental.ForcedTTL < 0 || cfg.Parental.BlockTTL < 0 || cfg.Parental.TickerInterval < 0 ||
		cfg.Parental.ParentConsolidationThreshold < 0 || cfg.Parental.ConsolidationHomogeneityPct < 0 || cfg.Parental.ConsolidationHomogeneityPct > 100 {
		return fmt.Errorf("parental TTL, ticker, and consolidation bounds are out of valid range")
	}
	if err := validateOptionalDuration("parental.default_idle_pause", cfg.Parental.DefaultIdlePause, false); err != nil {
		return err
	}
	if err := validateOptionalDuration("parental.default_session_window", cfg.Parental.DefaultSessionWindow, false); err != nil {
		return err
	}

	if len(cfg.Parental.Categories) > 0 {
		normCats := make(map[string]CategoryConfig, len(cfg.Parental.Categories))
		for k, cat := range cfg.Parental.Categories {
			kLower := strings.ToLower(strings.TrimSpace(k))
			if err := validateOptionalDuration("parental.categories."+kLower+".idle_pause", cat.IdlePause, false); err != nil {
				return err
			}
			if err := validateOptionalDuration("parental.categories."+kLower+".session_window", cat.SessionWindow, false); err != nil {
				return err
			}
			normCats[kLower] = cat
		}
		cfg.Parental.Categories = normCats
	}

	normUpstreams := make(map[string]UpstreamGroupConfig, len(cfg.Upstreams))
	for k, u := range cfg.Upstreams {
		kLower := strings.ToLower(strings.TrimSpace(k))
		prefix := "upstreams." + kLower
		if u.Strategy, err = normEnum(prefix+".strategy", u.Strategy, "", "stagger", "round-robin", "random", "fastest", "secure"); err != nil {
			return err
		}
		if u.Preference, err = normEnum(prefix+".preference", u.Preference, "", "fastest", "ordered", "consolidate"); err != nil {
			return err
		}
		if u.Mode, err = normEnum(prefix+".mode", u.Mode, "", "loose", "strict"); err != nil {
			return err
		}
		if u.ECS.Action, err = normEnum(prefix+".ecs.action", u.ECS.Action, "", "remove", "add", "pass"); err != nil {
			return err
		}
		if err := validateMaskBounds(prefix+".ecs.ipv4_mask", u.ECS.IPv4Mask, 32); err != nil {
			return err
		}
		if err := validateMaskBounds(prefix+".ecs.ipv6_mask", u.ECS.IPv6Mask, 128); err != nil {
			return err
		}
		if u.DoH3FallbackThreshold != nil && *u.DoH3FallbackThreshold < 0 {
			return fmt.Errorf("%s.doh3_fallback_threshold must not be negative", prefix)
		}
		for _, srv := range u.Servers {
			if err := validateUpstreamURLSyntax(prefix, srv, false); err != nil {
				return err
			}
		}
		normUpstreams[kLower] = u
	}
	cfg.Upstreams = normUpstreams

	checkUpstreamRef := func(field, upName string) error {
		if upName == "" || (len(cfg.Upstreams) == 0 && upName == "default") {
			return nil
		}
		if _, exists := cfg.Upstreams[upName]; !exists {
			return fmt.Errorf("%s references unknown upstream group %q", field, upName)
		}
		return nil
	}

	normGroups := make(map[string]GroupConfig, len(cfg.Groups))
	for k, g := range cfg.Groups {
		kLower := strings.ToLower(strings.TrimSpace(k))
		prefix := "groups." + kLower
		if g.BlockTTL < 0 {
			return fmt.Errorf("%s.block_ttl must not be negative", prefix)
		}
		if g.BudgetTracking, err = normEnum(prefix+".budget_tracking", g.BudgetTracking, "", "group", "device"); err != nil {
			return err
		}
		if g.Upstream != "" {
			g.Upstream = strings.ToLower(strings.TrimSpace(g.Upstream))
			if err := checkUpstreamRef(prefix+".upstream", g.Upstream); err != nil {
				return err
			}
		}
		for _, sched := range g.Schedule {
			if err := validateScheduleSpec(kLower, sched); err != nil {
				return err
			}
		}
		if len(g.Budget) > 0 {
			normBudget := make(map[string]string, len(g.Budget))
			for bk, bv := range g.Budget {
				bkLower := strings.ToLower(strings.TrimSpace(bk))
				if bkLower != "total" {
					if _, catOK := cfg.Parental.Categories[bkLower]; !catOK {
						return fmt.Errorf("%s.budget references unknown parental category %q", prefix, bkLower)
					}
				}
				if err := validateBudgetValue(kLower, bkLower, bv); err != nil {
					return err
				}
				normBudget[bkLower] = bv
			}
			g.Budget = normBudget
		}
		normGroups[kLower] = g
	}
	cfg.Groups = normGroups

	for _, u := range cfg.Upstreams {
		effStrat := u.Strategy
		if effStrat == "" {
			effStrat = cfg.Server.UpstreamSelection
		}
		if effStrat == "secure" && u.Preference == "consolidate" {
			if !cfg.Server.FlattenCNAME {
				cfg.Server.FlattenCNAME = true
				autoEnabledFlattenCNAME = true
			}
			break
		}
	}

	normRouteMap := func(field string, src map[string]RouteConfig) (map[string]RouteConfig, error) {
		out := make(map[string]RouteConfig, len(src))
		for k, r := range src {
			if field == "routes" {
				hasKey := false
				for _, tok := range strings.Split(k, ",") {
					tok = strings.TrimSpace(tok)
					if tok == "" {
						continue
					}
					if classifyRouteKey(tok) == rkInvalid {
						return nil, fmt.Errorf("%s: invalid route key %q", field, tok)
					}
					hasKey = true
				}
				if !hasKey {
					return nil, fmt.Errorf("%s: empty route key %q", field, k)
				}
			}
			if r.Rcode != "" {
				if err := validatePolicyActionStr(field+"["+k+"].rcode", r.Rcode); err != nil {
					return nil, err
				}
			}
			if r.Group != "" {
				r.Group = strings.ToLower(strings.TrimSpace(r.Group))
				if _, ok := cfg.Groups[r.Group]; !ok {
					return nil, fmt.Errorf("%s[%q].group references unknown group %q", field, k, r.Group)
				}
			}
			if r.Upstream != "" {
				r.Upstream = strings.ToLower(strings.TrimSpace(r.Upstream))
				if err := checkUpstreamRef(field+"["+k+"].upstream", r.Upstream); err != nil {
					return nil, err
				}
			}
			out[k] = r
		}
		return out, nil
	}

	if cfg.Routes, err = normRouteMap("routes", cfg.Routes); err != nil {
		return err
	}
	if cfg.RoutesFiles, err = normRouteMap("routes_files", cfg.RoutesFiles); err != nil {
		return err
	}

	normDomainRouteMap := func(field string, src map[string]DomainRouteConfig) (map[string]DomainRouteConfig, error) {
		out := make(map[string]DomainRouteConfig, len(src))
		for k, dr := range src {
			dr.Upstream = strings.ToLower(strings.TrimSpace(dr.Upstream))
			if dr.Upstream == "" {
				return nil, fmt.Errorf("%s[%q]: upstream cannot be empty", field, k)
			}
			if err := checkUpstreamRef(field+"["+k+"].upstream", dr.Upstream); err != nil {
				return nil, err
			}
			out[k] = dr
		}
		return out, nil
	}

	if cfg.DomainRoutes, err = normDomainRouteMap("domain_routes", cfg.DomainRoutes); err != nil {
		return err
	}
	if cfg.DomainRoutesFiles, err = normDomainRouteMap("domain_routes_files", cfg.DomainRoutesFiles); err != nil {
		return err
	}

	if err := validateRRMap("rrs", cfg.RRs); err != nil {
		return err
	}
	for grpName, grpCfg := range cfg.Groups {
		if err := validateRRMap("groups."+grpName+".rrs", grpCfg.RRs); err != nil {
			return err
		}
	}

	for rawKey, act := range cfg.RtypePolicy {
		if err := validatePolicyActionStr("rtype_policy["+rawKey+"]", act); err != nil {
			return err
		}
		if err := validateRtypeKey("rtype_policy", rawKey); err != nil {
			return err
		}
	}
	for filePath, act := range cfg.RtypePolicyFiles {
		if err := validatePolicyActionStr("rtype_policy_files["+filePath+"]", act); err != nil {
			return err
		}
		if lines, fErr := readConfigListFile(filePath); fErr == nil {
			for _, line := range lines {
				if err := validateRtypeKey("rtype_policy_files ("+filePath+")", line); err != nil {
					return err
				}
			}
		}
	}

	for rawKey, act := range cfg.DomainPolicy {
		if err := validatePolicyActionStr("domain_policy["+rawKey+"]", act); err != nil {
			return err
		}
		if err := validateDomainPolicyKey("domain_policy", rawKey); err != nil {
			return err
		}
	}
	for filePath, act := range cfg.DomainPolicyFiles {
		if err := validatePolicyActionStr("domain_policy_files["+filePath+"]", act); err != nil {
			return err
		}
		if lines, fErr := readConfigListFile(filePath); fErr == nil {
			for _, line := range lines {
				if err := validateDomainPolicyKey("domain_policy_files ("+filePath+")", line); err != nil {
					return err
				}
			}
		}
	}
	for urlStr, act := range cfg.DomainPolicyURLs {
		if !isSourceURL(strings.TrimSpace(urlStr)) {
			return fmt.Errorf("domain_policy_urls: %q must start with http:// or https://", urlStr)
		}
		if err := validatePolicyActionStr("domain_policy_urls["+urlStr+"]", act); err != nil {
			return err
		}
	}

	if cfg.WebUI.Enabled && cfg.WebUI.Password == "" {
		return fmt.Errorf("webui.password must not be empty when webui.enabled is true")
	}
	if err := validateOptionalDuration("webui.history_save_interval", cfg.WebUI.HistorySaveInterval, true); err != nil {
		return err
	}
	if cfg.WebUI.LoginRatelimit.MaxAttempts < 0 || cfg.WebUI.LoginRatelimit.LockoutMinutes < 0 ||
		cfg.WebUI.StatsRefreshSec < 0 || cfg.WebUI.StatsTopN < 0 || cfg.WebUI.HistoryRetentionHours < 0 {
		return fmt.Errorf("webui numeric settings must not be negative")
	}
	if cfg.WebUI.LoginRatelimit.Enabled {
		if cfg.WebUI.LoginRatelimit.MaxAttempts == 0 {
			cfg.WebUI.LoginRatelimit.MaxAttempts = 5
		}
		if cfg.WebUI.LoginRatelimit.LockoutMinutes == 0 {
			cfg.WebUI.LoginRatelimit.LockoutMinutes = 15
		}
	}

	return nil
}
