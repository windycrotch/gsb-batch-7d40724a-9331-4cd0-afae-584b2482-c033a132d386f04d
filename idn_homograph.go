/*
File:    idn_homograph.go
Version: 1.12.0
Last Updated: 30-Nov-2026 13:30 CET
Description:
  IDN Homograph, Punycode/ACE, Mixed-Script, and Confusable Skeleton detection
  engine for sdproxy.

Changes:
  1.12.0 - [OPTIMIZE/DEDUP] Wired `inDomainSet` in `isIDNExempt`, `boolOr` in
           `InitIDNHomograph`, and `slices.Contains` in `isAllowedSLD`.
  1.11.0 - [OPTIMIZE/DEDUP] Unified `InitIDNHomograph`, `applyIDNHomographVerdict`,
           and `enforceIDNHomographCheck` onto shared `queryCtx` helpers.
  1.10.0 - [SECURITY/FIX] Closed forged-ASCII Punycode bypass via `decodeStrictPunycode`
           and validated Punycode/mixed-script across all labels.
  1.9.0  - [SECURITY/FIX] Removed blanket `isCanonicalApex` exemption on non-SLD labels.
  1.8.1  - [FIX] Restored rune literal `'ģ'` and exempted canonical brand SLDs.
  1.8.0  - [SECURITY/FIX] Tightened non-SLD subdomain label checks.
  1.7.0  - [SECURITY/FIX] Tracked canonical and unhyphenated SLD variants in `allowedSLDs`.
  1.6.0  - [SECURITY/FIX] Removed unhyphenated-SLD insertion from `idnProtectedSLDs`.
  1.5.0  - [SECURITY/FIX] Indexed hyphenated and unhyphenated brand SLD forms.
  1.4.0  - [SECURITY/FIX] Separated `idnProtectedDomains` from `idnProtectedSLDs`.
*/

package main

import (
	"log"
	"slices"
	"strings"
	"unicode"

	"golang.org/x/net/idna"
)

type scriptMask uint16

const (
	scriptNone       scriptMask = 0
	scriptLatin      scriptMask = 1 << 0
	scriptCyrillic   scriptMask = 1 << 1
	scriptGreek      scriptMask = 1 << 2
	scriptArabic     scriptMask = 1 << 3
	scriptHebrew     scriptMask = 1 << 4
	scriptHan        scriptMask = 1 << 5
	scriptHiragana   scriptMask = 1 << 6
	scriptKatakana   scriptMask = 1 << 7
	scriptHangul     scriptMask = 1 << 8
	scriptDevanagari scriptMask = 1 << 9
	scriptThai       scriptMask = 1 << 10
	scriptArmenian   scriptMask = 1 << 11
	scriptGeorgian   scriptMask = 1 << 12
	scriptOther      scriptMask = 1 << 15

	scriptJapaneseMask = scriptHan | scriptHiragana | scriptKatakana
	scriptKoreanMask   = scriptHan | scriptHangul
)

type protectedBrand struct {
	canonicalSLD    string
	unhyphenatedSLD string
	canonicalDomain string
	allowedSLDs     []string
}

func (b protectedBrand) isAllowedSLD(s string) bool {
	return s == b.canonicalSLD || s == b.unhyphenatedSLD || slices.Contains(b.allowedSLDs, s)
}

var (
	idnAction          string
	idnActionCode      int
	idnBlockAll        bool
	idnMixedScript     bool
	idnASCIILookalikes bool

	idnProtectedSkeletons = make(map[string]protectedBrand)
	idnProtectedDomains   = make(map[string]bool)
	idnProtectedSLDs      = make(map[string]string)
	idnExemptDomains      = make(map[string]bool)
)

var defaultProtectedDomains = []string{
	"abnamro.nl", "adyen.com", "americanexpress.com", "asn.nl", "bankofamerica.com",
	"barclays.co.uk", "barclays.com", "bnpparibas.com", "bunq.com", "capitalone.com",
	"chase.com", "citibank.com", "citi.com", "commerzbank.de", "credit-agricole.fr",
	"deutsche-bank.de", "discover.com", "fidelity.com", "hsbc.co.uk", "hsbc.com",
	"ing.com", "ing.nl", "intesa.it", "jpmorgan.com", "klarna.com",
	"knab.nl", "lloydsbank.com", "mastercard.com", "monzo.com", "morganstanley.com",
	"n26.com", "natwest.com", "paypal.com", "rabobank.nl", "revolut.com",
	"royalbank.com", "santander.com", "schwab.com", "snsbank.nl", "societegenerale.fr",
	"sparkasse.de", "stripe.com", "triodos.nl", "ubs.com", "unicredit.eu",
	"vanguard.com", "venmo.com", "visa.com", "wellsfargo.com", "wise.com",
	"binance.com", "bitfinex.com", "bitstamp.net", "blockchain.com", "bybit.com",
	"coinbase.com", "coingecko.com", "coinmarketcap.com", "crypto.com", "etherscan.io",
	"gemini.com", "kraken.com", "kucoin.com", "ledger.com", "metamask.io",
	"okx.com", "opensea.io", "phantom.app", "trezor.io", "trustwallet.com", "uniswap.org",
	"1password.com", "auth0.com", "bitwarden.com", "box.com", "cisco.com",
	"crowdstrike.com", "dashlane.com", "digitalocean.com", "discord.com", "docusign.com",
	"duo.com", "fortinet.com", "gitlab.com", "gmx.com", "gmx.de",
	"godaddy.com", "hetzner.com", "keepersecurity.com", "lastpass.com", "linode.com",
	"mailchimp.com", "namecheap.com", "nordpass.com", "nordvpn.com", "notion.so",
	"okta.com", "onedrive.com", "outlook.com", "ovh.com", "paloaltonetworks.com",
	"postnl.nl", "proton.me", "protonmail.com", "sendgrid.com", "shopify.com",
	"signal.org", "snowflake.com", "squarespace.com", "teamviewer.com", "twilio.com",
	"vercel.com", "vultr.com", "web.de", "webflow.com", "zendesk.com", "zoho.com",
	"belastingdienst.nl", "digid.nl", "gov.uk", "irs.gov", "mijnoverheid.nl",
	"overheid.nl", "rijksoverheid.nl", "usps.com",
}

var confusableRuneMap = map[rune]string{
	'а': "a", 'А': "a", 'ă': "a", 'Ă': "a", 'ä': "a", 'Ä': "a", 'á': "a", 'Á': "a",
	'à': "a", 'À': "a", 'â': "a", 'Â': "a", 'ã': "a", 'Ã': "a", 'å': "a", 'Å': "a",
	'ā': "a", 'Ā': "a", 'ą': "a", 'Ą': "a", 'ɑ': "a", 'α': "a", 'Α': "a",
	'ạ': "a", 'ả': "a", 'ấ': "a", 'ầ': "a", 'ẩ': "a", 'ẫ': "a", 'ậ': "a",
	'ắ': "a", 'ằ': "a", 'ẳ': "a", 'ẵ': "a", 'ặ': "a",
	'б': "b", 'Б': "b", 'в': "b", 'В': "b", 'β': "b", 'Β': "b", 'Ь': "b", 'ь': "b",
	'Ъ': "b", 'ъ': "b", 'ɓ': "b", 'ß': "ss",
	'с': "c", 'С': "c", 'ϲ': "c", 'Ϲ': "c", 'ç': "c", 'Ç': "c", 'ć': "c", 'Ć': "c",
	'č': "c", 'Č': "c", 'ĉ': "c", 'Ĉ': "c", 'ċ': "c", 'Ċ': "c",
	'ԁ': "d", 'Ԁ': "d", 'ď': "d", 'Ď': "d", 'đ': "d", 'Đ': "d", 'ð': "d", 'Ð': "d", 'ḍ': "d",
	'е': "e", 'Е': "e", 'ё': "e", 'Ё': "e", 'є': "e", 'Є': "e", 'ҽ': "e", 'Ҽ': "e",
	'é': "e", 'É': "e", 'è': "e", 'È': "e", 'ê': "e", 'Ê': "e", 'ë': "e", 'Ë': "e",
	'ē': "e", 'Ē': "e", 'ĕ': "e", 'Ĕ': "e", 'ė': "e", 'Ė': "e", 'ę': "e", 'Ę': "e",
	'ě': "e", 'Ě': "e", 'ε': "e", 'Ε': "e",
	'ẹ': "e", 'ẻ': "e", 'ẽ': "e", 'ế': "e", 'ề': "e", 'ể': "e", 'ễ': "e", 'ệ': "e",
	'ғ': "f", 'Ғ': "f", 'ƒ': "f",
	'ɡ': "g", 'ǵ': "g", 'ğ': "g", 'Ğ': "g", 'ġ': "g", 'Ġ': "g", 'ģ': "g", 'Ģ': "g", 'ĝ': "g", 'Ĝ': "g",
	'һ': "h", 'Һ': "h", 'н': "h", 'Н': "h", 'η': "n", 'Η': "h", 'ĥ': "h", 'Ĥ': "h", 'ħ': "h", 'Ħ': "h",
	'і': "l", 'І': "l", 'ї': "l", 'Ї': "l", 'ӏ': "l", 'Ӏ': "l", 'ι': "l", 'Ι': "l",
	'í': "l", 'Í': "l", 'ì': "l", 'Ì': "l", 'î': "l", 'Î': "l", 'ï': "l", 'Ï': "l",
	'ī': "l", 'Ī': "l", 'ĭ': "l", 'Ĭ': "l", 'į': "l", 'Į': "l", 'ı': "l", 'İ': "l",
	'ị': "l", 'ỉ': "l", 'ĩ': "l",
	'ј': "j", 'Ј': "j", 'ĵ': "j", 'Ĵ': "j",
	'к': "k", 'К': "k", 'κ': "k", 'Κ': "k", 'ķ': "k", 'Ķ': "k", 'ĸ': "k", 'ќ': "k", 'Ќ': "k",
	'ⅼ': "l", 'Ⅼ': "l", 'ĺ': "l", 'Ĺ': "l", 'ļ': "l", 'Ļ': "l", 'ľ': "l", 'Ľ': "l", 'ł': "l", 'Ł': "l",
	'м': "m", 'М': "m", 'μ': "m", 'Μ': "m",
	'п': "n", 'ń': "n", 'Ń': "n", 'ņ': "n", 'Ņ': "n", 'ň': "n", 'Ň': "n", 'ñ': "n", 'Ñ': "n", 'Ν': "n",
	'о': "o", 'О': "o", 'ӧ': "o", 'Ӧ': "o", 'ө': "o", 'Ө': "o", 'ο': "o", 'Ο': "o",
	'ω': "w", 'Ω': "o", 'ó': "o", 'Ó': "o", 'ò': "o", 'Ò': "o", 'ô': "o", 'Ô': "o",
	'ö': "o", 'Ö': "o", 'õ': "o", 'Õ': "o", 'ø': "o", 'Ø': "o", 'ō': "o", 'Ō': "o",
	'ŏ': "o", 'Ŏ': "o", 'ő': "o", 'Ő': "o",
	'ọ': "o", 'ỏ': "o", 'ố': "o", 'ồ': "o", 'ổ': "o", 'ỗ': "o", 'ộ': "o",
	'ớ': "o", 'ờ': "o", 'ở': "o", 'ỡ': "o", 'ợ': "o", 'ơ': "o",
	'р': "p", 'Р': "p", 'ρ': "p", 'Ρ': "p",
	'ԛ': "q", 'Ԛ': "q",
	'ŕ': "r", 'Ŕ': "r", 'ŗ': "r", 'Ŗ': "r", 'ř': "r", 'Ř': "r", 'г': "r",
	'ѕ': "s", 'Ѕ': "s", 'ś': "s", 'Ś': "s", 'ŝ': "s", 'Ŝ': "s", 'ş': "s", 'Ş': "s",
	'š': "s", 'Š': "s", 'ș': "s", 'Ș': "s",
	'т': "t", 'Т': "t", 'τ': "t", 'Τ': "t", 'ţ': "t", 'Ţ': "t", 'ť': "t", 'Ť': "t",
	'ŧ': "t", 'Ŧ': "t", 'ț': "t", 'Ț': "t",
	'υ': "u", 'Υ': "y", 'ц': "u", 'ú': "u", 'Ú': "u", 'ù': "u", 'Ù': "u", 'û': "u", 'Û': "u",
	'ü': "u", 'Ü': "u", 'ũ': "u", 'Ũ': "u", 'ū': "u", 'Ū': "u", 'ŭ': "u", 'Ŭ': "u",
	'ů': "u", 'Ů': "u", 'ű': "u", 'Ű': "u", 'ų': "u", 'Ų': "u",
	'ụ': "u", 'ủ': "u", 'ứ': "u", 'ừ': "u", 'ử': "u", 'ữ': "u", 'ự': "u", 'ư': "u",
	'ѵ': "v", 'Ѵ': "v", 'ν': "v",
	'ԝ': "w", 'Ԝ': "w", 'ŵ': "w", 'Ŵ': "w", 'ш': "w", 'Ш': "w", 'щ': "w", 'Щ': "w",
	'х': "x", 'Х': "x", 'χ': "x", 'Χ': "x",
	'у': "y", 'У': "y", 'ү': "y", 'Ү': "y", 'ý': "y", 'Ý': "y", 'ÿ': "y", 'Ÿ': "y",
	'ŷ': "y", 'Ŷ': "y", 'γ': "y",
	'ź': "z", 'Ź': "z", 'ż': "z", 'Ż': "z", 'ž': "z", 'Ž': "z", 'ζ': "z", 'Ζ': "z",
}

func decodeStrictPunycode(label string) (string, bool) {
	if len(label) <= 4 || !strings.HasPrefix(label, "xn--") {
		return "", false
	}
	uLabel, err := idna.ToUnicode(label)
	if err != nil || uLabel == "" || uLabel == label {
		return "", false
	}
	hasNonASCII := false
	for _, r := range uLabel {
		if r > 0x7F {
			hasNonASCII = true
			break
		}
	}
	if !hasNonASCII {
		return "", false
	}
	decoded := strings.ToLower(uLabel)
	reEnc, err := idna.ToASCII(decoded)
	if err != nil || !strings.EqualFold(reEnc, label) {
		return "", false
	}
	return decoded, true
}

func InitIDNHomograph() {
	var ok bool
	ok, idnAction, idnActionCode = parseFeatureAction(cfg.Server.IDNHomograph.Action, "IDN-HOMOGRAPH", "server.idn_homograph.action", true)
	if !ok {
		hasIDNHomograph = false
		return
	}

	idnBlockAll = cfg.Server.IDNHomograph.BlockAllIDN
	idnMixedScript = boolOr(cfg.Server.IDNHomograph.MixedScript, true)
	idnASCIILookalikes = boolOr(cfg.Server.IDNHomograph.ASCIILookalikes, true)

	buildProtectedBrandTables(cfg.Server.IDNHomograph.Protect, cfg.Server.IDNHomograph.Exempt)
	hasIDNHomograph = true

	if logSystem {
		log.Printf("[IDN-HOMOGRAPH] Active (Action: %s, BlockAllIDN: %v, MixedScript: %v, ASCIILookalikes: %v, ProtectedSkeletons: %d, UserProtected: %d, Exempt: %d)",
			idnAction, idnBlockAll, idnMixedScript, idnASCIILookalikes,
			len(idnProtectedSkeletons), len(cfg.Server.IDNHomograph.Protect), len(idnExemptDomains))
	}
}

func runeScript(r rune) scriptMask {
	if r <= 0x7F {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') {
			return scriptLatin
		}
		return scriptNone
	}
	switch {
	case unicode.Is(unicode.Latin, r):
		return scriptLatin
	case unicode.Is(unicode.Cyrillic, r):
		return scriptCyrillic
	case unicode.Is(unicode.Greek, r):
		return scriptGreek
	case unicode.Is(unicode.Arabic, r):
		return scriptArabic
	case unicode.Is(unicode.Hebrew, r):
		return scriptHebrew
	case unicode.Is(unicode.Han, r):
		return scriptHan
	case unicode.Is(unicode.Hiragana, r):
		return scriptHiragana
	case unicode.Is(unicode.Katakana, r):
		return scriptKatakana
	case unicode.Is(unicode.Hangul, r):
		return scriptHangul
	case unicode.Is(unicode.Devanagari, r):
		return scriptDevanagari
	case unicode.Is(unicode.Thai, r):
		return scriptThai
	case unicode.Is(unicode.Armenian, r):
		return scriptArmenian
	case unicode.Is(unicode.Georgian, r):
		return scriptGeorgian
	case unicode.Is(unicode.Mn, r), unicode.Is(unicode.Mc, r), unicode.Is(unicode.Me, r):
		return scriptOther
	default:
		if unicode.IsLetter(r) {
			return scriptOther
		}
		return scriptNone
	}
}

func isMixedScriptMask(m scriptMask) bool {
	if m == scriptNone {
		return false
	}
	if m&scriptOther != 0 {
		return true
	}
	return !(m&(m-1) == 0 || m&^scriptJapaneseMask == 0 || m&^scriptKoreanMask == 0)
}

func computeConfusableSkeleton(label string) string {
	if label == "" {
		return ""
	}
	var sb strings.Builder
	sb.Grow(len(label))

	for _, r := range label {
		if r == '-' {
			continue
		}
		if r >= 0xFF01 && r <= 0xFF5E {
			r -= 0xFEE0
		}
		if r <= 0x7F {
			if r >= 'A' && r <= 'Z' {
				r += 32
			}
			switch r {
			case '0':
				sb.WriteByte('o')
			case '1', 'i', 'l':
				sb.WriteByte('l')
			default:
				sb.WriteByte(byte(r))
			}
			continue
		}
		if mapped, ok := confusableRuneMap[r]; ok {
			sb.WriteString(mapped)
			continue
		}
		lr := unicode.ToLower(r)
		if mapped, ok := confusableRuneMap[lr]; ok {
			sb.WriteString(mapped)
			continue
		}
		sb.WriteRune(lr)
	}

	s := sb.String()
	if strings.Contains(s, "rn") || strings.Contains(s, "vv") || strings.Contains(s, "cl") {
		s = strings.ReplaceAll(s, "rn", "m")
		s = strings.ReplaceAll(s, "vv", "w")
		s = strings.ReplaceAll(s, "cl", "d")
	}
	return s
}

func registerProtectedDomain(raw string, skeletons map[string]protectedBrand, domains map[string]bool, slds map[string]string) {
	for _, part := range strings.Split(raw, ",") {
		clean := strings.TrimPrefix(lowerTrimDot(strings.TrimSpace(part)), "*.")
		if clean == "" {
			continue
		}

		apex, eTLD := extractETLDPlusOne(clean)
		if apex == "" {
			apex = clean
		}

		sld := apex
		if eTLD != "" && len(apex) > len(eTLD)+1 && strings.HasSuffix(apex, "."+eTLD) {
			sld = apex[:len(apex)-len(eTLD)-1]
		} else if dot := strings.IndexByte(apex, '.'); dot > 0 {
			sld = apex[:dot]
		}

		if strings.HasPrefix(sld, "xn--") {
			if dec, ok := decodeStrictPunycode(sld); ok {
				sld = dec
			}
		}
		if len(sld) < 4 {
			continue
		}

		domains[clean] = true
		domains[apex] = true
		if _, exists := slds[sld]; !exists {
			slds[sld] = apex
		}

		unhyphenated := strings.ReplaceAll(sld, "-", "")
		skel := computeConfusableSkeleton(sld)
		if skel == "" {
			continue
		}
		if existing, exists := skeletons[skel]; !exists {
			allowed := []string{sld}
			if unhyphenated != sld {
				allowed = append(allowed, unhyphenated)
			}
			skeletons[skel] = protectedBrand{
				canonicalSLD:    sld,
				unhyphenatedSLD: unhyphenated,
				canonicalDomain: apex,
				allowedSLDs:     allowed,
			}
		} else {
			if !existing.isAllowedSLD(sld) {
				existing.allowedSLDs = append(existing.allowedSLDs, sld)
			}
			if unhyphenated != sld && !existing.isAllowedSLD(unhyphenated) {
				existing.allowedSLDs = append(existing.allowedSLDs, unhyphenated)
			}
			if strings.Contains(existing.canonicalSLD, "-") && !strings.Contains(sld, "-") {
				existing.canonicalSLD = sld
				existing.unhyphenatedSLD = unhyphenated
				existing.canonicalDomain = apex
			}
			skeletons[skel] = existing
		}
	}
}

func buildProtectedBrandTables(userDomains, exemptList []string) {
	skeletons := make(map[string]protectedBrand, 512)
	domains := make(map[string]bool, 512)
	slds := make(map[string]string, 512)
	exempt := make(map[string]bool, len(exemptList))

	for _, ex := range exemptList {
		for _, tok := range strings.Split(ex, ",") {
			if c := strings.TrimPrefix(lowerTrimDot(strings.TrimSpace(tok)), "*."); c != "" {
				exempt[c] = true
			}
		}
	}

	for _, d := range userDomains {
		registerProtectedDomain(d, skeletons, domains, slds)
	}
	for d := range vendorMap {
		registerProtectedDomain(d, skeletons, domains, slds)
	}
	for _, d := range dgaSafeDomains {
		registerProtectedDomain(d, skeletons, domains, slds)
	}
	for _, d := range defaultProtectedDomains {
		registerProtectedDomain(d, skeletons, domains, slds)
	}

	idnProtectedSkeletons = skeletons
	idnProtectedDomains = domains
	idnProtectedSLDs = slds
	idnExemptDomains = exempt
}

func isIDNExempt(qname string) bool {
	return inDomainSet(qname, idnExemptDomains)
}

func hasIDNOrNonASCII(qname string) (hasPunycode, hasNonASCII bool) {
	n := len(qname)
	labelStart := true
	for i := 0; i < n; i++ {
		c := qname[i]
		if c >= 0x80 {
			hasNonASCII = true
		}
		if labelStart {
			if i+4 <= n && (c|0x20) == 'x' && (qname[i+1]|0x20) == 'n' && qname[i+2] == '-' && qname[i+3] == '-' {
				hasPunycode = true
			}
			labelStart = false
		}
		if c == '.' {
			labelStart = true
		}
	}
	return
}

func AnalyzeIDNHomograph(qname string) (bool, string) {
	if !hasIDNHomograph || qname == "" ||
		strings.HasSuffix(qname, ".arpa") || strings.HasSuffix(qname, ".local") || strings.HasSuffix(qname, ".localhost") ||
		(ddrHostnames != nil && ddrHostnames[qname]) || isIDNExempt(qname) {
		return false, ""
	}

	hasPunycode, hasNonASCII := hasIDNOrNonASCII(qname)
	isIDN := hasPunycode || hasNonASCII
	if !isIDN && !idnASCIILookalikes {
		return false, ""
	}
	if isIDN && idnBlockAll {
		if hasPunycode {
			return true, "IDN Blocked (Punycode/ACE: " + qname + ")"
		}
		return true, "IDN Blocked (Non-ASCII: " + qname + ")"
	}

	apex, eTLD := extractETLDPlusOne(qname)
	isCanonicalApex := (apex != "" && idnProtectedDomains[apex]) || idnProtectedDomains[qname]
	if !isCanonicalApex && apex != "" && eTLD != "" && len(apex) > len(eTLD)+1 && strings.HasSuffix(apex, "."+eTLD) {
		if idnProtectedSLDs[apex[:len(apex)-len(eTLD)-1]] != "" {
			isCanonicalApex = true
		}
	}

	scanEnd := len(qname)
	if eTLD != "" && len(qname) > len(eTLD)+1 && strings.HasSuffix(qname, "."+eTLD) {
		scanEnd = len(qname) - len(eTLD) - 1
	} else if apex == eTLD {
		scanEnd = 0
	}

	for pos := 0; pos < len(qname); {
		var label string
		var nextPos int
		if dot := strings.IndexByte(qname[pos:], '.'); dot >= 0 {
			label = qname[pos : pos+dot]
			nextPos = pos + dot + 1
		} else {
			label = qname[pos:]
			nextPos = len(qname)
		}

		inETLD := pos >= scanEnd
		isSLD := !inETLD && (pos+len(label) == scanEnd)
		pos = nextPos
		if label == "" {
			continue
		}

		isLabelACE := len(label) >= 4 && strings.HasPrefix(label, "xn--")
		hasLabelNonASCII := false
		for i := 0; i < len(label); i++ {
			if label[i] >= 0x80 {
				hasLabelNonASCII = true
				break
			}
		}

		if isLabelACE || hasLabelNonASCII {
			decoded := label
			if isLabelACE {
				if len(label) == 4 {
					return true, "IDN Malformed Empty Punycode (" + label + ")"
				}
				uLabel, ok := decodeStrictPunycode(label)
				if !ok {
					return true, "IDN Malformed Punycode (" + label + ")"
				}
				decoded = uLabel
			}

			var mask scriptMask
			for _, r := range decoded {
				mask |= runeScript(r)
			}
			if idnMixedScript && isMixedScriptMask(mask) {
				return true, "IDN Mixed-Script Attack (" + label + " -> " + decoded + ")"
			}
			if !inETLD {
				if brand, ok := idnProtectedSkeletons[computeConfusableSkeleton(decoded)]; ok && !brand.isAllowedSLD(decoded) {
					return true, "IDN Homograph Impersonation (" + label + " [" + decoded + "] impersonates " + brand.canonicalDomain + ")"
				}
			}
		} else if !inETLD && idnASCIILookalikes && len(label) >= 4 {
			if isSLD && (isCanonicalApex || idnProtectedSLDs[label] != "") {
				continue
			}
			if brand, ok := idnProtectedSkeletons[computeConfusableSkeleton(label)]; ok && !brand.isAllowedSLD(label) {
				if !isSLD || idnProtectedSLDs[label] == "" {
					return true, "Homograph Lookalike Impersonation (" + label + " in " + qname + " impersonates " + brand.canonicalDomain + ")"
				}
			}
		}
	}

	if apex == "" || apex == eTLD || isCanonicalApex {
		return false, ""
	}

	sld := apex
	if eTLD != "" && len(apex) > len(eTLD)+1 && strings.HasSuffix(apex, "."+eTLD) {
		sld = apex[:len(apex)-len(eTLD)-1]
	}
	if sld == "" || idnProtectedSLDs[sld] != "" {
		return false, ""
	}

	decodedSLD := sld
	if strings.HasPrefix(sld, "xn--") {
		if uSLD, ok := decodeStrictPunycode(sld); ok {
			decodedSLD = uSLD
		}
	}

	if len(decodedSLD) >= 4 {
		if brand, ok := idnProtectedSkeletons[computeConfusableSkeleton(decodedSLD)]; ok && !brand.isAllowedSLD(decodedSLD) {
			if sld != decodedSLD {
				return true, "IDN Homograph Impersonation (" + apex + " [" + decodedSLD + "] impersonates " + brand.canonicalDomain + ")"
			}
			if idnASCIILookalikes {
				return true, "Homograph Lookalike Impersonation (" + apex + " impersonates " + brand.canonicalDomain + ")"
			}
		}
	}

	return false, ""
}

func (qc *queryCtx) applyIDNHomographVerdict(reason string, cacheHit bool) bool {
	return qc.applyFeatureVerdict(
		idnAction,
		idnActionCode,
		reason,
		"IDN HOMOGRAPH (LOG ONLY): "+reason,
		"IDN HOMOGRAPH DETECTION (LOG ONLY) ("+reason+")",
		"IDN HOMOGRAPH BLOCK",
		"IDN HOMOGRAPH DROP",
		reason,
		cacheHit,
		true,
	)
}

func (qc *queryCtx) enforceIDNHomographCheck() bool {
	if !hasIDNHomograph || qc.bypassPolicies || qc.bypassGlobal {
		return false
	}
	return qc.checkBothQNames(func(cand string) bool {
		violated, reason := AnalyzeIDNHomograph(cand)
		return violated && qc.applyIDNHomographVerdict(reason, false)
	})
}
