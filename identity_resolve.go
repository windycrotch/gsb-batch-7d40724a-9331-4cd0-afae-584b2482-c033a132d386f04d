/*
File: identity_resolve.go
Version: 1.0.0
Last Updated: 02-Dec-2026

Description:
  Deterministic per-query client-identity resolution for sdproxy.

  A query enters ProcessDNS carrying a physical client identity (IP/MAC/EDNS
  MAC/ECS/SNI/path/port plus an optional local hostname). Client routes may
  rewrite that identity onto another device via `client_name` (an *alias*).
  Aliases can chain: device A may impersonate B, B may impersonate C, and so on.

  This module turns that chain into a single, deterministic resolution result so
  that every downstream stage — routing, custom rules, parental controls, cache
  key derivation and interception — observes the *same* client group and the
  *same* effective client name for the lifetime of the query:

    * The chain is bounded by `maxClientAliasHops`; a chain that would run past
      the budget converges onto the identity reached so far instead of looping.
    * A cycle (a name already visited on this query) stops the rewrite at the
      first repeated identity. The result is therefore independent of map
      iteration order and identical on every concurrent invocation.
    * Forced-route attributes (`force: true`) can never be overwritten by a
      later non-forced rule; non-forced rules may only supplement an unset
      upstream and additive bypass flags.

  The function is pure with respect to its arguments (it only reads the
  process-wide route/parental tables, which are swapped atomically), so two
  concurrent queries for the same physical client always converge on the same
  identity and therefore share one cache partition and one in-flight upstream
  resolution.
*/

package main

import (
	"net/netip"
	"strings"
)

// maxClientAliasHops bounds how many `client_name` rewrites a single query may
// traverse. Chains longer than this (and cycles of any length) converge onto
// the identity reached at the boundary rather than continuing to rewrite.
const maxClientAliasHops = 4

// clientIdentity is the immutable outcome of identity resolution for one query.
// Every later pipeline stage consumes these fields, so identity rewriting,
// route selection, cache partitioning and interception all point at the same
// client group.
type clientIdentity struct {
	clientName      string
	clientNameLower string
	clientID        string

	// State key and parental/custom-rule group the effective identity belongs
	// to. Both are recomputed after every accepted rewrite, so they always
	// describe the final identity rather than the physical sender.
	sk          string
	clientGroup string

	// Effective merged client route and whether any route matched.
	route        ParsedRoute
	routeMatched bool
	routeOrigin  string

	// Bypass flags are snapshotted from the merged route for stable use across
	// the rest of the pipeline.
	bypassGlobal bool
}

// mergeNonForcedAttrs supplements a route with attributes from a weaker
// (non-forced) successor route. Forced/already-set attributes are never
// overwritten: an explicit RCODE, a chosen upstream, or a bypass flag stays.
// Non-forced rules can only fill in what the stronger route left open.
func mergeNonForcedAttrs(dst *ParsedRoute, src ParsedRoute) {
	if dst.Upstream == "" && src.Upstream != "" && !dst.HasRcode {
		dst.Upstream = src.Upstream
	}
	if !dst.HasRcode && src.HasRcode {
		dst.HasRcode, dst.Rcode = true, src.Rcode
	}
	if !dst.BypassLocal && src.BypassLocal {
		dst.BypassLocal = true
	}
	if !dst.BypassGlobal && src.BypassGlobal {
		dst.BypassGlobal = true
	}
}

// resolveClientIdentity walks the client-name alias chain starting from the
// physical client identity and returns the converged identity plus the merged
// route. It never panics on cyclic or over-long configurations: both terminate
// deterministically at a fixed, stable identity.
func resolveClientIdentity(
	clientMAC, ednsMAC, clientIP string,
	clientAddr, ecsAddr netip.Addr, ecsPrefix netip.Prefix,
	initialName string,
	sni, sniLower, path, pathLower, localPort string,
) clientIdentity {
	clientName := initialName
	clientNameLower := strings.ToLower(clientName)

	sk, clientGroup := ResolveStateKeyAndGroup(
		clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix,
		clientName, clientNameLower, sni, sniLower, path, pathLower, localPort,
	)

	route, routeMatched, routeOrigin := resolveClientRoute(
		clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix,
		clientNameLower, sniLower, pathLower, localPort,
	)

	// Track every identity accepted on this query so a cycle is detected on
	// the first revisit. The physical/initial identity is entry zero.
	visited := make(map[string]struct{}, maxClientAliasHops+2)
	if clientNameLower != "" {
		visited[clientNameLower] = struct{}{}
	}

	for hop := 0; hop < maxClientAliasHops && routeMatched; hop++ {
		alias := strings.TrimSpace(route.ClientName)
		if alias == "" {
			break
		}
		aliasLower := strings.ToLower(alias)
		if aliasLower == "" || aliasLower == clientNameLower {
			break
		}
		// Cycle: this identity was already resolved on this query. Stop the
		// chain here and keep serving the current identity deterministically.
		if _, seen := visited[aliasLower]; seen {
			break
		}

		// Adopt the alias identity first, then look up *its* route. The
		// successor route is always evaluated in the context of the new
		// identity; whether the working route keeps its forced attributes is
		// decided by the merge below.
		clientName, clientNameLower = alias, aliasLower
		visited[aliasLower] = struct{}{}
		sk, clientGroup = ResolveStateKeyAndGroup(
			clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix,
			clientName, clientNameLower, sni, sniLower, path, pathLower, localPort,
		)

		nextRoute, nextMatched, nextOrigin := resolveClientRoute(
			clientMAC, ednsMAC, clientIP, clientAddr, ecsAddr, ecsPrefix,
			clientNameLower, sniLower, pathLower, localPort,
		)
		if !nextMatched {
			// The alias itself has no further route: keep the identity but do
			// not rewrite any routing attributes.
			break
		}

		// Attribute merge with strict forced-route precedence:
		//   - a forced successor replaces the working route wholesale, but the
		//     attributes of the route it replaces are folded back in so forced
		//     attributes remain protected and weaker rules still supplement;
		//   - a non-forced successor may only fill gaps.
		if nextRoute.Force {
			nextName := nextRoute.ClientName
			if nextName == "" {
				nextRoute.ClientName = clientName
			}
			mergeNonForcedAttrs(&nextRoute, route)
			route, routeOrigin = nextRoute, nextOrigin
		} else {
			mergeNonForcedAttrs(&route, nextRoute)
			if route.Force {
				// The working route is forced: a non-forced successor cannot
				// move the identity onward; its supplementary attributes have
				// already been merged above. Pin the recorded identity to the
				// alias we just adopted.
				route.ClientName = clientName
				break
			}
			if nextRoute.ClientName != "" {
				route.ClientName = nextRoute.ClientName
			}
		}

		// Converge once the merged route no longer points at a different
		// identity, or when the hop budget is exhausted.
		nextAlias := strings.ToLower(strings.TrimSpace(route.ClientName))
		if nextAlias == "" || nextAlias == clientNameLower {
			break
		}
	}

	// Pin the route's recorded identity to the converged name so downstream
	// routing cannot drift back onto an intermediate alias.
	if routeMatched {
		route.ClientName = clientName
	}

	clientID := appendClientEDNS(
		buildClientID(clientIP, clientName, clientAddr),
		ecsAddr, ecsPrefix, ednsMAC,
	)

	return clientIdentity{
		clientName:      clientName,
		clientNameLower: clientNameLower,
		clientID:        clientID,
		sk:              sk,
		clientGroup:     clientGroup,
		route:           route,
		routeMatched:    routeMatched,
		routeOrigin:     routeOrigin,
		bypassGlobal:    routeMatched && route.BypassGlobal,
	}
}
