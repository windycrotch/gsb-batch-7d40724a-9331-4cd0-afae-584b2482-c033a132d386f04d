package main

import (
	"net/netip"
	"testing"
)

// resetResolverTables rebuilds the global client/parental route tables to a
// known-empty state so resolver tests are independent of each other.
func resetResolverTables(t *testing.T) {
	t.Helper()
	clientRoutes.reset()
	parentalRoutes.reset()
	clientNameRoutes = make(map[string]ParsedRoute)
	hasClientNameRoutes = false

	parentalStateMu.Lock()
	parentalRoutes.reset()
	stateToGroup = make(map[string]string)
	groupStates = make(map[string]*groupState)
	parentalStateMu.Unlock()
	hasParental = false
}

// addClientNameRoute inserts a client_name -> route entry into the same tables
// init_routing.go populates from configuration.
func addClientNameRoute(name string, route ParsedRoute) {
	item := clientRouteItem{route: route, force: route.Force}
	if _, _, added := clientRoutes.addKey(name, item); added {
		clientNameRoutes[name] = route
	}
	hasClientNameRoutes = len(clientNameRoutes) > 0
}

func addParentalNameGroup(name, group string) {
	parentalRoutes.addKey(name, clientRouteItem{group: group})
	parentalStateMu.Lock()
	stateToGroup[group] = group
	groupStates[group] = newGroupState(GroupConfig{})
	parentalStateMu.Unlock()
}

func resolverClientIP() netip.Addr { return netip.MustParseAddr("192.0.2.10") }

// TestResolverAliasChainConverges verifies a multi-hop alias chain rewrites the
// identity up to the bounded number of hops and ends on a deterministic name,
// carrying the parental group of the *final* identity all the way through.
func TestResolverAliasChainConverges(t *testing.T) {
	resetResolverTables(t)

	// Physical device "alpha" -> beta -> gamma -> delta (three rewrites).
	addClientNameRoute("alpha", ParsedRoute{ClientName: "beta", Upstream: "up-a"})
	addClientNameRoute("beta", ParsedRoute{ClientName: "gamma", Upstream: "up-b"})
	addClientNameRoute("gamma", ParsedRoute{ClientName: "delta", Upstream: "up-c"})

	addParentalNameGroup("delta", "kids")

	id := resolveClientIdentity(
		"", "", "192.0.2.10", resolverClientIP(), netip.Addr{}, netip.Prefix{},
		"alpha", "", "", "", "", "",
	)

	if id.clientName != "delta" {
		t.Fatalf("expected converged identity delta, got %q", id.clientName)
	}
	if id.clientGroup != "kids" {
		t.Fatalf("expected group kids from final identity, got %q", id.clientGroup)
	}
	if id.route.ClientName != "delta" {
		t.Fatalf("expected route identity pinned to delta, got %q", id.route.ClientName)
	}
	// Non-forced upstream supplements merge: the first matched upstream must
	// survive because later routes never overwrite an already-set upstream.
	if id.route.Upstream != "up-a" {
		t.Fatalf("expected first upstream up-a to be retained across hops, got %q", id.route.Upstream)
	}
}

// TestResolverAliasCycleConverges ensures a cycle (alpha->beta->alpha) stops at
// the first repeated identity instead of looping, and that repeated calls plus
// concurrent calls all return the same stable result.
func TestResolverAliasCycleConverges(t *testing.T) {
	resetResolverTables(t)

	addClientNameRoute("alpha", ParsedRoute{ClientName: "beta", Upstream: "up-a"})
	addClientNameRoute("beta", ParsedRoute{ClientName: "alpha", Upstream: "up-b"})
	addParentalNameGroup("beta", "teens")

	want := resolveClientIdentity(
		"", "", "192.0.2.10", resolverClientIP(), netip.Addr{}, netip.Prefix{},
		"alpha", "", "", "", "", "",
	)
	if want.clientName != "beta" {
		t.Fatalf("cycle should converge on beta (first hop before revisiting alpha), got %q", want.clientName)
	}
	if want.clientGroup != "teens" {
		t.Fatalf("expected group teens from beta, got %q", want.clientGroup)
	}

	// Determinism: many sequential and concurrent resolutions must agree.
	done := make(chan clientIdentity, 32)
	for i := 0; i < 32; i++ {
		go func() {
			done <- resolveClientIdentity(
				"", "", "192.0.2.10", resolverClientIP(), netip.Addr{}, netip.Prefix{},
				"alpha", "", "", "", "", "",
			)
		}()
	}
	for i := 0; i < 32; i++ {
		got := <-done
		if got.clientName != want.clientName || got.clientGroup != want.clientGroup ||
			got.route.Upstream != want.route.Upstream {
			t.Fatalf("non-deterministic resolution under concurrency: %+v vs %+v", got, want)
		}
	}
}

// TestResolverHopBudgetBoundsLongChain builds a chain longer than the hop
// budget and asserts resolution stops at a fixed identity rather than running
// to the end or looping forever.
func TestResolverHopBudgetBoundsLongChain(t *testing.T) {
	resetResolverTables(t)

	names := []string{"n0", "n1", "n2", "n3", "n4", "n5", "n6"}
	for i := 0; i+1 < len(names); i++ {
		addClientNameRoute(names[i], ParsedRoute{ClientName: names[i+1], Upstream: "up"})
	}

	id := resolveClientIdentity(
		"", "", "192.0.2.10", resolverClientIP(), netip.Addr{}, netip.Prefix{},
		names[0], "", "", "", "", "",
	)

	// maxClientAliasHops accepted rewrites from n0 -> n1 ... -> n4.
	want := names[maxClientAliasHops]
	if id.clientName != want {
		t.Fatalf("expected hop budget to converge at %s, got %q", want, id.clientName)
	}
	if id.route.ClientName != want {
		t.Fatalf("route identity must be pinned to converged name %s, got %q", want, id.route.ClientName)
	}
}

// TestResolverForcedRouteProtected verifies forced-route attributes cannot be
// overwritten by a later non-forced rule, while non-forced rules may still
// supplement unset upstream and additive bypass flags.
func TestResolverForcedRouteProtected(t *testing.T) {
	resetResolverTables(t)

	// alpha is forced onto upstream "locked" with bypass_local and rewrites to
	// beta. beta's non-forced route tries to switch the upstream and add flags.
	addClientNameRoute("alpha", ParsedRoute{
		ClientName: "beta", Upstream: "locked", BypassLocal: true, Force: true,
	})
	addClientNameRoute("beta", ParsedRoute{
		ClientName: "gamma", Upstream: "intruder", BypassGlobal: true,
	})

	id := resolveClientIdentity(
		"", "", "192.0.2.10", resolverClientIP(), netip.Addr{}, netip.Prefix{},
		"alpha", "", "", "", "", "",
	)

	if id.route.Upstream != "locked" {
		t.Fatalf("forced upstream must not be overwritten, got %q", id.route.Upstream)
	}
	if !id.route.Force {
		t.Fatalf("force attribute must be preserved")
	}
	if !id.route.BypassLocal {
		t.Fatalf("forced bypass_local must survive")
	}
	if !id.route.BypassGlobal {
		t.Fatalf("non-forced rule should be allowed to supplement bypass_global")
	}
	// A forced working route cannot be pushed onward by a non-forced alias.
	if id.clientName != "beta" {
		t.Fatalf("identity should stop at beta when successor is non-forced, got %q", id.clientName)
	}
}

// TestResolverNoRouteLeavesIdentityUntouched ensures a client without any
// matching route keeps its physical identity and an empty group.
func TestResolverNoRouteLeavesIdentityUntouched(t *testing.T) {
	resetResolverTables(t)

	id := resolveClientIdentity(
		"", "", "192.0.2.20", netip.MustParseAddr("192.0.2.20"), netip.Addr{}, netip.Prefix{},
		"plain", "", "", "", "", "",
	)
	if id.clientName != "plain" || id.routeMatched || id.clientGroup != "" {
		t.Fatalf("unexpected rewrite without a route: %+v", id)
	}
}
