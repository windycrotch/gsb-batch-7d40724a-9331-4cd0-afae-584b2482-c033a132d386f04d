/*
File: policy_epoch.go
Version: 1.0.0
Last Updated: 02-Dec-2026

Description:
  Monotonic policy-generation counter used to partition cached synthetic
  interception answers (custom-rule and parental blocks).

  A synthetic block is cached so that repeated queries from the same client
  converge on a stable interception result without re-evaluating every stage.
  That cache must, however, become unreachable the moment the policy that
  produced it changes — otherwise a client could keep receiving a block after
  the rule was removed, or a previously allowed client could inherit a block
  written under an older configuration.

  Rather than scanning and deleting entries on every rule edit, interception
  entries are tagged with the policy epoch in force when they were written, and
  cache lookups require the current epoch to match. Advancing the epoch makes
  every previously written interception entry unreachable atomically; normal
  (non-synthetic) upstream answers are unaffected because they do not carry the
  interception partition.
*/

package main

import "sync/atomic"

// policyEpoch is advanced whenever custom rules or parental overrides change.
// Zero means "no interception entry written yet"; the first real epoch is 1.
var policyEpoch atomic.Uint64

// currentPolicyEpoch returns the active policy generation.
func currentPolicyEpoch() uint64 { return policyEpoch.Load() }

// bumpPolicyEpoch invalidates all previously cached synthetic interception
// answers in one atomic step.
func bumpPolicyEpoch() { policyEpoch.Add(1) }

func init() {
	policyEpoch.Store(1)
}
