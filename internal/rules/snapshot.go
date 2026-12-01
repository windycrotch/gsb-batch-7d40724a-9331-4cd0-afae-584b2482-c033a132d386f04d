// Package rules defines the single, atomic rule snapshot consumed by the
// scanner and the change-signalling machinery that makes rule edits take
// effect immediately instead of waiting for a polling cycle.
//
// A Snapshot is immutable once published. Every scanning decision (whether a
// container is scanned, whether a log line matches a rule) reads exactly one
// *Snapshot, so a decision can never observe a half-reloaded mixture of two
// rule generations.
package rules

import (
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/models"
)

// Snapshot is a complete, internally consistent view of every rule the
// scanner needs at one point in time.
type Snapshot struct {
	// Generation is a monotonically increasing version assigned by the Store
	// whenever a snapshot is published.
	Generation uint64
	// LoadedAt is when the snapshot was built.
	LoadedAt time.Time

	// Mode is the container filtering mode: models.Blacklist or
	// models.Whitelist (empty is treated as blacklist, matching the legacy
	// behaviour).
	Mode string

	// ContainerRules[mode][type] holds the lower-cased rule values for the
	// given mode and rule type (name/image/id/label).
	ContainerRules map[string]map[string][]string

	// LogIncludes maps a lower-cased event type to its compiled inclusion
	// patterns.
	LogIncludes map[string][]*regexp.Regexp
	// LogExcludes holds compiled exclusion patterns (match any event type).
	LogExcludes []*regexp.Regexp
}

// NewSnapshot returns an empty but usable snapshot. It is mainly useful in
// tests; production snapshots are built by DBLoader.
func NewSnapshot() *Snapshot {
	return &Snapshot{
		ContainerRules: map[string]map[string][]string{
			models.Blacklist: {},
			models.Whitelist: {},
		},
		LogIncludes: map[string][]*regexp.Regexp{},
	}
}

// WithMode sets the filtering mode and returns the snapshot for chaining.
func (s *Snapshot) WithMode(mode string) *Snapshot {
	s.Mode = strings.ToLower(strings.TrimSpace(mode))
	return s
}

// AddContainerRule appends a lower-cased container rule value.
func (s *Snapshot) AddContainerRule(mode, ruleType, value string) *Snapshot {
	mode = strings.ToLower(strings.TrimSpace(mode))
	ruleType = strings.ToLower(strings.TrimSpace(ruleType))
	if s.ContainerRules == nil {
		s.ContainerRules = map[string]map[string][]string{}
	}
	if s.ContainerRules[mode] == nil {
		s.ContainerRules[mode] = map[string][]string{}
	}
	s.ContainerRules[mode][ruleType] = append(s.ContainerRules[mode][ruleType], strings.ToLower(value))
	return s
}

// AddLogInclude compiles and adds an inclusion pattern for eventType.
// An invalid pattern returns an error (callers building from the DB skip
// invalid rows after logging, same as the legacy managers).
func (s *Snapshot) AddLogInclude(eventType, pattern string) error {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return err
	}
	if s.LogIncludes == nil {
		s.LogIncludes = map[string][]*regexp.Regexp{}
	}
	et := strings.ToLower(strings.TrimSpace(eventType))
	s.LogIncludes[et] = append(s.LogIncludes[et], re)
	return nil
}

// AddLogExclude compiles and adds an exclusion pattern.
func (s *Snapshot) AddLogExclude(pattern string) error {
	re, err := regexp.Compile(pattern)
	if err != nil {
		return err
	}
	s.LogExcludes = append(s.LogExcludes, re)
	return nil
}

// containerValues returns the rule values for mode/type without allocating
// when the key is absent.
func (s *Snapshot) containerValues(mode, ruleType string) []string {
	if s == nil || s.ContainerRules == nil {
		return nil
	}
	byMode := s.ContainerRules[mode]
	if byMode == nil {
		return nil
	}
	return byMode[strings.ToLower(ruleType)]
}

// IgnoresContainer reports whether the container must NOT be scanned under
// this snapshot. It is a pure read and safe for concurrent use because the
// snapshot is immutable after publication.
//
// Matching semantics (preserved from the legacy scanner/utils.go):
//   - whitelist: ignored unless it matches at least one include entry
//     (ID prefix, label substring, name substring, image substring);
//   - blacklist (default): ignored when it matches any exclude entry.
func (s *Snapshot) IgnoresContainer(ci docker.ContainerInfo) bool {
	name := strings.ToLower(ci.Name)
	image := strings.ToLower(ci.Image)
	id := strings.ToLower(ci.ID)

	labels := make([]string, 0, len(ci.Labels))
	for key, val := range ci.Labels {
		labels = append(labels, strings.ToLower(key+"="+val))
	}

	if s.Mode == models.Whitelist {
		if matchesAny(id, s.containerValues(models.Whitelist, models.ContainerID), strings.HasPrefix) {
			return false
		}
		if anyLabelMatches(labels, s.containerValues(models.Whitelist, models.ContainerLabel)) {
			return false
		}
		if matchesAny(name, s.containerValues(models.Whitelist, models.ContainerName), strings.Contains) {
			return false
		}
		if matchesAny(image, s.containerValues(models.Whitelist, models.ContainerImage), strings.Contains) {
			return false
		}
		return true // Not in the whitelist → ignore
	}

	// Blacklist mode (also the fallback when mode is unset).
	if matchesAny(id, s.containerValues(models.Blacklist, models.ContainerID), strings.HasPrefix) {
		return true
	}
	if anyLabelMatches(labels, s.containerValues(models.Blacklist, models.ContainerLabel)) {
		return true
	}
	if matchesAny(name, s.containerValues(models.Blacklist, models.ContainerName), strings.Contains) {
		return true
	}
	if matchesAny(image, s.containerValues(models.Blacklist, models.ContainerImage), strings.Contains) {
		return true
	}
	return false
}

// AllowsContainer is the inverse of IgnoresContainer.
func (s *Snapshot) AllowsContainer(ci docker.ContainerInfo) bool {
	return !s.IgnoresContainer(ci)
}

// DetectEventType returns the matching event type for a log line, or "" when
// the line is excluded or matches no inclusion rule. Exclusion patterns are
// evaluated first and win over any inclusion.
func (s *Snapshot) DetectEventType(line string) string {
	if s == nil || line == "" {
		return ""
	}

	for _, re := range s.LogExcludes {
		if re.MatchString(line) {
			return ""
		}
	}

	// Sort event types so evaluation order is deterministic (the legacy map
	// iteration order was random; the first match still won, which made
	// multi-type overlaps non-deterministic).
	eventTypes := make([]string, 0, len(s.LogIncludes))
	for eventType := range s.LogIncludes {
		eventTypes = append(eventTypes, eventType)
	}
	sort.Strings(eventTypes)

	for _, eventType := range eventTypes {
		for _, re := range s.LogIncludes[eventType] {
			if re.MatchString(line) {
				return eventType
			}
		}
	}
	return ""
}

// matchesAny reports whether value matches any pattern using matchFn.
func matchesAny(value string, patterns []string, matchFn func(value, pattern string) bool) bool {
	for _, pattern := range patterns {
		if matchFn(value, pattern) {
			return true
		}
	}
	return false
}

// anyLabelMatches reports whether any rendered "key=value" label contains any
// of the label filters.
func anyLabelMatches(actualLabels []string, filters []string) bool {
	for _, actual := range actualLabels {
		if matchesAny(actual, filters, strings.Contains) {
			return true
		}
	}
	return false
}
