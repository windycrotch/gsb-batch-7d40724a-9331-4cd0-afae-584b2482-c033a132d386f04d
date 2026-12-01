package rules

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	"github.com/ilyxenc/rattle/internal/database"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/ilyxenc/rattle/internal/models"
)

// DBLoader builds a complete Snapshot from the PostgreSQL rule tables
// (modes, containers, log_exclusions). All three rule sets are read and
// compiled before the snapshot is returned, so a failure in any read aborts
// the reload and the Store keeps serving the previous snapshot.
func DBLoader(ctx context.Context) (*Snapshot, error) {
	if database.DB == nil {
		return nil, fmt.Errorf("database is not initialized")
	}

	snapshot := NewSnapshot()

	// 1. Filtering mode.
	var mode models.Mode
	if err := database.DB.WithContext(ctx).First(&mode).Error; err != nil {
		return nil, fmt.Errorf("load filtering mode: %w", err)
	}
	snapshot.Mode = strings.ToLower(strings.TrimSpace(mode.Value))
	if snapshot.Mode == "" {
		// Preserve the legacy fallback behaviour: an empty mode acts as
		// blacklist rather than disabling all filtering.
		snapshot.Mode = models.Blacklist
	}

	// 2. Container filter rules.
	var containers []models.Container
	if err := database.DB.WithContext(ctx).Find(&containers).Error; err != nil {
		return nil, fmt.Errorf("load container rules: %w", err)
	}
	for _, c := range containers {
		modeName := strings.ToLower(strings.TrimSpace(c.Mode))
		ruleType := strings.ToLower(strings.TrimSpace(c.Type))
		if _, ok := snapshot.ContainerRules[modeName]; !ok {
			snapshot.ContainerRules[modeName] = map[string][]string{}
		}
		snapshot.ContainerRules[modeName][ruleType] = append(
			snapshot.ContainerRules[modeName][ruleType],
			strings.ToLower(strings.TrimSpace(c.Value)),
		)
	}

	// 3. Log matching rules. Invalid regexes are skipped with a warning,
	// matching the legacy LogManager behaviour (write APIs validate regexes).
	var patterns []models.LogExclusion
	if err := database.DB.WithContext(ctx).Find(&patterns).Error; err != nil {
		return nil, fmt.Errorf("load log rules: %w", err)
	}
	for _, p := range patterns {
		pattern := strings.TrimSpace(p.Pattern)
		if pattern == "" {
			continue
		}
		re, err := regexp.Compile(pattern)
		if err != nil {
			logger.Log.Warnf("Invalid regex pattern %q skipped during rules reload: %v", pattern, err)
			continue
		}

		if p.MatchType == models.MatchTypeExclude {
			snapshot.LogExcludes = append(snapshot.LogExcludes, re)
			continue
		}
		eventType := strings.ToLower(strings.TrimSpace(p.EventType))
		snapshot.LogIncludes[eventType] = append(snapshot.LogIncludes[eventType], re)
	}

	return snapshot, nil
}
