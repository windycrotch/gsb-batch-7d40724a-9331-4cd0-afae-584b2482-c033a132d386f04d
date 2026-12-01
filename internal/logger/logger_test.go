package logger

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/config"
)

func TestInit_JSONAndTextFormats(t *testing.T) {
	for _, format := range []string{"json", "text", ""} {
		Init(config.LogConfig{Level: "debug", Format: format})
		if L() == nil {
			t.Errorf("format %q: expected a non-nil logger after Init", format)
		}
	}
}

func TestInit_AllLevels(t *testing.T) {
	for _, level := range []string{"debug", "info", "warn", "error", "unknown-defaults-to-info"} {
		Init(config.LogConfig{Level: level, Format: "json"})
		// Must not panic regardless of level/format combination.
		Info("info line", "k", "v")
		Warn("warn line")
		Error("error line")
		Debug("debug line")
		InfoContext(context.Background(), "ctx info")
		WarnContext(context.Background(), "ctx warn")
		ErrorContext(context.Background(), "ctx error")
	}
}

func TestL_DefaultsWhenUninitialized(t *testing.T) {
	std = nil
	if L() == nil {
		t.Error("expected L() to fall back to slog.Default() when Init was never called")
	}
}
