package config

import (
	"testing"
	"time"
)

func TestLoad_Defaults(t *testing.T) {
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Server.Port != "8080" {
		t.Errorf("expected default port 8080, got %s", cfg.Server.Port)
	}
	if cfg.Database.Path != "library.db" {
		t.Errorf("expected default db path library.db, got %s", cfg.Database.Path)
	}
	if cfg.Auth.TokenTTL != 24*time.Hour {
		t.Errorf("expected default token TTL 24h, got %v", cfg.Auth.TokenTTL)
	}
	if cfg.Security.RateLimitRequests != 100 {
		t.Errorf("expected default rate limit 100, got %d", cfg.Security.RateLimitRequests)
	}
}

func TestLoad_EnvOverrides(t *testing.T) {
	t.Setenv("PORT", "9999")
	t.Setenv("DB_PATH", "/tmp/custom.db")
	t.Setenv("JWT_TTL", "48h")
	t.Setenv("RATE_LIMIT_REQUESTS", "250")
	t.Setenv("MAX_BODY_SIZE", "2097152")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Server.Port != "9999" {
		t.Errorf("expected PORT override, got %s", cfg.Server.Port)
	}
	if cfg.Database.Path != "/tmp/custom.db" {
		t.Errorf("expected DB_PATH override, got %s", cfg.Database.Path)
	}
	if cfg.Auth.TokenTTL != 48*time.Hour {
		t.Errorf("expected JWT_TTL override, got %v", cfg.Auth.TokenTTL)
	}
	if cfg.Security.RateLimitRequests != 250 {
		t.Errorf("expected RATE_LIMIT_REQUESTS override, got %d", cfg.Security.RateLimitRequests)
	}
	if cfg.Security.MaxBodySizeBytes != 2097152 {
		t.Errorf("expected MAX_BODY_SIZE override, got %d", cfg.Security.MaxBodySizeBytes)
	}
}

func TestLoad_InvalidEnvFallsBackToDefault(t *testing.T) {
	t.Setenv("RATE_LIMIT_REQUESTS", "not-a-number")
	t.Setenv("JWT_TTL", "not-a-duration")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if cfg.Security.RateLimitRequests != 100 {
		t.Errorf("expected malformed RATE_LIMIT_REQUESTS to fall back to default 100, got %d", cfg.Security.RateLimitRequests)
	}
	if cfg.Auth.TokenTTL != 24*time.Hour {
		t.Errorf("expected malformed JWT_TTL to fall back to default 24h, got %v", cfg.Auth.TokenTTL)
	}
}

func TestLoad_ValidationFailures(t *testing.T) {
	t.Run("empty port", func(t *testing.T) {
		t.Setenv("PORT", "")
		// envOr treats "" as unset and falls back to the default, so
		// this can't actually be forced empty via env — validate()
		// still has this check for defense in depth. Exercise it
		// directly instead.
		cfg := &Config{Server: ServerConfig{Port: ""}, Database: DatabaseConfig{Path: "x"}, Auth: AuthConfig{JWTSecret: "x", AdminPassword: "x"}}
		if err := cfg.validate(); err == nil {
			t.Error("expected an error for an empty port")
		}
	})
	t.Run("empty db path", func(t *testing.T) {
		cfg := &Config{Server: ServerConfig{Port: "8080"}, Database: DatabaseConfig{Path: ""}, Auth: AuthConfig{JWTSecret: "x", AdminPassword: "x"}}
		if err := cfg.validate(); err == nil {
			t.Error("expected an error for an empty db path")
		}
	})
	t.Run("empty jwt secret", func(t *testing.T) {
		cfg := &Config{Server: ServerConfig{Port: "8080"}, Database: DatabaseConfig{Path: "x"}, Auth: AuthConfig{JWTSecret: "", AdminPassword: "x"}}
		if err := cfg.validate(); err == nil {
			t.Error("expected an error for an empty JWT secret")
		}
	})
	t.Run("empty admin password", func(t *testing.T) {
		cfg := &Config{Server: ServerConfig{Port: "8080"}, Database: DatabaseConfig{Path: "x"}, Auth: AuthConfig{JWTSecret: "x", AdminPassword: ""}}
		if err := cfg.validate(); err == nil {
			t.Error("expected an error for an empty admin password")
		}
	})
	t.Run("valid config passes", func(t *testing.T) {
		cfg := &Config{Server: ServerConfig{Port: "8080"}, Database: DatabaseConfig{Path: "x"}, Auth: AuthConfig{JWTSecret: "x", AdminPassword: "x"}}
		if err := cfg.validate(); err != nil {
			t.Errorf("expected a valid config to pass validation, got %v", err)
		}
	})
}
