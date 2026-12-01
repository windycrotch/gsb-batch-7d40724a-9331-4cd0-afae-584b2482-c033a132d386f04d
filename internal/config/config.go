// Package config loads all runtime configuration from environment
// variables, with sane local-dev defaults, validated once at startup so
// a misconfiguration fails fast instead of surfacing as a confusing
// runtime error later.
package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Config struct {
	Server   ServerConfig
	Database DatabaseConfig
	Auth     AuthConfig
	Security SecurityConfig
	Log      LogConfig
}

type ServerConfig struct {
	Host            string
	Port            string
	ReadTimeout     time.Duration
	WriteTimeout    time.Duration
	ShutdownTimeout time.Duration
}

type DatabaseConfig struct {
	Path string // SQLite file path
}

type AuthConfig struct {
	JWTSecret     string
	TokenTTL      time.Duration
	AdminUsername string
	AdminPassword string
}

type SecurityConfig struct {
	RateLimitRequests int
	RateLimitWindow   time.Duration
	AllowedOrigins    string
	MaxBodySizeBytes  int64
}

type LogConfig struct {
	Level  string
	Format string
}

func Load() (*Config, error) {
	cfg := &Config{
		Server: ServerConfig{
			Host:            envOr("HOST", "0.0.0.0"),
			Port:            envOr("PORT", "8080"),
			ReadTimeout:     envDuration("READ_TIMEOUT", 15*time.Second),
			WriteTimeout:    envDuration("WRITE_TIMEOUT", 15*time.Second),
			ShutdownTimeout: envDuration("SHUTDOWN_TIMEOUT", 15*time.Second),
		},
		Database: DatabaseConfig{
			Path: envOr("DB_PATH", "library.db"),
		},
		Auth: AuthConfig{
			JWTSecret:     envOr("JWT_SECRET", "dev-only-change-me-in-production"),
			TokenTTL:      envDuration("JWT_TTL", 24*time.Hour),
			AdminUsername: envOr("ADMIN_USERNAME", "admin"),
			AdminPassword: envOr("ADMIN_PASSWORD", "admin123"),
		},
		Security: SecurityConfig{
			RateLimitRequests: envInt("RATE_LIMIT_REQUESTS", 100),
			RateLimitWindow:   envDuration("RATE_LIMIT_WINDOW", time.Minute),
			AllowedOrigins:    envOr("ALLOWED_ORIGINS", "*"),
			MaxBodySizeBytes:  envInt64("MAX_BODY_SIZE", 1<<20), // 1MB
		},
		Log: LogConfig{
			Level:  envOr("LOG_LEVEL", "info"),
			Format: envOr("LOG_FORMAT", "json"),
		},
	}

	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Config) validate() error {
	if c.Server.Port == "" {
		return fmt.Errorf("PORT must not be empty")
	}
	if c.Database.Path == "" {
		return fmt.Errorf("DB_PATH must not be empty")
	}
	if c.Auth.JWTSecret == "" {
		return fmt.Errorf("JWT_SECRET must not be empty")
	}
	if c.Auth.AdminPassword == "" {
		return fmt.Errorf("ADMIN_PASSWORD must not be empty")
	}
	return nil
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func envInt64(key string, def int64) int64 {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil {
			return n
		}
	}
	return def
}

func envDuration(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
