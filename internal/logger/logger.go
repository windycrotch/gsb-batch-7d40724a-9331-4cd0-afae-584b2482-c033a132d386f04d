// Package logger provides one process-wide structured logger (stdlib
// log/slog — no extra dependency needed for JSON or text structured
// logging in modern Go).
package logger

import (
	"context"
	"log/slog"
	"os"

	"Library-Management-Backend/internal/config"
)

var std *slog.Logger

func Init(cfg config.LogConfig) {
	level := slog.LevelInfo
	switch cfg.Level {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	opts := &slog.HandlerOptions{Level: level}
	var handler slog.Handler
	if cfg.Format == "text" {
		handler = slog.NewTextHandler(os.Stdout, opts)
	} else {
		handler = slog.NewJSONHandler(os.Stdout, opts)
	}
	std = slog.New(handler)
	slog.SetDefault(std)
}

func L() *slog.Logger {
	if std == nil {
		return slog.Default()
	}
	return std
}

func Info(msg string, args ...any)  { L().Info(msg, args...) }
func Warn(msg string, args ...any)  { L().Warn(msg, args...) }
func Error(msg string, args ...any) { L().Error(msg, args...) }
func Debug(msg string, args ...any) { L().Debug(msg, args...) }

func InfoContext(ctx context.Context, msg string, args ...any)  { L().InfoContext(ctx, msg, args...) }
func WarnContext(ctx context.Context, msg string, args ...any)  { L().WarnContext(ctx, msg, args...) }
func ErrorContext(ctx context.Context, msg string, args ...any) { L().ErrorContext(ctx, msg, args...) }
