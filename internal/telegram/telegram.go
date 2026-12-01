package telegram

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/ilyxenc/rattle/internal/config"
	"github.com/ilyxenc/rattle/internal/logger"
	"github.com/ilyxenc/rattle/internal/managers"
)

var client *resty.Client

var (
	baseURL string // Base URL for Telegram Bot API
)

// Init initializes the Telegram client and configures retry behavior
func Init() {
	client = resty.New().
		SetRetryCount(5).                      // Number of retry attempts
		SetRetryWaitTime(4 * time.Second).     // Minimum wait between retries
		SetRetryMaxWaitTime(10 * time.Second). // Maximum wait time between retries
		AddRetryCondition(func(r *resty.Response, err error) bool {
			// Retry on network errors or 5xx HTTP status codes
			if err != nil {
				return true
			}
			return r.StatusCode() >= 500
		})

	baseURL = fmt.Sprintf("https://api.telegram.org/bot%s", config.Cfg.BotToken)

	logger.Log.Debugf("Telegram initialized for %d chats", len(managers.Chats.All()))
}

// SendPlainText sends a MarkdownV2-formatted text message to the configured Telegram chats
func SendPlainText(msg string) {
	_ = SendPlainTextContext(context.Background(), msg)
}

// SendPlainTextContext sends a MarkdownV2-formatted text message, honouring
// ctx cancellation/deadline. It is used by the scanner so that an alert still
// in flight during shutdown is aborted within the shutdown budget instead of
// blocking scanner goroutines through the full retry sequence.
func SendPlainTextContext(ctx context.Context, msg string) error {
	msg = cleanUTF8(msg) // Sanitize message to ensure it's valid UTF-8

	var lastErr error
	for _, chatID := range managers.Chats.All() {
		resp, err := client.R().
			SetContext(ctx).
			SetQueryParams(map[string]string{
				"chat_id":    chatID,
				"text":       msg,
				"parse_mode": "MarkdownV2", // Enables MarkdownV2 formatting
			}).
			SetHeader("Content-Type", "application/json").
			Get(baseURL + "/sendMessage")

		if err != nil {
			lastErr = err
			logger.Log.Errorf("Failed to send Telegram message: %v", err)
			// If the context is done (shutdown/deadline), do not keep trying
			// the remaining chats or retrying inside resty beyond the ctx.
			if ctx.Err() != nil {
				return lastErr
			}
			continue
		}

		if resp.StatusCode() != http.StatusOK {
			lastErr = fmt.Errorf("telegram responded with status %d: %s", resp.StatusCode(), resp.String())
			logger.Log.Errorf("Telegram responded with status %d: %s", resp.StatusCode(), resp.String())
		}
	}
	return lastErr
}
