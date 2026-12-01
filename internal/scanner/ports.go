package scanner

import (
	"context"

	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/telegram"
)

// ContainerEvent is a normalized Docker container lifecycle event.
type ContainerEvent struct {
	ID     string // Container ID (event actor ID)
	Name   string // Container name from event attributes (may be empty)
	Action string // "start", "die" or "destroy"
}

// ContainerSource abstracts Docker container discovery and lifecycle events.
// The production implementation talks to the Docker API; tests inject fakes.
type ContainerSource interface {
	// ListRunning returns the full metadata of currently running containers.
	ListRunning(ctx context.Context) ([]docker.ContainerInfo, error)

	// Watch streams container lifecycle events. The returned channels are
	// closed (or an error is delivered) when the watch ends.
	Watch(ctx context.Context) (<-chan ContainerEvent, <-chan error)
}

// LineHandler receives one cleaned log line for the streamed container.
type LineHandler func(line string)

// LogStreamer runs a log stream for one container until ctx is cancelled or
// the stream ends. Each decoded line is forwarded to handle.
type LogStreamer interface {
	Stream(ctx context.Context, container docker.ContainerInfo, handle LineHandler) error
}

// Notifier delivers scanner notifications (log hits and container lifecycle
// events). Implementations must honour ctx cancellation so shutdown can bound
// in-flight delivery.
type Notifier interface {
	Notify(ctx context.Context, n telegram.Notification) error
}

// telegramNotifier is the production Notifier backed by the Telegram client.
type telegramNotifier struct{}

// Notify implements Notifier.
func (telegramNotifier) Notify(ctx context.Context, n telegram.Notification) error {
	return telegram.NotifyContext(ctx, n)
}

// Compile-time assertion that the production adapter satisfies the port.
var _ Notifier = telegramNotifier{}
