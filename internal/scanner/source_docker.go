package scanner

import (
	"context"
	"time"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/events"
	"github.com/docker/docker/api/types/filters"
	"github.com/docker/docker/client"
	"github.com/ilyxenc/rattle/internal/docker"
)

// dockerContainerSource adapts *client.Client to the ContainerSource port.
type dockerContainerSource struct {
	cli *client.Client
}

func newDockerContainerSource(cli *client.Client) *dockerContainerSource {
	return &dockerContainerSource{cli: cli}
}

// ListRunning implements ContainerSource.
func (s *dockerContainerSource) ListRunning(ctx context.Context) ([]docker.ContainerInfo, error) {
	containers, err := s.cli.ContainerList(ctx, container.ListOptions{All: false})
	if err != nil {
		return nil, err
	}
	infos := make([]docker.ContainerInfo, 0, len(containers))
	for _, c := range containers {
		infos = append(infos, docker.NewContainerInfo(c))
	}
	return infos, nil
}

// Watch implements ContainerSource by subscribing to Docker start/die/destroy
// events and normalizing them.
func (s *dockerContainerSource) Watch(ctx context.Context) (<-chan ContainerEvent, <-chan error) {
	eventFilter := filters.NewArgs()
	eventFilter.Add("type", "container")
	eventFilter.Add("event", "start")
	eventFilter.Add("event", "die")
	eventFilter.Add("event", "destroy")

	rawEvents, rawErrs := s.cli.Events(ctx, events.ListOptions{Filters: eventFilter})

	out := make(chan ContainerEvent)
	errs := make(chan error, 1)

	go func() {
		defer close(out)
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-rawEvents:
				if !ok {
					return
				}
				out <- ContainerEvent{
					ID:     ev.Actor.ID,
					Name:   ev.Actor.Attributes["name"],
					Action: string(ev.Action),
				}
			case err, ok := <-rawErrs:
				if ok && err != nil {
					errs <- err
				}
				return
			}
		}
	}()

	return out, errs
}

// dockerLogStreamer adapts the existing LogScanner to the LogStreamer port.
type dockerLogStreamer struct {
	cli *client.Client
}

func newDockerLogStreamer(cli *client.Client) *dockerLogStreamer {
	return &dockerLogStreamer{cli: cli}
}

// Stream implements LogStreamer. The LogScanner owns reconnect/backoff and
// Docker multiplexed-stream decoding.
func (s *dockerLogStreamer) Stream(ctx context.Context, c docker.ContainerInfo, handle LineHandler) error {
	scanner := &LogScanner{
		Client:         s.cli,
		Container:      c,
		OnLog:          func(containerInfo docker.ContainerInfo, line string) { handle(line) },
		Since:          time.Now(),
		ReconnectDelay: 5 * time.Second,
		MaxRetry:       0, // unlimited reconnects; cancellation terminates the loop
	}
	return scanner.Start(ctx)
}
