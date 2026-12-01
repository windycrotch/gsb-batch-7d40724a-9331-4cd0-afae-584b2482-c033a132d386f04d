package scanner_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/docker/docker/client"
	"github.com/ilyxenc/rattle/internal/docker"
	"github.com/ilyxenc/rattle/internal/scanner"
)

// dockerFrame encodes one Docker multiplexed log frame (8-byte header + payload).
func dockerFrame(stream byte, payload string) []byte {
	payloadBytes := []byte(payload)
	frame := make([]byte, 8+len(payloadBytes))
	frame[0] = stream // 1 = stdout, 2 = stderr
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payloadBytes)))
	copy(frame[8:], payloadBytes)
	return frame
}

// newFakeDockerServer serves just enough of the Docker API for LogScanner:
// version negotiation and container logs (multiplexed frames or 500).
func newFakeDockerServer(t *testing.T, logHandler http.HandlerFunc) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/version") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Version":"28.0.0","ApiVersion":"1.47","MinAPIVersion":"1.24"}`))
			return
		}
		if strings.Contains(r.URL.Path, "/logs") {
			logHandler(w, r)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	return server
}

func newDockerClient(t *testing.T, server *httptest.Server) *client.Client {
	t.Helper()
	cli, err := client.NewClientWithOpts(
		client.WithHost(server.URL),
		client.WithAPIVersionNegotiation(),
	)
	if err != nil {
		t.Fatalf("create docker client: %v", err)
	}
	t.Cleanup(func() { _ = cli.Close() })
	return cli
}

// The real line-reading pipeline decodes Docker multiplexed frames, cleans
// lines and forwards every non-empty line to OnLog.
func TestLogScannerDecodesMultiplexedLines(t *testing.T) {
	t.Parallel()

	lines := []string{
		"2026-01-01T00:00:00Z INFO boot completed\n",
		"ERROR disk full on /var\n",
		"  spaced and trimmed  \n",
	}
	server := newFakeDockerServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.docker.raw-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for i, line := range lines {
			stream := byte(1)
			if i == 1 {
				stream = 2 // stderr frame for the error line
			}
			if _, err := w.Write(dockerFrame(stream, line)); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
		// Handler returns → response body EOF → stream ends cleanly.
	})
	cli := newDockerClient(t, server)

	var (
		mu      sync.Mutex
		got     []string
		gotCont []docker.ContainerInfo
	)
	s := &scanner.LogScanner{
		Client: cli,
		Container: docker.ContainerInfo{
			ID:   "cid-logs-1",
			Name: "log-test",
		},
		OnLog: func(c docker.ContainerInfo, line string) {
			mu.Lock()
			got = append(got, line)
			gotCont = append(gotCont, c)
			mu.Unlock()
		},
		Since:          time.Now().Add(-time.Hour),
		ReconnectDelay: time.Millisecond,
		MaxRetry:       1,
	}

	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("Start returned error: %v", err)
	}

	want := []string{
		"2026-01-01T00:00:00Z INFO boot completed",
		"ERROR disk full on /var",
		"spaced and trimmed",
	}
	mu.Lock()
	defer mu.Unlock()
	if len(got) != len(want) {
		t.Fatalf("forwarded lines = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("line %d = %q, want %q", i, got[i], want[i])
		}
	}
	if len(gotCont) != len(want) || gotCont[0].Name != "log-test" {
		t.Fatalf("OnLog container metadata wrong: %+v", gotCont)
	}
}

// A reconnect backoff sleep must be interrupted by context cancellation so
// shutdown does not wait out a long retry delay.
func TestLogScannerBackoffInterruptedByCancel(t *testing.T) {
	t.Parallel()

	server := newFakeDockerServer(t, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte("simulated docker failure"))
	})
	cli := newDockerClient(t, server)

	ctx, cancel := context.WithCancel(context.Background())
	s := &scanner.LogScanner{
		Client:         cli,
		Container:      docker.ContainerInfo{ID: "cid-retry-1", Name: "retry-test"},
		OnLog:          func(docker.ContainerInfo, string) {},
		Since:          time.Now(),
		ReconnectDelay: 5 * time.Second, // long enough that an uninterruptible sleep would fail the bound
		MaxRetry:       0,               // unlimited retries → always parks in backoff
	}

	errCh := make(chan error, 1)
	go func() { errCh <- s.Start(ctx) }()

	time.Sleep(300 * time.Millisecond) // let the first failed attempt enter backoff
	cancel()

	select {
	case err := <-errCh:
		if err == nil {
			t.Fatal("Start returned nil after cancellation")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Start error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return promptly after cancel (backoff not interruptible)")
	}
}

// Cancellation while a log stream is open unblocks the scan loop promptly.
func TestLogScannerCancelWhileStreaming(t *testing.T) {
	t.Parallel()

	server := newFakeDockerServer(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.docker.raw-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		_, _ = w.Write(dockerFrame(1, "line one\n"))
		if flusher != nil {
			flusher.Flush()
		}
		// Keep the stream open until the client cancels.
		<-r.Context().Done()
	})
	cli := newDockerClient(t, server)

	gotLine := make(chan struct{}, 1)
	s := &scanner.LogScanner{
		Client:    cli,
		Container: docker.ContainerInfo{ID: "cid-open-1", Name: "open-stream"},
		OnLog: func(_ docker.ContainerInfo, line string) {
			if line == "line one" {
				select {
				case gotLine <- struct{}{}:
				default:
				}
			}
		},
		Since:          time.Now().Add(-time.Hour),
		ReconnectDelay: time.Millisecond,
		MaxRetry:       0,
	}

	ctx, cancel := context.WithCancel(context.Background())
	errCh := make(chan error, 1)
	go func() { errCh <- s.Start(ctx) }()

	select {
	case <-gotLine:
	case <-time.After(2 * time.Second):
		t.Fatal("did not receive decoded line from open stream")
	}

	cancel()
	select {
	case err := <-errCh:
		// streamOnce returns nil on ctx cancellation and Start returns nil
		// because ctx.Err() != nil branch returns the (nil) stream error.
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("unexpected error after cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Start did not return after cancelling an open stream")
	}
}
