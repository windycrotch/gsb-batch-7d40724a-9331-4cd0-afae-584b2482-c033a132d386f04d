package twittermeow

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

func testHTTPClient(t *testing.T, rt http.RoundTripper) *Client {
	t.Helper()
	client := NewClient(cookies.NewCookies(nil), nil, zerolog.Nop())
	client.HTTP = &http.Client{Transport: rt}
	return client
}

// TestNonIdempotentPostNotRetriedAfterRequestReachedServer verifies A5: once a
// non-idempotent POST fails in transport after a connection was established (so
// it may have reached the server), it is not retried automatically.
func TestNonIdempotentPostNotRetriedAfterRequestReachedServer(t *testing.T) {
	var calls atomic.Int32
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		// Connection was obtained, then the send failed: the request may be live.
		return nil, errors.New("connection reset by peer")
	})
	client := testHTTPClient(t, rt)

	_, _, err := client.MakeRequestFull(context.Background(), MakeRequestParams{
		URL:         "https://x.com/i/api/graphql/SendMessageCreateMutation",
		Method:      http.MethodPost,
		Payload:     []byte(`{"message_id":"m1"}`),
		ContentType: types.ContentTypeJSON,
		Headers:     make(http.Header),
	})
	if err == nil {
		t.Fatal("expected non-idempotent POST failure to surface")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1 (no automatic retry for non-idempotent POST)", got)
	}
	var maxRetry error = ErrMaxRetriesReached
	if errors.Is(err, maxRetry) {
		t.Fatal("single-attempt non-idempotent failure must not be reported as retry exhaustion")
	}
}

// TestRequestsBeforeConnectionMayRetry verifies that a request proven never to
// have left the client (no connection obtained) is still retried, since the
// failure cannot have produced a side effect on the server.
func TestRequestsBeforeConnectionMayRetry(t *testing.T) {
	previousRetryDelay := HTTPRetryBaseDelay
	HTTPRetryBaseDelay = time.Millisecond
	defer func() { HTTPRetryBaseDelay = previousRetryDelay }()

	var calls atomic.Int32
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) == 1 {
			// Simulate a failure before a connection was obtained.
			return nil, wrappedRequestNotSent{}
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		}, nil
	})
	client := testHTTPClient(t, rt)

	_, _, err := client.MakeRequestFull(context.Background(), MakeRequestParams{
		URL:         "https://x.com/i/api/dm/send",
		Method:      http.MethodPost,
		Payload:     []byte(`{"text":"hi"}`),
		ContentType: types.ContentTypeJSON,
		Headers:     make(http.Header),
	})
	if err != nil {
		t.Fatalf("expected retry to succeed, got error %v", err)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("attempts = %d, want 2", got)
	}
}

// wrappedRequestNotSent reports a failure before the request left the client.
type wrappedRequestNotSent struct{}

func (wrappedRequestNotSent) Error() string { return "request failed before obtaining a connection" }
func (wrappedRequestNotSent) Unwrap() error { return errRequestNotSent }

// TestIdempotentRequestRetriesUntilSuccess verifies A5's positive half: idempotent
// requests may retry after the request reached the server.
func TestIdempotentRequestRetriesUntilSuccess(t *testing.T) {
	previousRetryDelay := HTTPRetryBaseDelay
	HTTPRetryBaseDelay = time.Millisecond
	defer func() { HTTPRetryBaseDelay = previousRetryDelay }()

	var calls atomic.Int32
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if calls.Add(1) < 3 {
			return nil, errors.New("transient network error")
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader(`{"ok":true}`)),
		}, nil
	})
	client := testHTTPClient(t, rt)

	_, _, err := client.MakeRequestFull(context.Background(), MakeRequestParams{
		URL:         "https://x.com/i/api/dm/mark_read",
		Method:      http.MethodPost,
		Payload:     []byte(`{}`),
		ContentType: types.ContentTypeJSON,
		Headers:     make(http.Header),
		Idempotent:  true,
	})
	if err != nil {
		t.Fatalf("expected idempotent retries to succeed, got %v", err)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("attempts = %d, want 3", got)
	}
}

// TestIdempotentRetryExhaustionReturnsRecognizableError verifies A8: a persistent
// idempotent failure returns an error wrapping ErrMaxRetriesReached and stops
// after the configured number of attempts.
func TestIdempotentRetryExhaustionReturnsRecognizableError(t *testing.T) {
	previousRetryDelay := HTTPRetryBaseDelay
	HTTPRetryBaseDelay = time.Millisecond
	defer func() { HTTPRetryBaseDelay = previousRetryDelay }()

	var calls atomic.Int32
	rt := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("persistent transport failure")
	})
	client := testHTTPClient(t, rt)

	_, _, err := client.MakeRequestFull(context.Background(), MakeRequestParams{
		URL:         "https://x.com/i/api/dm/mark_read",
		Method:      http.MethodPost,
		Payload:     []byte(`{}`),
		ContentType: types.ContentTypeJSON,
		Headers:     make(http.Header),
		Idempotent:  true,
	})
	if !errors.Is(err, ErrMaxRetriesReached) {
		t.Fatalf("error = %v, want ErrMaxRetriesReached", err)
	}
	// One initial attempt plus MaxHTTPRetries retries.
	if got := calls.Load(); got != int32(MaxHTTPRetries)+1 {
		t.Fatalf("attempts = %d, want %d", got, MaxHTTPRetries+1)
	}
}

// TestRetryStopsOnContextCancellation verifies A6: cancellation interrupts both
// an in-flight attempt and the backoff wait, returning the cancellation error.
func TestRetryStopsOnContextCancellation(t *testing.T) {
	previousRetryDelay := HTTPRetryBaseDelay
	HTTPRetryBaseDelay = time.Hour
	defer func() { HTTPRetryBaseDelay = previousRetryDelay }()

	var calls atomic.Int32
	rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		return nil, errors.New("transient network error")
	})
	client := testHTTPClient(t, rt)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, _, err := client.MakeRequestFull(ctx, MakeRequestParams{
			URL:         "https://x.com/i/api/dm/mark_read",
			Method:      http.MethodPost,
			Payload:     []byte(`{}`),
			ContentType: types.ContentTypeJSON,
			Headers:     make(http.Header),
			Idempotent:  true,
		})
		done <- err
	}()

	// Wait for at least one attempt to run; the retry backoff is an hour, so
	// without context-aware sleeping the caller would hang.
	deadline := time.After(2 * time.Second)
	for calls.Load() == 0 {
		select {
		case <-deadline:
			t.Fatal("request did not start")
		default:
			time.Sleep(time.Millisecond)
		}
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("MakeRequestFull did not return after cancellation (backoff likely ignored context)")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1 (no retry after cancellation)", got)
	}
}

// TestSendMutationRequestIsNotIdempotent guards the send entry point so the HTTP
// layer is never handed an idempotent flag for the actual XChat send request.
func TestSendMutationRequestIsNotIdempotent(t *testing.T) {
	store := newMemoryKeyStore()
	store.setKey(resendTestOldKeyVersion, []byte("0123456789abcdef0123456789abcdef"))
	client := NewClient(cookies.NewCookies(nil), store, zerolog.Nop())
	client.SetCurrentUserID(resendTestUserID)

	var calls atomic.Int32
	client.HTTP = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		_, _ = io.ReadAll(req.Body)
		if req.Method != http.MethodPost {
			t.Errorf("send method = %q, want POST", req.Method)
		}
		return nil, errors.New("connection reset by peer")
	})}

	_, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      resendTestMessageID(6),
		Text:           "hello",
	})
	if err == nil {
		t.Fatal("expected send to fail")
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("send attempts = %d, want 1 (must not auto-retry a non-idempotent send)", got)
	}
	if errors.Is(err, ErrMaxRetriesReached) {
		t.Fatal("send failure must not be reported as retry exhaustion")
	}
}
