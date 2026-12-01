package twittermeow

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
)

const (
	resendTestConversationID = "1155463061127467008:1892329226424225792"
	resendTestUserID         = "1892329226424225792"
	resendTestOldKeyVersion  = "1781660395506"
	resendTestNewKeyVersion  = "1781660395599"
)

// memoryKeyStore is a mutable, thread-safe crypto.KeyStore for send tests.
type memoryKeyStore struct {
	mu         sync.Mutex
	keys       map[string]map[string]*crypto.ConversationKey
	token      string
	signingKey *crypto.SigningKeyPair
}

func newMemoryKeyStore() *memoryKeyStore {
	return &memoryKeyStore{
		keys:  make(map[string]map[string]*crypto.ConversationKey),
		token: "test-conversation-token",
	}
}

func (m *memoryKeyStore) putKeyLocked(key *crypto.ConversationKey) {
	convKeys := m.keys[key.ConversationID]
	if convKeys == nil {
		convKeys = make(map[string]*crypto.ConversationKey)
		m.keys[key.ConversationID] = convKeys
	}
	convKeys[key.KeyVersion] = key
}

func (m *memoryKeyStore) GetConversationKey(_ context.Context, conversationID, keyVersion string) (*crypto.ConversationKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if key := m.keys[conversationID][keyVersion]; key != nil {
		return key, nil
	}
	return nil, crypto.ErrKeyNotFound
}

func (m *memoryKeyStore) PutConversationKey(_ context.Context, key *crypto.ConversationKey) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putKeyLocked(key)
	return nil
}

func (m *memoryKeyStore) DeleteConversationKey(_ context.Context, conversationID, keyVersion string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.keys[conversationID], keyVersion)
	return nil
}

func (m *memoryKeyStore) GetLatestConversationKey(_ context.Context, conversationID string) (*crypto.ConversationKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest *crypto.ConversationKey
	for _, key := range m.keys[conversationID] {
		if latest == nil || compareSnowflake(key.KeyVersion, latest.KeyVersion) > 0 {
			latest = key
		}
	}
	if latest == nil {
		return nil, crypto.ErrKeyNotFound
	}
	return latest, nil
}

func compareSnowflake(a, b string) int {
	if len(a) < len(b) {
		return -1
	} else if len(a) > len(b) {
		return 1
	}
	return strings.Compare(a, b)
}

func (m *memoryKeyStore) GetOwnSigningKey(context.Context) (*crypto.SigningKeyPair, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.signingKey == nil {
		return nil, crypto.ErrKeyNotFound
	}
	return m.signingKey, nil
}

func (m *memoryKeyStore) PutOwnSigningKey(_ context.Context, key *crypto.SigningKeyPair) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.signingKey = key
	return nil
}

func (m *memoryKeyStore) GetPublicKey(context.Context, string, string) (*crypto.PublicKeyInfo, error) {
	return nil, crypto.ErrKeyNotFound
}

func (m *memoryKeyStore) PutPublicKey(context.Context, *crypto.PublicKeyInfo) error { return nil }

func (m *memoryKeyStore) GetConversationToken(context.Context, string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.token == "" {
		return "", crypto.ErrKeyNotFound
	}
	return m.token, nil
}

func (m *memoryKeyStore) PutConversationToken(_ context.Context, _ string, token string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.token = token
	return nil
}

func (m *memoryKeyStore) setKey(version string, key []byte) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.putKeyLocked(&crypto.ConversationKey{
		ConversationID: resendTestConversationID,
		KeyVersion:     version,
		Key:            key,
		CreatedAt:      time.UnixMilli(1781660395506),
	})
}

func (m *memoryKeyStore) latestVersion() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest string
	for version := range m.keys[resendTestConversationID] {
		if latest == "" || compareSnowflake(version, latest) > 0 {
			latest = version
		}
	}
	return latest
}

// sendSubmission records one payload handed to the send endpoint.
type sendSubmission struct {
	messageID    string
	keyVersion   string
	conversation string
}

// sendRoundTripper routes SendMessageMutation and GetInboxPageConversationData
// requests through configurable hooks for send tests.
type sendRoundTripper struct {
	mu            sync.Mutex
	sendHook      func(req *http.Request, body *payload.SendMessageMutationPayload, attempt int) (*http.Response, error)
	convHook      func(req *http.Request) (*http.Response, error)
	sends         []sendSubmission
	attemptCounts map[string]int
}

func (rt *sendRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	switch {
	case strings.Contains(req.URL.Path, "SendMessageCreateMutation"):
		return rt.handleSend(req)
	case strings.Contains(req.URL.Path, "GetInboxPageConversationDataQuery"):
		rt.mu.Lock()
		hook := rt.convHook
		rt.mu.Unlock()
		return hook(req)
	default:
		return nil, fmt.Errorf("unexpected request to %s", req.URL)
	}
}

func (rt *sendRoundTripper) handleSend(req *http.Request) (*http.Response, error) {
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	var pl payload.SendMessageMutationPayload
	if err := json.Unmarshal(body, &pl); err != nil {
		return nil, err
	}
	// The conversation key version is embedded in the encoded MessageCreateEvent.
	keyVersion := ""
	if raw, err := base64.StdEncoding.DecodeString(pl.Variables.EncodedMessageCreateEvent); err == nil {
		var mce payload.MessageCreateEvent
		if err := payload.Decode(raw, &mce); err == nil {
			keyVersion = ptr.Val(mce.ConversationKeyVersion)
		}
	}

	rt.mu.Lock()
	if rt.attemptCounts == nil {
		rt.attemptCounts = make(map[string]int)
	}
	rt.attemptCounts[pl.Variables.MessageID]++
	attempt := rt.attemptCounts[pl.Variables.MessageID]
	rt.sends = append(rt.sends, sendSubmission{
		messageID:    pl.Variables.MessageID,
		keyVersion:   keyVersion,
		conversation: pl.Variables.ConversationID,
	})
	hook := rt.sendHook
	rt.mu.Unlock()
	return hook(req, &pl, attempt)
}

func (rt *sendRoundTripper) submissionsFor(messageID string) []sendSubmission {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	var out []sendSubmission
	for _, sub := range rt.sends {
		if sub.messageID == messageID {
			out = append(out, sub)
		}
	}
	return out
}

func (rt *sendRoundTripper) observedKeyVersions() []string {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]string, 0, len(rt.sends))
	for _, sub := range rt.sends {
		out = append(out, sub.keyVersion)
	}
	return out
}

func jsonResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func encodeSendEvent(evt *payload.MessageEvent) (string, error) {
	raw, err := payload.Encode(evt)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(raw), nil
}

func sendFailureResponse(t *testing.T, failureType payload.FailureType) *http.Response {
	t.Helper()
	failureTypeInt := int32(failureType)
	encoded, err := encodeSendEvent(&payload.MessageEvent{
		Detail: &payload.MessageEventDetail{
			MessageFailureEvent: &payload.MessageFailureEvent{FailureType: &failureTypeInt},
		},
	})
	if err != nil {
		t.Fatalf("encode failure event: %v", err)
	}
	return jsonResponse(fmt.Sprintf(`{"data":{"xchat_send_create_message_event":{"encoded_message_event":%q}}}`, encoded))
}

func sendSuccessResponse(t *testing.T, sequenceID string) *http.Response {
	t.Helper()
	// A real success event carries a message create event; the decoder only
	// accepts a direct MessageEvent when it has a detail block.
	encoded, err := encodeSendEvent(&payload.MessageEvent{
		SequenceId: &sequenceID,
		Detail: &payload.MessageEventDetail{
			MessageCreateEvent: &payload.MessageCreateEvent{},
		},
	})
	if err != nil {
		t.Fatalf("encode success event: %v", err)
	}
	return jsonResponse(fmt.Sprintf(`{"data":{"xchat_send_create_message_event":{"encoded_message_event":%q}}}`, encoded))
}

// buildKeyChangeResponse builds the conversation data JSON that rotates the
// conversation key to newVersion, wrapped for the store's decryption key.
func buildKeyChangeResponse(t *testing.T, store *memoryKeyStore, newVersion string) string {
	t.Helper()
	store.mu.Lock()
	signingKey := store.signingKey
	store.mu.Unlock()
	if signingKey == nil || signingKey.DecryptKey == nil {
		t.Fatal("store signing key is not configured")
	}

	newKey := make([]byte, 32)
	for i := range newKey {
		newKey[i] = byte(i + 7)
	}
	spki, err := crypto.EncodePublicKeySPKI(&signingKey.DecryptKey.PublicKey)
	if err != nil {
		t.Fatalf("encode decrypt public key: %v", err)
	}
	wrapped, err := crypto.WrapConversationKey(newKey, spki)
	if err != nil {
		t.Fatalf("wrap conversation key: %v", err)
	}

	conversationID := resendTestConversationID
	createdAt := "1781660395599"
	evt := &payload.MessageEvent{
		ConversationId: &conversationID,
		CreatedAtMsec:  &createdAt,
		Detail: &payload.MessageEventDetail{
			ConversationKeyChangeEvent: &payload.ConversationKeyChangeEvent{
				ConversationKeyVersion: &newVersion,
				ConversationParticipantKeys: []*payload.ConversationParticipantKey{{
					UserId:                   ptr.Ptr(resendTestUserID),
					EncryptedConversationKey: &wrapped,
				}},
			},
		},
	}
	raw, err := payload.Encode(evt)
	if err != nil {
		t.Fatalf("encode key change event: %v", err)
	}
	encoded := base64.StdEncoding.EncodeToString(raw)
	return fmt.Sprintf(
		`{"data":{"get_inbox_page_conversation_data":{"items":[{"conversation_detail":{"conversation_id":%q},"latest_conversation_key_change_events":[%q]}]}}}`,
		conversationID, encoded,
	)
}

func emptyConversationDataResponse() string {
	return fmt.Sprintf(
		`{"data":{"get_inbox_page_conversation_data":{"items":[{"conversation_detail":{"conversation_id":%q}}]}}}`,
		resendTestConversationID,
	)
}

func seedResendTestStore(t *testing.T) (*memoryKeyStore, *sendRoundTripper, *Client) {
	t.Helper()
	store := newMemoryKeyStore()
	store.setKey(resendTestOldKeyVersion, []byte("0123456789abcdef0123456789abcdef"))

	decryptKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate decrypt key: %v", err)
	}
	signingKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate signing key: %v", err)
	}
	decryptScalar := make([]byte, 32)
	decryptKey.D.FillBytes(decryptScalar)
	signingScalar := make([]byte, 32)
	signingKey.D.FillBytes(signingScalar)
	store.signingKey = &crypto.SigningKeyPair{
		UserID:        resendTestUserID,
		KeyVersion:    "1781660395506",
		SigningKey:    signingKey,
		DecryptKey:    decryptKey,
		SigningKeyB64: base64.StdEncoding.EncodeToString(signingScalar),
		DecryptKeyB64: base64.StdEncoding.EncodeToString(decryptScalar),
	}

	rt := &sendRoundTripper{}
	client := NewClient(cookies.NewCookies(nil), store, zerolog.Nop())
	client.SetCurrentUserID(resendTestUserID)
	client.HTTP = &http.Client{Transport: rt}
	return store, rt, client
}

func resendTestMessageID(index int) string {
	return fmt.Sprintf("00000000-0000-4000-8000-%012d", index)
}

func requireSendFailureType(t *testing.T, err error, want payload.FailureType) {
	t.Helper()
	var failure XChatSendFailure
	if !errors.As(err, &failure) {
		t.Fatalf("error %v is not an XChatSendFailure", err)
	}
	if failure.Type != want {
		t.Fatalf("failure type = %d, want %d", failure.Type, want)
	}
}

// TestStaleKeyResendUsesRefreshedVersion verifies A1: after a stale-key
// rejection and a successful refresh, the message is resent once with the new
// key version and the returned response is the resend's response.
func TestStaleKeyResendUsesRefreshedVersion(t *testing.T) {
	store, rt, client := seedResendTestStore(t)
	rt.sendHook = func(_ *http.Request, _ *payload.SendMessageMutationPayload, attempt int) (*http.Response, error) {
		if attempt == 1 {
			return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
		}
		return sendSuccessResponse(t, "2077000000000000001"), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		store.setKey(resendTestNewKeyVersion, []byte("fedcba9876543210fedcba9876543210"))
		return jsonResponse(buildKeyChangeResponse(t, store, resendTestNewKeyVersion)), nil
	}

	msgID := resendTestMessageID(1)
	resp, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	if err != nil {
		t.Fatalf("SendEncryptedMessage() error = %v", err)
	}
	if resp == nil || resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent == "" {
		t.Fatal("resend response is empty")
	}
	evt, err := DecodeSendMessageMutationMessageEvent(resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent)
	if err != nil {
		t.Fatalf("decode resend response: %v", err)
	}
	if got := ptr.Val(evt.SequenceId); got != "2077000000000000001" {
		t.Fatalf("response sequence = %q, want the resend's sequence", got)
	}

	subs := rt.submissionsFor(msgID)
	if len(subs) != 2 {
		t.Fatalf("submissions = %d, want 2", len(subs))
	}
	if subs[0].keyVersion != resendTestOldKeyVersion {
		t.Fatalf("first submission key version = %q, want old version", subs[0].keyVersion)
	}
	if subs[1].keyVersion != resendTestNewKeyVersion {
		t.Fatalf("resend key version = %q, want refreshed version", subs[1].keyVersion)
	}
	if store.latestVersion() != resendTestNewKeyVersion {
		t.Fatalf("store latest version = %q", store.latestVersion())
	}
}

// TestStaleKeyRefreshFailureAbortsWithoutSecondSubmit verifies A3: when the key
// refresh fails, the send terminates and only one submission is made, while the
// original server rejection is preserved.
func TestStaleKeyRefreshFailureAbortsWithoutSecondSubmit(t *testing.T) {
	previousRetryDelay := HTTPRetryBaseDelay
	HTTPRetryBaseDelay = time.Millisecond
	defer func() { HTTPRetryBaseDelay = previousRetryDelay }()

	_, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("boom")),
		}, nil
	}

	msgID := resendTestMessageID(2)
	resp, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	if err == nil {
		t.Fatal("expected send to fail when key refresh fails")
	}
	if resp != nil {
		t.Fatal("expected no response when key refresh fails")
	}
	requireSendFailureType(t, err, payload.FailureTypeNonLatestCkeyVersion)
	if subs := rt.submissionsFor(msgID); len(subs) != 1 {
		t.Fatalf("submissions = %d, want exactly 1 (no resend)", len(subs))
	}
}

// TestStaleKeyUnchangedVersionAborts verifies A2: when the refresh succeeds but
// the key version does not change, no resend happens and the original failure
// reason is returned.
func TestStaleKeyUnchangedVersionAborts(t *testing.T) {
	_, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		// Valid response, but no key rotation events.
		return jsonResponse(emptyConversationDataResponse()), nil
	}

	msgID := resendTestMessageID(3)
	_, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	if err == nil {
		t.Fatal("expected send to fail when key version is unchanged")
	}
	requireSendFailureType(t, err, payload.FailureTypeNonLatestCkeyVersion)
	if subs := rt.submissionsFor(msgID); len(subs) != 1 {
		t.Fatalf("submissions = %d, want exactly 1 (no resend)", len(subs))
	}
}

// TestStaleKeyNonVersionFailureDoesNotRefresh verifies the resend boundary only
// opens for NonLatestCkeyVersion, not for other retriable failures.
func TestStaleKeyNonVersionFailureDoesNotRefresh(t *testing.T) {
	_, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeGenericError), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		t.Fatal("conversation keys must not be refreshed for non-version failures")
		return nil, nil
	}

	msgID := resendTestMessageID(4)
	_, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	requireSendFailureType(t, err, payload.FailureTypeGenericError)
	if subs := rt.submissionsFor(msgID); len(subs) != 1 {
		t.Fatalf("submissions = %d, want exactly 1", len(subs))
	}
}

// TestConcurrentStaleKeyResendsAreIsolated verifies A4: concurrent sends for the
// same conversation each resend with the refreshed version and each receives its
// own response, with no version overwrite or result cross-talk.
func TestConcurrentStaleKeyResendsAreIsolated(t *testing.T) {
	store, rt, client := seedResendTestStore(t)

	// Barrier: both first attempts must be in flight together before either
	// gets its stale-key rejection.
	var firstAttempts sync.WaitGroup
	firstAttempts.Add(2)
	rt.sendHook = func(_ *http.Request, pl *payload.SendMessageMutationPayload, attempt int) (*http.Response, error) {
		if attempt == 1 {
			firstAttempts.Done()
			firstAttempts.Wait()
			return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
		}
		return sendSuccessResponse(t, "seq-"+pl.Variables.MessageID), nil
	}
	var rotateOnce sync.Once
	rt.convHook = func(*http.Request) (*http.Response, error) {
		rotateOnce.Do(func() {
			store.setKey(resendTestNewKeyVersion, []byte("fedcba9876543210fedcba9876543210"))
		})
		return jsonResponse(buildKeyChangeResponse(t, store, resendTestNewKeyVersion)), nil
	}

	ids := []string{resendTestMessageID(10), resendTestMessageID(11)}
	type sendResult struct {
		id   string
		resp *response.SendMessageMutationResponse
		err  error
	}
	results := make(chan sendResult, len(ids))
	for _, id := range ids {
		go func(id string) {
			resp, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
				ConversationID: resendTestConversationID,
				MessageID:      id,
				Text:           "hello",
			})
			results <- sendResult{id: id, resp: resp, err: err}
		}(id)
	}

	for range ids {
		res := <-results
		if res.err != nil {
			t.Fatalf("send %s error = %v", res.id, res.err)
		}
		if res.resp == nil || res.resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent == "" {
			t.Fatalf("send %s returned an empty response", res.id)
		}
		evt, err := DecodeSendMessageMutationMessageEvent(res.resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent)
		if err != nil {
			t.Fatalf("decode response for %s: %v", res.id, err)
		}
		if want := "seq-" + res.id; ptr.Val(evt.SequenceId) != want {
			t.Fatalf("send %s got sequence %q, want its own %q", res.id, ptr.Val(evt.SequenceId), want)
		}
	}

	for _, id := range ids {
		subs := rt.submissionsFor(id)
		if len(subs) != 2 {
			t.Fatalf("send %s submissions = %d, want 2", id, len(subs))
		}
		if subs[0].keyVersion != resendTestOldKeyVersion || subs[1].keyVersion != resendTestNewKeyVersion {
			t.Fatalf("send %s key versions = %q, %q; want old then new", id, subs[0].keyVersion, subs[1].keyVersion)
		}
	}
}

// TestBaselineSendNoConflictSingleSubmit verifies A7: an ordinary encrypted send
// with no version conflict submits exactly once with the current key version.
func TestBaselineSendNoConflictSingleSubmit(t *testing.T) {
	_, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendSuccessResponse(t, "2077000000000000009"), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		t.Fatal("keys must not be refreshed when the send succeeds")
		return nil, nil
	}

	msgID := resendTestMessageID(7)
	resp, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	if err != nil {
		t.Fatalf("SendEncryptedMessage() error = %v", err)
	}
	evt, err := DecodeSendMessageMutationMessageEvent(resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent)
	if err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got := ptr.Val(evt.SequenceId); got != "2077000000000000009" {
		t.Fatalf("response sequence = %q", got)
	}
	subs := rt.submissionsFor(msgID)
	if len(subs) != 1 {
		t.Fatalf("submissions = %d, want 1", len(subs))
	}
	if subs[0].keyVersion != resendTestOldKeyVersion {
		t.Fatalf("submission key version = %q, want current version", subs[0].keyVersion)
	}
}

// TestSecondStaleFailureDoesNotRefreshAgain verifies the resend is bounded to a
// single refresh: if the resent message is rejected as stale again, the failure
// is returned without another refresh or submission.
func TestSecondStaleFailureDoesNotRefreshAgain(t *testing.T) {
	store, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
	}
	refreshCount := 0
	rt.convHook = func(*http.Request) (*http.Response, error) {
		refreshCount++
		if refreshCount > 1 {
			t.Fatal("keys must not be refreshed a second time for one send")
		}
		// Rotate one new key per refresh so the first resend already uses a
		// different version; it then fails stale again.
		store.setKey(resendTestNewKeyVersion, []byte("fedcba9876543210fedcba9876543210"))
		return jsonResponse(buildKeyChangeResponse(t, store, resendTestNewKeyVersion)), nil
	}

	msgID := resendTestMessageID(8)
	_, err := client.SendEncryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	requireSendFailureType(t, err, payload.FailureTypeNonLatestCkeyVersion)
	subs := rt.submissionsFor(msgID)
	if len(subs) != 2 {
		t.Fatalf("submissions = %d, want 2 (initial + one resend)", len(subs))
	}
	if refreshCount != 1 {
		t.Fatalf("refresh count = %d, want 1", refreshCount)
	}
}

// TestPlaintextSendDoesNotRefreshOnStaleFailure documents that the stale-key
// refresh/resend only applies to store-backed encrypted sends. A plaintext send
// that somehow reports NonLatestCkeyVersion is returned as-is, because it never
// used a conversation key to begin with.
func TestPlaintextSendDoesNotRefreshOnStaleFailure(t *testing.T) {
	_, rt, client := seedResendTestStore(t)
	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
	}
	rt.convHook = func(*http.Request) (*http.Response, error) {
		t.Fatal("plaintext sends must not refresh conversation keys")
		return nil, nil
	}

	msgID := resendTestMessageID(9)
	_, err := client.SendUnencryptedMessage(context.Background(), SendEncryptedMessageOpts{
		ConversationID: resendTestConversationID,
		MessageID:      msgID,
		Text:           "hello",
	})
	requireSendFailureType(t, err, payload.FailureTypeNonLatestCkeyVersion)
	if subs := rt.submissionsFor(msgID); len(subs) != 1 {
		t.Fatalf("submissions = %d, want exactly 1 (no resend for plaintext)", len(subs))
	}
}

// TestStaleKeyResendCancellation verifies A6: cancelling the context while the
// key refresh is in flight makes the send return a cancellation error promptly.
func TestStaleKeyResendCancellation(t *testing.T) {
	_, rt, client := seedResendTestStore(t)
	refreshStarted := make(chan struct{}, 1)
	var once sync.Once

	rt.sendHook = func(*http.Request, *payload.SendMessageMutationPayload, int) (*http.Response, error) {
		return sendFailureResponse(t, payload.FailureTypeNonLatestCkeyVersion), nil
	}
	rt.convHook = func(req *http.Request) (*http.Response, error) {
		once.Do(func() { refreshStarted <- struct{}{} })
		<-req.Context().Done()
		return nil, req.Context().Err()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	msgID := resendTestMessageID(5)
	done := make(chan error, 1)
	go func() {
		_, err := client.SendEncryptedMessage(ctx, SendEncryptedMessageOpts{
			ConversationID: resendTestConversationID,
			MessageID:      msgID,
			Text:           "hello",
		})
		done <- err
	}()

	select {
	case <-refreshStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("key refresh did not start")
	}
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send did not return after context cancellation")
	}

	if subs := rt.submissionsFor(msgID); len(subs) != 1 {
		t.Fatalf("submissions = %d, want exactly 1 (no resend after cancel)", len(subs))
	}
}
