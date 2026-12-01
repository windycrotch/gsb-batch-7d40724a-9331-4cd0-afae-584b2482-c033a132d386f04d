package v1

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/microcloud-cluster-manager/internal/app/management-api/core/auth"
	"github.com/canonical/microcloud-cluster-manager/internal/app/management-api/core/cluster_link"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/api/models/v1"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/config"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/database/store"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/request"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/types"
	"github.com/gorilla/mux"
)

// stubSessionCredentials is a memberSessionCredentials fake for handler tests; the real provider is
// *auth.SessionCredentialsProvider installed by the OIDC middleware.
type stubSessionCredentials struct {
	accessToken  string
	userSecret   string
	refreshCount atomic.Int32
}

func (s *stubSessionCredentials) GetAccessToken() (string, error) { return s.accessToken, nil }
func (s *stubSessionCredentials) GetUserSecret() (string, error)  { return s.userSecret, nil }
func (s *stubSessionCredentials) RefreshSessionTokens(context.Context) (string, error) {
	s.refreshCount.Add(1)
	return s.accessToken, nil
}

// tunnelStub is a local stand-in for a cluster connector member reached through a tunnel. It serves the
// LXD-style JSON envelope used by requestClusterMemberContext and records every mutating call.
type tunnelStub struct {
	t *testing.T

	mu sync.Mutex

	// links is the cluster link state exposed at /1.0/cluster-links (source items and target reverse links).
	links map[string]api.ClusterLink
	// identities is the target TLS identity store at /auth/identities.
	identities []api.Identity
	// fingerprint is reported by the source /info endpoint.
	fingerprint string

	getCollection  atomic.Int32
	getItem        atomic.Int32
	deleteItem     atomic.Int32
	getInfo        atomic.Int32
	getIdentities  atomic.Int32
	deleteIdentity atomic.Int32

	lastDeletedItem string
	lastDeletedID   string

	// itemDeleteStatus, when non-zero, makes DELETE /1.0/cluster-links/{name} answer with that HTTP status.
	itemDeleteStatus int
	// identityDeleteStatus, when non-zero, makes DELETE /auth/identities/tls/{id} answer with that status.
	identityDeleteStatus int

	// itemDeleteHook, when set, runs inside the item DELETE handler (it may block on a gate).
	itemDeleteHook func(name string) int
	// identityDeleteHook, when set, runs inside the identity DELETE handler.
	identityDeleteHook func(id string) int
}

func newTunnelStub(t *testing.T) *tunnelStub {
	t.Helper()
	return &tunnelStub{
		t:     t,
		links: make(map[string]api.ClusterLink),
	}
}

func (s *tunnelStub) addLink(link api.ClusterLink) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.links[link.Name] = link
}

func (s *tunnelStub) addIdentity(identity api.Identity) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.identities = append(s.identities, identity)
}

func (s *tunnelStub) linkNames() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	names := make([]string, 0, len(s.links))
	for name := range s.links {
		names = append(names, name)
	}
	return names
}

func (s *tunnelStub) identityCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.identities)
}

func lxdSyncEnvelope(w http.ResponseWriter, status int, metadata any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":        "sync",
		"status":      "Success",
		"status_code": status,
		"metadata":    metadata,
	})
}

func lxdErrorEnvelope(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":       "error",
		"error":      message,
		"error_code": status,
	})
}

// ServeHTTP implements the connector endpoints the cleanup flow calls.
func (s *tunnelStub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path

	// LXD-proxied calls ("/info", "/auth/identities/...") are addressed through the connector's
	// /1.0/remote-cluster/{cluster} prefix by sendToClusterMemberContext. Each stub represents one
	// cluster, so strip that scope segment and route the underlying LXD path.
	if strings.HasPrefix(path, "/1.0/remote-cluster/") {
		rest := strings.TrimPrefix(path, "/1.0/remote-cluster/")
		if idx := strings.IndexByte(rest, '/'); idx >= 0 {
			path = rest[idx:]
		} else {
			path = "/"
		}
	}

	switch {
	case path == "/info" && r.Method == http.MethodGet:
		s.getInfo.Add(1)
		lxdSyncEnvelope(w, http.StatusOK, api.Server{
			Environment: api.ServerEnvironment{CertificateFingerprint: s.fingerprint},
		})
		return

	case path == "/auth/identities" && r.Method == http.MethodGet:
		s.getIdentities.Add(1)
		s.mu.Lock()
		identities := append([]api.Identity(nil), s.identities...)
		s.mu.Unlock()
		lxdSyncEnvelope(w, http.StatusOK, identities)
		return

	case strings.HasPrefix(path, "/auth/identities/tls/") && r.Method == http.MethodDelete:
		s.deleteIdentity.Add(1)
		id, err := url.PathUnescape(strings.TrimPrefix(path, "/auth/identities/tls/"))
		if err != nil {
			lxdErrorEnvelope(w, http.StatusBadRequest, "bad identity id")
			return
		}
		s.mu.Lock()
		s.lastDeletedID = id
		status := s.identityDeleteStatus
		s.mu.Unlock()

		if s.identityDeleteHook != nil {
			if hookStatus := s.identityDeleteHook(id); hookStatus != 0 {
				lxdErrorEnvelope(w, hookStatus, "injected identity delete failure")
				return
			}
		}
		if status != 0 {
			lxdErrorEnvelope(w, status, "injected identity delete failure")
			return
		}

		s.mu.Lock()
		kept := s.identities[:0]
		for _, identity := range s.identities {
			if identity.Identifier != id {
				kept = append(kept, identity)
			}
		}
		s.identities = kept
		s.mu.Unlock()
		lxdSyncEnvelope(w, http.StatusOK, nil)
		return

	case path == "/1.0/cluster-links" && r.Method == http.MethodGet:
		s.getCollection.Add(1)
		s.mu.Lock()
		links := make([]api.ClusterLink, 0, len(s.links))
		for _, link := range s.links {
			links = append(links, link)
		}
		s.mu.Unlock()
		lxdSyncEnvelope(w, http.StatusOK, links)
		return

	case strings.HasPrefix(path, "/1.0/cluster-links/"):
		name, err := url.PathUnescape(strings.TrimPrefix(path, "/1.0/cluster-links/"))
		if err != nil {
			lxdErrorEnvelope(w, http.StatusBadRequest, "bad link name")
			return
		}

		switch r.Method {
		case http.MethodGet:
			s.getItem.Add(1)
			s.mu.Lock()
			link, ok := s.links[name]
			s.mu.Unlock()
			if !ok {
				lxdErrorEnvelope(w, http.StatusNotFound, "cluster link not found")
				return
			}
			lxdSyncEnvelope(w, http.StatusOK, link)
			return

		case http.MethodDelete:
			s.deleteItem.Add(1)
			s.mu.Lock()
			s.lastDeletedItem = name
			status := s.itemDeleteStatus
			s.mu.Unlock()

			if s.itemDeleteHook != nil {
				if hookStatus := s.itemDeleteHook(name); hookStatus != 0 {
					lxdErrorEnvelope(w, hookStatus, "injected link delete failure")
					return
				}
			}
			if status != 0 {
				lxdErrorEnvelope(w, status, "injected link delete failure")
				return
			}

			s.mu.Lock()
			delete(s.links, name)
			s.mu.Unlock()
			lxdSyncEnvelope(w, http.StatusOK, nil)
			return
		}
	}

	lxdErrorEnvelope(w, http.StatusNotFound, "stub route not found: "+r.Method+" "+path)
}

// generateTestCertPEM creates a self-signed certificate valid for 127.0.0.1/localhost so the management
// API's TLS client trusts the local stub servers with the normal verification path.
func generateTestCertPEM(t *testing.T, commonName string) (certPEM, keyPEM []byte) {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}

	tmpl := x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.IPv6loopback},
	}

	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}

	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	return certPEM, keyPEM
}

// startTLSStub starts the stub over TLS using the shared test certificate and returns the server and the
// CertInfo the management API config must use to trust it.
func startTLSStub(t *testing.T, stub *tunnelStub, certPEM, keyPEM []byte) *httptest.Server {
	t.Helper()

	tlsCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("tls key pair: %v", err)
	}

	server := httptest.NewUnstartedServer(stub)
	server.TLS = &tls.Config{Certificates: []tls.Certificate{tlsCert}, MinVersion: tls.VersionTLS12}
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

// linkHTTPHarness wires the real cluster-link handlers to two local TLS tunnel stubs and an in-memory
// cluster set, replacing only the database cluster loader and the process-wide deletion coordinator.
type linkHTTPHarness struct {
	t        *testing.T
	rc       types.RouteConfig
	creds    *stubSessionCredentials
	source   *tunnelStub
	target   *tunnelStub
	srcSrv   *httptest.Server
	tgtSrv   *httptest.Server
	clusters []store.RemoteClusterWithDetail

	oldLoader  func(types.RouteConfig, *http.Request) ([]store.RemoteClusterWithDetail, error)
	oldManager *cluster_link.DeletionManager
}

func newLinkHTTPHarness(t *testing.T) *linkHTTPHarness {
	t.Helper()

	certPEM, keyPEM := generateTestCertPEM(t, "tunnel-stub-ca")
	caCert, err := shared.ParseCert(certPEM)
	if err != nil {
		t.Fatalf("parse stub CA: %v", err)
	}
	stubTLSCert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("stub tls pair: %v", err)
	}
	connectorCert := shared.NewCertInfo(stubTLSCert, caCert, nil)

	mgmtCertPEM, mgmtKeyPEM := generateTestCertPEM(t, "management-api-test")
	mgmtTLSCert, err := tls.X509KeyPair(mgmtCertPEM, mgmtKeyPEM)
	if err != nil {
		t.Fatalf("management tls pair: %v", err)
	}
	mgmtCACert, err := shared.ParseCert(mgmtCertPEM)
	if err != nil {
		t.Fatalf("parse management CA: %v", err)
	}
	managementCert := shared.NewCertInfo(mgmtTLSCert, mgmtCACert, nil)

	source := newTunnelStub(t)
	target := newTunnelStub(t)
	srcSrv := startTLSStub(t, source, certPEM, keyPEM)
	tgtSrv := startTLSStub(t, target, certPEM, keyPEM)

	h := &linkHTTPHarness{
		t:      t,
		creds:  &stubSessionCredentials{accessToken: "test-access-token", userSecret: "test-user-secret"},
		source: source,
		target: target,
		srcSrv: srcSrv,
		tgtSrv: tgtSrv,
		rc: types.RouteConfig{
			Env: &config.Config{
				ManagementAPICert:    managementCert,
				ClusterConnectorCert: connectorCert,
				WriteTimeout:         30,
			},
		},
		clusters: []store.RemoteClusterWithDetail{
			{ID: 1, Name: "alpha", ClusterUUID: "source-uuid", TunnelManagerMemberURL: srcSrv.URL, LXDURL: "https://alpha.example:8443"},
			{ID: 2, Name: "beta", ClusterUUID: "target-uuid", TunnelManagerMemberURL: tgtSrv.URL, LXDURL: "https://beta.example:8443"},
		},
	}

	h.oldLoader = remoteClustersLoader
	remoteClustersLoader = func(_ types.RouteConfig, _ *http.Request) ([]store.RemoteClusterWithDetail, error) {
		return h.clusters, nil
	}
	t.Cleanup(func() { remoteClustersLoader = h.oldLoader })

	h.oldManager = cluster_link.DefaultDeletionManager
	cluster_link.DefaultDeletionManager = cluster_link.NewDeletionManager()
	t.Cleanup(func() { cluster_link.DefaultDeletionManager = h.oldManager })

	return h
}

// requestWithAuth builds an HTTP request carrying the stub session credentials and mux path vars.
func (h *linkHTTPHarness) requestWithAuth(method, target string, vars map[string]string, ctx context.Context) *http.Request {
	h.t.Helper()
	if ctx == nil {
		ctx = context.Background()
	}
	req := httptest.NewRequestWithContext(ctx, method, target, nil)
	if len(vars) > 0 {
		req = mux.SetURLVars(req, vars)
	}
	req = req.WithContext(context.WithValue(req.Context(), auth.SessionCredentialsProviderKey, h.creds))
	return req
}

// deleteLink invokes the DELETE /1.0/cluster-links/{name}?cluster=source&cleanupTarget=true handler.
func (h *linkHTTPHarness) deleteLink(ctx context.Context, sourceName, linkName string) *httptest.ResponseRecorder {
	h.t.Helper()
	target := "/1.0/cluster-links/" + url.PathEscape(linkName) + "?cluster=" + url.QueryEscape(sourceName) + "&cleanupTarget=true"
	req := h.requestWithAuth(http.MethodDelete, target, map[string]string{request.ClusterLinkNameParam: linkName}, ctx)
	rec := httptest.NewRecorder()
	_ = clusterLinkDelete(h.rc)(rec, req)
	return rec
}

// listLinks invokes the GET /1.0/cluster-links handler for the given scope and decodes the list envelope.
func (h *linkHTTPHarness) listLinks(scopeQuery string) models.ClusterLinkList {
	h.t.Helper()
	req := h.requestWithAuth(http.MethodGet, "/1.0/cluster-links?"+scopeQuery, nil, nil)
	rec := httptest.NewRecorder()
	if err := clusterLinksGet(h.rc)(rec, req); err != nil {
		h.t.Fatalf("list handler returned error: %v", err)
	}
	if rec.Code != http.StatusOK {
		h.t.Fatalf("list returned status %d body %s", rec.Code, rec.Body.String())
	}

	var envelope struct {
		Metadata json.RawMessage `json:"metadata"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &envelope); err != nil {
		h.t.Fatalf("decode list envelope: %v (body %s)", err, rec.Body.String())
	}
	var list models.ClusterLinkList
	if err := json.Unmarshal(envelope.Metadata, &list); err != nil {
		h.t.Fatalf("decode list metadata: %v", err)
	}
	return list
}

func waitForHTTPCondition(t *testing.T, timeout time.Duration, condition func() bool, message string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", message)
}

// TestClusterLinkDeleteHTTP_Bidirectional covers A1 through the real management handler and TLS stubs.
func TestClusterLinkDeleteHTTP_Bidirectional(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})

	rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 delete, got %d: %s", rec.Code, rec.Body.String())
	}

	if got := h.target.deleteItem.Load(); got != 1 {
		t.Errorf("expected exactly one reverse-link DELETE on the target stub, got %d", got)
	}
	if h.target.lastDeletedItem != "reverse-on-beta" {
		t.Errorf("expected reverse link %q deleted on target, got %q", "reverse-on-beta", h.target.lastDeletedItem)
	}
	if got := h.source.deleteItem.Load(); got != 1 || h.source.lastDeletedItem != "alpha-beta" {
		t.Errorf("expected one source link DELETE of alpha-beta, got calls=%d last=%q", h.source.deleteItem.Load(), h.source.lastDeletedItem)
	}
	if got := h.target.deleteIdentity.Load(); got != 0 {
		t.Errorf("bidirectional cleanup must not delete identities, got %d", got)
	}
	if got := h.source.getInfo.Load(); got != 0 {
		t.Errorf("bidirectional cleanup must not fetch /info, got %d", got)
	}
	if len(h.source.linkNames()) != 0 || len(h.target.linkNames()) != 0 {
		t.Errorf("both sides should be empty, source=%v target=%v", h.source.linkNames(), h.target.linkNames())
	}

	// The list entry point must report neither link on either side.
	sourceList := h.listLinks("cluster=alpha")
	if len(sourceList.ClusterLinks) != 0 || len(sourceList.Errors) != 0 {
		t.Errorf("source list should be empty without errors, got %+v", sourceList)
	}
	targetList := h.listLinks("cluster=beta")
	if len(targetList.ClusterLinks) != 0 || len(targetList.Errors) != 0 {
		t.Errorf("target list should be empty without errors, got %+v", targetList)
	}
	allList := h.listLinks("all-clusters=true")
	if len(allList.ClusterLinks) != 0 || len(allList.Errors) != 0 {
		t.Errorf("fleet list should be empty without errors, got %+v", allList)
	}
}

// TestClusterLinkDeleteHTTP_Unidirectional covers A7: the target TLS identity is removed, not a reverse link.
func TestClusterLinkDeleteHTTP_Unidirectional(t *testing.T) {
	h := newLinkHTTPHarness(t)

	certPEM, _ := generateTestCertPEM(t, "source-cluster-cert")
	fingerprint, err := shared.CertFingerprintStr(string(certPEM))
	if err != nil {
		t.Fatalf("fingerprint: %v", err)
	}
	h.source.fingerprint = fingerprint

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta-uni", Type: api.ClusterLinkTypeUnidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addIdentity(api.Identity{
		Identifier: fingerprint,
		Type:       api.IdentityTypeCertificateClusterLink,
	})

	rec := h.deleteLink(context.Background(), "alpha", "alpha-beta-uni")
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 unidirectional delete, got %d: %s", rec.Code, rec.Body.String())
	}

	if got := h.target.deleteIdentity.Load(); got != 1 {
		t.Errorf("expected exactly one identity DELETE, got %d", got)
	}
	if h.target.lastDeletedID != fingerprint {
		t.Errorf("expected identity %q deleted, got %q", fingerprint, h.target.lastDeletedID)
	}
	if got := h.target.deleteItem.Load(); got != 0 {
		t.Errorf("unidirectional cleanup must not DELETE a reverse cluster link, got %d item deletes", got)
	}
	if got := h.source.getInfo.Load(); got != 1 {
		t.Errorf("expected one source /info call for the certificate fingerprint, got %d", got)
	}
	if got := h.target.getIdentities.Load(); got != 1 {
		t.Errorf("expected one target identity list, got %d", got)
	}
	if h.target.identityCount() != 0 {
		t.Errorf("target identity should be removed, remaining %d", h.target.identityCount())
	}
	if got := h.source.deleteItem.Load(); got != 1 {
		t.Errorf("expected source link deleted once, got %d", h.source.deleteItem.Load())
	}
}

// TestClusterLinkDeleteHTTP_Peer500KeepsSourceAndRetry covers A2 plus retry through the HTTP entry.
func TestClusterLinkDeleteHTTP_Peer500KeepsSourceAndRetry(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})
	h.target.itemDeleteStatus = http.StatusInternalServerError

	rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 when peer cleanup fails, got %d: %s", rec.Code, rec.Body.String())
	}

	if len(h.source.linkNames()) != 1 {
		t.Fatalf("source link must remain after peer 500, got %v", h.source.linkNames())
	}
	if h.target.deleteItem.Load() != 1 {
		t.Errorf("expected one attempted target delete, got %d", h.target.deleteItem.Load())
	}

	// The list endpoint still shows the source link as available after the failed attempt.
	list := h.listLinks("cluster=alpha")
	if len(list.ClusterLinks) != 1 || list.ClusterLinks[0].Link.Name != "alpha-beta" {
		t.Fatalf("source link should still be listed after failure, got %+v", list.ClusterLinks)
	}

	// Retry after the peer recovers: the terminal-failed coordinator record starts a fresh resumable run.
	h.target.itemDeleteStatus = 0
	rec = h.deleteLink(context.Background(), "alpha", "alpha-beta")
	if rec.Code != http.StatusOK {
		t.Fatalf("retry expected 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if len(h.source.linkNames()) != 0 {
		t.Errorf("source link should be removed after retry, got %v", h.source.linkNames())
	}
	if h.target.deleteItem.Load() != 2 {
		t.Errorf("expected one target delete per attempt (2 total), got %d", h.target.deleteItem.Load())
	}
}

// TestClusterLinkDeleteHTTP_Peer404IsDone covers A3 through the real adapter.
func TestClusterLinkDeleteHTTP_Peer404IsDone(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	// The reverse link is listed but its DELETE answers 404 (already removed on the peer).
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})
	h.target.itemDeleteStatus = http.StatusNotFound

	rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
	if rec.Code != http.StatusOK {
		t.Fatalf("peer 404 must be treated as completed, got %d: %s", rec.Code, rec.Body.String())
	}
	if h.source.deleteItem.Load() != 1 {
		t.Errorf("source link should still be deleted after peer 404, calls=%d", h.source.deleteItem.Load())
	}
	if len(h.source.linkNames()) != 0 {
		t.Errorf("source link should be gone, got %v", h.source.linkNames())
	}
}

// TestClusterLinkDeleteHTTP_ConcurrentSingleCleanup covers A4 through concurrent HTTP handler calls.
func TestClusterLinkDeleteHTTP_ConcurrentSingleCleanup(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	h.target.itemDeleteHook = func(string) int {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return 0
	}

	type result struct {
		code int
		err  error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	for i := 0; i < 2; i++ {
		go func() {
			<-start
			rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
			results <- result{code: rec.Code}
		}()
	}
	close(start)

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("target cleanup was never reached")
	}

	// The coordinator must have exactly one active operation and the second request must be coalesced.
	key := cluster_link.DeletionKey("alpha", "alpha-beta")
	waitForHTTPCondition(t, time.Second, func() bool { return cluster_link.DefaultDeletionManager.IsActive(key) }, "active coordinated deletion")

	close(release)

	for i := 0; i < 2; i++ {
		select {
		case res := <-results:
			if res.code != http.StatusOK {
				t.Errorf("concurrent delete %d returned status %d", i, res.code)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("concurrent delete %d did not finish", i)
		}
	}

	if got := h.target.deleteItem.Load(); got != 1 {
		t.Fatalf("target reverse DELETE must happen at most once, got %d", got)
	}
	if got := h.source.deleteItem.Load(); got != 1 {
		t.Fatalf("source DELETE must happen once, got %d", got)
	}
	if len(h.source.linkNames()) != 0 || len(h.target.linkNames()) != 0 {
		t.Errorf("both sides should converge to empty, source=%v target=%v", h.source.linkNames(), h.target.linkNames())
	}
}

// TestClusterLinkDeleteHTTP_CancelAndRetry covers A5 through real HTTP requests and the coordinator.
func TestClusterLinkDeleteHTTP_CancelAndRetry(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})

	// Block the SOURCE delete after the target cleanup has already completed.
	sourceDeleteStarted := make(chan struct{}, 1)
	releaseSourceDelete := make(chan struct{})
	h.source.itemDeleteHook = func(string) int {
		select {
		case sourceDeleteStarted <- struct{}{}:
		default:
		}
		<-releaseSourceDelete
		return 0
	}

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	firstDone := make(chan struct{}, 1)
	var firstCode int
	go func() {
		rec := h.deleteLink(firstCtx, "alpha", "alpha-beta")
		firstCode = rec.Code
		close(firstDone)
	}()

	select {
	case <-sourceDeleteStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("source delete never started")
	}
	if got := h.target.deleteItem.Load(); got != 1 {
		t.Fatalf("target cleanup should already have run once, got %d", got)
	}

	// Simulate the user cancelling the first request (browser abort / server timeout).
	cancelFirst()
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("cancelled first request did not return")
	}
	t.Logf("cancelled first request recorded status %d", firstCode)

	key := cluster_link.DeletionKey("alpha", "alpha-beta")
	waitForHTTPCondition(t, time.Second, func() bool { return cluster_link.DefaultDeletionManager.IsActive(key) }, "operation remains claimed after cancellation")

	// Retry the same deletion: it joins the running operation rather than re-running peer cleanup.
	retryDone := make(chan int, 1)
	go func() {
		rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
		retryDone <- rec.Code
	}()

	waitForHTTPCondition(t, time.Second, func() bool {
		stage, ok := cluster_link.DefaultDeletionManager.Stage(key)
		return ok && stage == cluster_link.DeletionStageTargetCleaned
	}, "operation reached target-cleaned stage while source delete is blocked")

	close(releaseSourceDelete)

	select {
	case code := <-retryDone:
		if code != http.StatusOK {
			t.Fatalf("retry expected 200, got %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("retry did not complete")
	}

	waitForHTTPCondition(t, time.Second, func() bool { return !cluster_link.DefaultDeletionManager.IsActive(key) }, "operation finished after retry")

	if got := h.target.deleteItem.Load(); got != 1 {
		t.Errorf("retry must not repeat the target reverse DELETE, total=%d", got)
	}
	if got := h.source.deleteItem.Load(); got != 1 {
		t.Errorf("source DELETE must run exactly once, total=%d", got)
	}
	if len(h.source.linkNames()) != 0 {
		t.Errorf("source link should be removed, remaining %v", h.source.linkNames())
	}
	if len(h.target.linkNames()) != 0 {
		t.Errorf("target reverse link should be removed, remaining %v", h.target.linkNames())
	}
}

// TestClusterLinkListHTTP_HidesDeletingLink covers A6 through the GET list entry point.
func TestClusterLinkListHTTP_HidesDeletingLink(t *testing.T) {
	h := newLinkHTTPHarness(t)

	h.source.addLink(api.ClusterLink{
		Name: "alpha-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.source.addLink(api.ClusterLink{
		Name: "healthy-link", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "target-uuid"},
	})
	h.target.addLink(api.ClusterLink{
		Name: "reverse-on-beta", Type: api.ClusterLinkTypeBidirectional,
		Config: map[string]string{"volatile.uuid": "source-uuid"},
	})

	started := make(chan struct{}, 1)
	release := make(chan struct{})
	h.target.itemDeleteHook = func(string) int {
		select {
		case started <- struct{}{}:
		default:
		}
		<-release
		return 0
	}

	deleteDone := make(chan int, 1)
	go func() {
		rec := h.deleteLink(context.Background(), "alpha", "alpha-beta")
		deleteDone <- rec.Code
	}()

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("cleanup never started")
	}

	// While cleanup is in progress the list must omit the deleting link but keep the healthy one.
	list := h.listLinks("cluster=alpha")
	names := make([]string, 0, len(list.ClusterLinks))
	for _, resolved := range list.ClusterLinks {
		names = append(names, resolved.Link.Name)
	}
	if len(list.Errors) != 0 {
		t.Fatalf("unexpected list errors: %+v", list.Errors)
	}
	if len(names) != 1 || names[0] != "healthy-link" {
		t.Fatalf("list during cleanup must show only healthy-link, got %v", names)
	}

	close(release)
	select {
	case code := <-deleteDone:
		if code != http.StatusOK {
			t.Fatalf("blocked delete should finish with 200, got %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("delete did not finish after releasing gate")
	}

	// After convergence the deleting link is gone from the list entirely.
	list = h.listLinks("cluster=alpha")
	if len(list.ClusterLinks) != 1 || list.ClusterLinks[0].Link.Name != "healthy-link" {
		t.Fatalf("after cleanup list should still contain only healthy-link, got %+v", list.ClusterLinks)
	}
}
