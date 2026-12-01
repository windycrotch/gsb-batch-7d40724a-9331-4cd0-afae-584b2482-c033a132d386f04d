package v1

import (
	"context"
	"net/http"
	"net/url"

	"github.com/canonical/lxd/shared"
	"github.com/canonical/lxd/shared/api"
	"github.com/canonical/microcloud-cluster-manager/internal/app/management-api/core/cluster_link"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/database/store"
	"github.com/canonical/microcloud-cluster-manager/internal/pkg/types"
)

// httpClusterLinkCleanupBackend adapts the management-api cluster-connector transport to the
// cluster_link.CleanupBackend interface used by the convergent deletion coordinator. The session
// credentials are captured from the leading request; the coordinator runs the cleanup with a detached
// context so cancelling the inbound request does not abort an already issued peer cleanup.
type httpClusterLinkCleanupBackend struct {
	rc          types.RouteConfig
	credentials memberSessionCredentials
}

// newHTTPClusterLinkCleanupBackend builds the cleanup backend for a delete request.
func newHTTPClusterLinkCleanupBackend(rc types.RouteConfig, r *http.Request) *httpClusterLinkCleanupBackend {
	return &httpClusterLinkCleanupBackend{
		rc:          rc,
		credentials: sessionCredentialsFromContext(r.Context()),
	}
}

// GetClusterLink loads one link from the source cluster through its connector tunnel.
func (b *httpClusterLinkCleanupBackend) GetClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) (api.ClusterLink, error) {
	var link api.ClusterLink
	err := requestClusterMemberContext(ctx, b.rc, b.credentials, http.MethodGet, source, clusterLinksConnectorPath(source.Name, linkName), &link, cluster_link.MaxResponseBytes)
	if err != nil {
		return api.ClusterLink{}, err
	}

	return link, nil
}

// DeleteClusterLink deletes the link on the source cluster through its connector tunnel.
func (b *httpClusterLinkCleanupBackend) DeleteClusterLink(ctx context.Context, source store.RemoteClusterWithDetail, linkName string) error {
	return requestClusterMemberContext(ctx, b.rc, b.credentials, http.MethodDelete, source, clusterLinksConnectorPath(source.Name, linkName), nil, cluster_link.MaxResponseBytes)
}

// CleanupReverseLink removes the bidirectional reverse link on the target that points back at the source.
func (b *httpClusterLinkCleanupBackend) CleanupReverseLink(ctx context.Context, source, target store.RemoteClusterWithDetail) error {
	return deleteReverseClusterLinkCtx(ctx, b.rc, b.credentials, source, target)
}

// CleanupLinkIdentity removes the TLS cluster-link identity of the source cluster registered on the target.
func (b *httpClusterLinkCleanupBackend) CleanupLinkIdentity(ctx context.Context, source, target store.RemoteClusterWithDetail) error {
	return deleteClusterLinkIdentityCtx(ctx, b.rc, b.credentials, source, target)
}

// deleteClusterLinkWithTargetCleanup is the request-scoped entry point retained for compatibility with
// existing callers and tests. The convergent behavior lives in cluster_link.DeletionManager; this wrapper
// drives the same coordinator with the credentials of the given request.
func deleteClusterLinkWithTargetCleanup(rc types.RouteConfig, r *http.Request, clusters []store.RemoteClusterWithDetail, sourceName string, linkName string) error {
	backend := newHTTPClusterLinkCleanupBackend(rc, r)
	return cluster_link.DefaultDeletionManager.Delete(r.Context(), cluster_link.DeleteInput{
		SourceName: sourceName,
		LinkName:   linkName,
		Clusters:   clusters,
		Backend:    backend,
	})
}

// findClusterByUUID returns the managed cluster with the given UUID, or nil. It is retained as the
// request-package-local helper used by the cleanup flow before target resolution moved to the core package.
func findClusterByUUID(clusters []store.RemoteClusterWithDetail, uuid string) *store.RemoteClusterWithDetail {
	return cluster_link.FindClusterByUUID(clusters, uuid)
}

// deleteReverseClusterLink is the original request-scoped form of deleteReverseClusterLinkCtx.
func deleteReverseClusterLink(rc types.RouteConfig, r *http.Request, source store.RemoteClusterWithDetail, target store.RemoteClusterWithDetail) error {
	return deleteReverseClusterLinkCtx(r.Context(), rc, sessionCredentialsFromContext(r.Context()), source, target)
}

// deleteClusterLinkIdentity is the original request-scoped form of deleteClusterLinkIdentityCtx.
func deleteClusterLinkIdentity(rc types.RouteConfig, r *http.Request, source store.RemoteClusterWithDetail, target store.RemoteClusterWithDetail) error {
	return deleteClusterLinkIdentityCtx(r.Context(), rc, sessionCredentialsFromContext(r.Context()), source, target)
}

// deleteReverseClusterLinkCtx deletes the bidirectional link on the target that points back at the source, if any.
// A 404 on the reverse link deletion is treated as already cleaned up.
func deleteReverseClusterLinkCtx(ctx context.Context, rc types.RouteConfig, credentials memberSessionCredentials, source store.RemoteClusterWithDetail, target store.RemoteClusterWithDetail) error {
	var links []api.ClusterLink
	err := requestClusterMemberContext(ctx, rc, credentials, http.MethodGet, target, clusterLinksConnectorPath(target.Name), &links, cluster_link.MaxResponseBytes)
	if err != nil {
		return err
	}

	reverseLink, unresolved := cluster_link.FindReverseLinkByUUID(links, source.ClusterUUID)
	if unresolved {
		return api.StatusErrorf(http.StatusConflict, "Could not verify whether a reverse link points to cluster %q. Retry later or delete the source link separately", source.Name)
	}
	if reverseLink == nil {
		return nil
	}

	err = requestClusterMemberContext(ctx, rc, credentials, http.MethodDelete, target, clusterLinksConnectorPath(target.Name, reverseLink.Name), nil, cluster_link.MaxResponseBytes)
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return nil
	}

	return err
}

// deleteClusterLinkIdentityCtx deletes the TLS identity of the source cluster on the target, if any. A 404 on the
// identity deletion is treated as already cleaned up.
func deleteClusterLinkIdentityCtx(ctx context.Context, rc types.RouteConfig, credentials memberSessionCredentials, source store.RemoteClusterWithDetail, target store.RemoteClusterWithDetail) error {
	var sourceInfo api.Server
	err := requestClusterMemberContext(ctx, rc, credentials, http.MethodGet, source, "/info", &sourceInfo, cluster_link.MaxResponseBytes)
	if err != nil {
		return err
	}

	fingerprint := sourceInfo.Environment.CertificateFingerprint
	if fingerprint == "" && sourceInfo.Environment.Certificate != "" {
		fingerprint, err = shared.CertFingerprintStr(sourceInfo.Environment.Certificate)
		if err != nil {
			return api.StatusErrorf(http.StatusBadGateway, "Cluster %q reported an invalid certificate: %v", source.Name, err)
		}
	}
	if fingerprint == "" {
		return api.StatusErrorf(http.StatusBadGateway, "Cluster %q did not report a certificate or fingerprint", source.Name)
	}

	var identities []api.Identity
	err = requestClusterMemberContext(ctx, rc, credentials, http.MethodGet, target, "/auth/identities", &identities, cluster_link.MaxResponseBytes)
	if err != nil {
		return err
	}

	identity := cluster_link.FindIdentity(identities, fingerprint)
	if identity == nil {
		return nil
	}

	err = requestClusterMemberContext(ctx, rc, credentials, http.MethodDelete, target, "/auth/identities/tls/"+url.PathEscape(identity.Identifier), nil, cluster_link.MaxResponseBytes)
	if api.StatusErrorCheck(err, http.StatusNotFound) {
		return nil
	}

	return err
}
