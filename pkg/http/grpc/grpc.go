// Package grpc wires the LookingGlassService into a [http.ServeMux]
// and drives the background router health-check loop.
package grpc

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connecthttp"
	"connectrpc.com/grpchealth/v2"
	"github.com/AS203038/looking-glass/pkg/bmp"
	"github.com/AS203038/looking-glass/pkg/health"
	"github.com/AS203038/looking-glass/pkg/logging"
	"github.com/AS203038/looking-glass/pkg/utils"
	"github.com/AS203038/looking-glass/protobuf/lookingglass/v0/lookingglassconnect"
	"github.com/redis/go-redis/v9"
)

// Health is the process-wide [grpchealth.Checker].
var Health = grpchealth.NewStaticChecker(lookingglassconnect.LookingGlassServiceName)

// maxRequestBytes bounds the size of a single inbound RPC message. Requests
// carry a router id plus a target, peer, or AS-path expression, so 1 MiB is
// orders of magnitude above any legitimate payload.
const maxRequestBytes = 1 << 20

// errRouterMissing is returned when a probe targets a catalogue name that
// vanished between sweeps (the catalogue is normally immutable).
var errRouterMissing = errors.New("router missing from catalogue")

// probeOverride, when non-nil, substitutes the local probe verdict for a
// router. It exists for tests that exercise the coordination loop without
// real SSH/NETCONF transports; production wiring leaves it nil.
var probeOverride func(ctx context.Context, r *utils.RouterInstance) (bool, error)

// bmpActiveOverride, when non-nil, replaces the Redis-backed BMP activity
// lookup. Tests use it to drive the BMP-overrides-SSH-failure rule without
// a BMP telemetry fixture.
var bmpActiveOverride func(routerName string) bool

// Mux mounts the LookingGlassService and the gRPC health endpoint onto
// mux, marks the service as Serving, and launches the coordinated
// health-check loop. The returned channel is closed when the loop returns
// after ctx is cancelled and every in-flight probe has stopped.
func Mux(ctx context.Context, mux *http.ServeMux, rts utils.RouterMap) <-chan struct{} {
	healthCoordinator = buildCoordinator(rts)
	return runMux(ctx, mux, rts, healthCoordinator)
}

// MuxWithCoordinator mounts the service using a caller-supplied coordinator.
// It lets tests run several isolated replicas (own node id, Redis client,
// and probe seam) against one shared Redis in a single process.
func MuxWithCoordinator(ctx context.Context, mux *http.ServeMux, rts utils.RouterMap, coord *health.Coordinator) <-chan struct{} {
	return runMux(ctx, mux, rts, coord)
}

func runMux(ctx context.Context, mux *http.ServeMux, rts utils.RouterMap, coord *health.Coordinator) <-chan struct{} {
	server := newServer(NewLookingGlassService(ctx, rts))
	grpchealth.Register(server, Health)
	connecthttp.Mount(mux, server, connecthttp.WithReadMaxBytes(maxRequestBytes))
	Health.SetStatus(lookingglassconnect.LookingGlassServiceName, grpchealth.StatusServing)

	done := make(chan struct{})
	go func() {
		defer close(done)
		coord.Run(ctx)
	}()
	return done
}

// newServer returns a Connect server with svc registered and the error codes of publicErrors.
func newServer(svc lookingglassconnect.LookingGlassServiceHandler) *connect.Server {
	server := connect.NewServer(publicErrorInterceptor)
	lookingglassconnect.RegisterLookingGlassServiceHandler(server, svc)
	return server
}

// setRouterHealthStatus flips the per-router gRPC health status. The
// process-wide service status is managed separately in [Mux].
func setRouterHealthStatus(routerName string, healthy bool) {
	service := lookingglassconnect.LookingGlassServiceName + "/" + routerName
	if healthy {
		Health.SetStatus(service, grpchealth.StatusServing)
		return
	}
	Health.SetStatus(service, grpchealth.StatusNotServing)
}

// probeRouter runs one local reachability probe against r without touching
// r.HealthCheck. It preserves the historical override rules:
//
//   - With SSH credentials: probe over SSH/NETCONF. A failure is reported
//     as healthy when BMP telemetry for the router is active.
//   - Without SSH credentials: the verdict is derived solely from BMP
//     activity; an inactive BMP yields an unhealthy result.
//
// The returned bool is the final verdict that the coordinator will publish
// and, only once adopted, mirror into the read model.
func probeRouter(ctx context.Context, r *utils.RouterInstance) bool {
	log := logging.Component("health")

	// Test seam: a deterministic probe verdict without a real transport.
	if probeOverride != nil {
		healthy, err := probeOverride(ctx, r)
		if !healthy && bmpActive(r.Config.Name) {
			return true
		}
		if err != nil {
			return healthy
		}
		return healthy
	}

	if r.Config.HasSSHCredentials() {
		if err := r.Probe(ctx); err == nil {
			return true
		}
		if bmpActive(r.Config.Name) {
			log.Debug("ssh probe failed but BMP is active; marking healthy",
				slog.String("router", r.Config.Name))
			return true
		}
		return false
	}

	return bmpActive(r.Config.Name)
}

// bmpActive reports BMP telemetry activity for a router, honouring the
// test override when installed.
func bmpActive(routerName string) bool {
	if bmpActiveOverride != nil {
		return bmpActiveOverride(routerName)
	}
	return bmp.IsBMPActive(context.Background(), healthRedis, routerName)
}

// probeWithSeams is the dependency-injected twin of [probeRouter]: it runs
// one probe with an explicit probe function and BMP lookup (and the Redis
// client the BMP lookup needs) so isolated test replicas do not share the
// mutable package-level override globals.
func probeWithSeams(
	ctx context.Context,
	r *utils.RouterInstance,
	probe func(context.Context, *utils.RouterInstance) bool,
	isBMPActive func(routerName string) bool,
	rdb *redis.Client,
) bool {
	log := logging.Component("health")
	bmp := func(routerName string) bool {
		if isBMPActive != nil {
			return isBMPActive(routerName)
		}
		return bmp.IsBMPActive(ctx, rdb, routerName)
	}

	if probe != nil {
		// A custom probe represents the whole local probe; apply the same
		// BMP-override rule on top of its verdict.
		if healthy := probe(ctx, r); !healthy && bmp(r.Config.Name) {
			return true
		} else {
			return healthy
		}
	}

	if r.Config.HasSSHCredentials() {
		if err := r.Probe(ctx); err == nil {
			return true
		}
		if bmp(r.Config.Name) {
			log.Debug("ssh probe failed but BMP is active; marking healthy",
				slog.String("router", r.Config.Name))
			return true
		}
		return false
	}
	return bmp(r.Config.Name)
}
