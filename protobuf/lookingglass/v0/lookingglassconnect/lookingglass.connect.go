// Package lookingglassconnect wires the LookingGlassService into a
// connect.Server and provides the matching client. It mirrors the API
// shape protoc-gen-connect-go would emit so the server and CLI packages
// compile against the familiar Handler/Client types.
package lookingglassconnect

import (
	"context"
	"sync"

	connect "connectrpc.com/connect/v2"
	"connectrpc.com/connect/v2/connectinprocess"
	v0 "github.com/AS203038/looking-glass/protobuf/lookingglass/v0"
	"google.golang.org/protobuf/proto"
)

// wireCopy mirrors connectinprocess.ProtoCopy but round-trips through the
// binary codec instead of proto.Merge. The default in-process copier merges
// dynamic and generated messages in place, which cannot construct a
// generated sub-message (e.g. google.protobuf.Timestamp) inside a dynamic
// parent. Marshalling then unmarshalling exercises exactly the wire path
// the real HTTP transport uses, so in-process tests stay faithful to
// production behaviour.
func wireCopy(dst, src any) error {
	dstMsg, ok := dst.(proto.Message)
	if !ok {
		return connect.NewError(connect.CodeInternal, "inprocess copy: dst is not a proto.Message")
	}
	srcMsg, ok := src.(proto.Message)
	if !ok {
		return connect.NewError(connect.CodeInternal, "inprocess copy: src is not a proto.Message")
	}
	b, err := proto.Marshal(srcMsg)
	if err != nil {
		return err
	}
	proto.Reset(dstMsg)
	return proto.Unmarshal(b, dstMsg)
}

// NewInProcessTransport builds an in-process transport whose copy step uses
// the binary codec, suitable for tests and embedded clients.
func NewInProcessTransport(server *connect.Server) connect.Transport {
	return connectinprocess.New(server, connectinprocess.WithCopyFunc(wireCopy))
}

// LookingGlassServiceName is the fully-qualified service name.
const LookingGlassServiceName = "lookingglass.v0.LookingGlassService"

// Procedure name constants, one per RPC. They form the HTTP route suffix.
const (
	getInfoProcedure           = "/" + LookingGlassServiceName + "/GetInfo"
	getRoutersProcedure        = "/" + LookingGlassServiceName + "/GetRouters"
	pingProcedure              = "/" + LookingGlassServiceName + "/Ping"
	tracerouteProcedure        = "/" + LookingGlassServiceName + "/Traceroute"
	bgpSummaryProcedure        = "/" + LookingGlassServiceName + "/BGPSummary"
	bgpRouteProcedure          = "/" + LookingGlassServiceName + "/BGPRoute"
	bgpPeerRoutesProcedure     = "/" + LookingGlassServiceName + "/BGPPeerRoutes"
	bgpCommunityProcedure      = "/" + LookingGlassServiceName + "/BGPCommunity"
	bgpLargeCommunityProcedure = "/" + LookingGlassServiceName + "/BGPLargeCommunity"
	bgpASPathProcedure         = "/" + LookingGlassServiceName + "/BGPASPath"
)

var specOnce sync.Once
var specs map[string]connect.Spec

// buildSpecs resolves every method descriptor once from the registered
// synthetic file descriptor.
func buildSpecs() {
	specOnce.Do(func() {
		specs = make(map[string]connect.Spec)
		sd := v0.ServiceDescriptor("LookingGlassService")
		methods := sd.Methods()
		for i := 0; i < methods.Len(); i++ {
			md := methods.Get(i)
			specs[string(md.Name())] = connect.Spec{
				StreamType: connect.StreamTypeUnary,
				Schema:     md,
				Procedure:  "/" + string(sd.FullName()) + "/" + string(md.Name()),
			}
		}
	})
}

func init() { buildSpecs() }

func spec(name string) connect.Spec { return specs[name] }

// LookingGlassServiceHandler is the server-side interface the service
// package implements. Signatures match the generated contract.
type LookingGlassServiceHandler interface {
	GetInfo(context.Context, *v0.Empty) (*v0.GetInfoResponse, error)
	GetRouters(context.Context, *v0.GetRoutersRequest) (*v0.GetRoutersResponse, error)
	Ping(context.Context, *v0.PingRequest) (*v0.PingResponse, error)
	Traceroute(context.Context, *v0.TracerouteRequest) (*v0.TracerouteResponse, error)
	BGPSummary(context.Context, *v0.BGPSummaryRequest) (*v0.BGPSummaryResponse, error)
	BGPRoute(context.Context, *v0.BGPRouteRequest) (*v0.BGPRouteResponse, error)
	BGPPeerRoutes(context.Context, *v0.BGPPeerRoutesRequest) (*v0.BGPPeerRoutesResponse, error)
	BGPCommunity(context.Context, *v0.BGPCommunityRequest) (*v0.BGPCommunityResponse, error)
	BGPLargeCommunity(context.Context, *v0.BGPLargeCommunityRequest) (*v0.BGPLargeCommunityResponse, error)
	BGPASPath(context.Context, *v0.BGPASPathRequest) (*v0.BGPASPathResponse, error)
}

// UnimplementedLookingGlassServiceHandler returns Unimplemented for every
// RPC and can be embedded by handler implementations.
type UnimplementedLookingGlassServiceHandler struct{}

func (UnimplementedLookingGlassServiceHandler) GetInfo(context.Context, *v0.Empty) (*v0.GetInfoResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".GetInfo is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) GetRouters(context.Context, *v0.GetRoutersRequest) (*v0.GetRoutersResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".GetRouters is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) Ping(context.Context, *v0.PingRequest) (*v0.PingResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".Ping is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) Traceroute(context.Context, *v0.TracerouteRequest) (*v0.TracerouteResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".Traceroute is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPSummary(context.Context, *v0.BGPSummaryRequest) (*v0.BGPSummaryResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPSummary is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPRoute(context.Context, *v0.BGPRouteRequest) (*v0.BGPRouteResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPRoute is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPPeerRoutes(context.Context, *v0.BGPPeerRoutesRequest) (*v0.BGPPeerRoutesResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPPeerRoutes is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPCommunity(context.Context, *v0.BGPCommunityRequest) (*v0.BGPCommunityResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPCommunity is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPLargeCommunity(context.Context, *v0.BGPLargeCommunityRequest) (*v0.BGPLargeCommunityResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPLargeCommunity is not implemented")
}
func (UnimplementedLookingGlassServiceHandler) BGPASPath(context.Context, *v0.BGPASPathRequest) (*v0.BGPASPathResponse, error) {
	return nil, connect.NewError(connect.CodeUnimplemented, LookingGlassServiceName+".BGPASPath is not implemented")
}

// loadable is implemented by every wrapper that can copy decoded dynamic
// fields back into its exported Go fields after an inbound unmarshal.
type loadable interface {
	Load()
}

// unaryHandler adapts one typed handler method onto connect's stream API.
type unaryHandler[Req any, Res any] struct {
	svc    LookingGlassServiceHandler
	spec   connect.Spec
	invoke func(context.Context, LookingGlassServiceHandler, *Req) (*Res, error)
}

func (h unaryHandler[Req, Res]) handle(ctx context.Context, _ connect.Spec, stream connect.ServerStream) error {
	var req Req
	if err := stream.Receive(&req); err != nil {
		return err
	}
	if l, ok := any(&req).(loadable); ok {
		l.Load()
	}
	res, err := h.invoke(ctx, h.svc, &req)
	if err != nil {
		return err
	}
	return stream.Send(res)
}

// RegisterLookingGlassServiceHandler mounts svc on server.
func RegisterLookingGlassServiceHandler(server *connect.Server, svc LookingGlassServiceHandler) {
	server.Register(
		connect.Method{
			Spec: spec("GetInfo"),
			Handler: unaryHandler[v0.Empty, v0.GetInfoResponse]{svc, spec("GetInfo"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.Empty) (*v0.GetInfoResponse, error) {
					return h.GetInfo(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("GetRouters"),
			Handler: unaryHandler[v0.GetRoutersRequest, v0.GetRoutersResponse]{svc, spec("GetRouters"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.GetRoutersRequest) (*v0.GetRoutersResponse, error) {
					return h.GetRouters(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("Ping"),
			Handler: unaryHandler[v0.PingRequest, v0.PingResponse]{svc, spec("Ping"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.PingRequest) (*v0.PingResponse, error) {
					return h.Ping(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("Traceroute"),
			Handler: unaryHandler[v0.TracerouteRequest, v0.TracerouteResponse]{svc, spec("Traceroute"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.TracerouteRequest) (*v0.TracerouteResponse, error) {
					return h.Traceroute(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPSummary"),
			Handler: unaryHandler[v0.BGPSummaryRequest, v0.BGPSummaryResponse]{svc, spec("BGPSummary"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPSummaryRequest) (*v0.BGPSummaryResponse, error) {
					return h.BGPSummary(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPRoute"),
			Handler: unaryHandler[v0.BGPRouteRequest, v0.BGPRouteResponse]{svc, spec("BGPRoute"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPRouteRequest) (*v0.BGPRouteResponse, error) {
					return h.BGPRoute(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPPeerRoutes"),
			Handler: unaryHandler[v0.BGPPeerRoutesRequest, v0.BGPPeerRoutesResponse]{svc, spec("BGPPeerRoutes"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPPeerRoutesRequest) (*v0.BGPPeerRoutesResponse, error) {
					return h.BGPPeerRoutes(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPCommunity"),
			Handler: unaryHandler[v0.BGPCommunityRequest, v0.BGPCommunityResponse]{svc, spec("BGPCommunity"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPCommunityRequest) (*v0.BGPCommunityResponse, error) {
					return h.BGPCommunity(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPLargeCommunity"),
			Handler: unaryHandler[v0.BGPLargeCommunityRequest, v0.BGPLargeCommunityResponse]{svc, spec("BGPLargeCommunity"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPLargeCommunityRequest) (*v0.BGPLargeCommunityResponse, error) {
					return h.BGPLargeCommunity(ctx, r)
				}}.handle,
		},
		connect.Method{
			Spec: spec("BGPASPath"),
			Handler: unaryHandler[v0.BGPASPathRequest, v0.BGPASPathResponse]{svc, spec("BGPASPath"),
				func(ctx context.Context, h LookingGlassServiceHandler, r *v0.BGPASPathRequest) (*v0.BGPASPathResponse, error) {
					return h.BGPASPath(ctx, r)
				}}.handle,
		},
	)
}

// LookingGlassServiceClient is the client-side interface.
type LookingGlassServiceClient interface {
	GetInfo(context.Context, *v0.Empty) (*v0.GetInfoResponse, error)
	GetRouters(context.Context, *v0.GetRoutersRequest) (*v0.GetRoutersResponse, error)
	Ping(context.Context, *v0.PingRequest) (*v0.PingResponse, error)
	Traceroute(context.Context, *v0.TracerouteRequest) (*v0.TracerouteResponse, error)
	BGPSummary(context.Context, *v0.BGPSummaryRequest) (*v0.BGPSummaryResponse, error)
	BGPRoute(context.Context, *v0.BGPRouteRequest) (*v0.BGPRouteResponse, error)
	BGPPeerRoutes(context.Context, *v0.BGPPeerRoutesRequest) (*v0.BGPPeerRoutesResponse, error)
	BGPCommunity(context.Context, *v0.BGPCommunityRequest) (*v0.BGPCommunityResponse, error)
	BGPLargeCommunity(context.Context, *v0.BGPLargeCommunityRequest) (*v0.BGPLargeCommunityResponse, error)
	BGPASPath(context.Context, *v0.BGPASPathRequest) (*v0.BGPASPathResponse, error)
}

type lookingGlassServiceClient struct {
	client *connect.Client
}

// NewLookingGlassServiceClient constructs a client sharing client.
func NewLookingGlassServiceClient(client *connect.Client) LookingGlassServiceClient {
	return &lookingGlassServiceClient{client: client}
}

// callUnary sends req and, after decoding, copies dynamic fields onto the
// concrete wrapper's Go fields so callers read populated structs.
func callUnary[Res any](c *connect.Client, ctx context.Context, s connect.Spec, req any) (*Res, error) {
	var res Res
	if err := c.CallUnary(ctx, s, req, &res); err != nil {
		return nil, err
	}
	if l, ok := any(&res).(loadable); ok {
		l.Load()
	}
	return &res, nil
}

func (c *lookingGlassServiceClient) GetInfo(ctx context.Context, req *v0.Empty) (*v0.GetInfoResponse, error) {
	return callUnary[v0.GetInfoResponse](c.client, ctx, spec("GetInfo"), req)
}
func (c *lookingGlassServiceClient) GetRouters(ctx context.Context, req *v0.GetRoutersRequest) (*v0.GetRoutersResponse, error) {
	return callUnary[v0.GetRoutersResponse](c.client, ctx, spec("GetRouters"), req)
}
func (c *lookingGlassServiceClient) Ping(ctx context.Context, req *v0.PingRequest) (*v0.PingResponse, error) {
	return callUnary[v0.PingResponse](c.client, ctx, spec("Ping"), req)
}
func (c *lookingGlassServiceClient) Traceroute(ctx context.Context, req *v0.TracerouteRequest) (*v0.TracerouteResponse, error) {
	return callUnary[v0.TracerouteResponse](c.client, ctx, spec("Traceroute"), req)
}
func (c *lookingGlassServiceClient) BGPSummary(ctx context.Context, req *v0.BGPSummaryRequest) (*v0.BGPSummaryResponse, error) {
	return callUnary[v0.BGPSummaryResponse](c.client, ctx, spec("BGPSummary"), req)
}
func (c *lookingGlassServiceClient) BGPRoute(ctx context.Context, req *v0.BGPRouteRequest) (*v0.BGPRouteResponse, error) {
	return callUnary[v0.BGPRouteResponse](c.client, ctx, spec("BGPRoute"), req)
}
func (c *lookingGlassServiceClient) BGPPeerRoutes(ctx context.Context, req *v0.BGPPeerRoutesRequest) (*v0.BGPPeerRoutesResponse, error) {
	return callUnary[v0.BGPPeerRoutesResponse](c.client, ctx, spec("BGPPeerRoutes"), req)
}
func (c *lookingGlassServiceClient) BGPCommunity(ctx context.Context, req *v0.BGPCommunityRequest) (*v0.BGPCommunityResponse, error) {
	return callUnary[v0.BGPCommunityResponse](c.client, ctx, spec("BGPCommunity"), req)
}
func (c *lookingGlassServiceClient) BGPLargeCommunity(ctx context.Context, req *v0.BGPLargeCommunityRequest) (*v0.BGPLargeCommunityResponse, error) {
	return callUnary[v0.BGPLargeCommunityResponse](c.client, ctx, spec("BGPLargeCommunity"), req)
}
func (c *lookingGlassServiceClient) BGPASPath(ctx context.Context, req *v0.BGPASPathRequest) (*v0.BGPASPathResponse, error) {
	return callUnary[v0.BGPASPathResponse](c.client, ctx, spec("BGPASPath"), req)
}
