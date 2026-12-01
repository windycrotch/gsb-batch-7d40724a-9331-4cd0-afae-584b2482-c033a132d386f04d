package pomelo

import (
	"net"
	"time"

	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
)

type Option func(*Options)

// RequestForwarder abstracts the async forwarding of a decoded client request
// to the backend services. The production wiring adapts *proxy.Proxy; tests
// and local verification inject an in-memory fake.
type RequestForwarder interface {
	// Go dispatches one request. The backend result (a *client.Call carrying
	// the original rpc.Args with MsgId and the reply) is delivered on ret.
	Go(nodeName, servicePath, serviceName string, session *rpc.Session,
		args *rpc.Args, reply interface{}, ret chan *client.Call) error
}

type Options struct {
	MaxConnNum int
	MaxMsgLen  uint32
	// HeartbeatTimeout is the configured heartbeat interval. It is advertised
	// to the client in the handshake response as sys.heartbeat (whole
	// seconds, pomelo wire convention) and is the base of the server-side
	// idle timeout: a connection is disconnected after
	// HeartbeatTimeout * HeartbeatFactor without any heartbeat/ack.
	HeartbeatTimeout time.Duration
	// HeartbeatFactor is the multiplier applied to HeartbeatTimeout to derive
	// the heartbeat idle timeout. Defaults to 2.
	HeartbeatFactor int

	// ShutdownDrainTimeout bounds how long OnDestroy waits for in-flight
	// backend requests on live sessions before force-releasing connections
	// and channels. Defaults to 5s.
	ShutdownDrainTimeout time.Duration
	// WriteTimeout bounds a single websocket write so a stalled peer cannot
	// block the shared writer goroutine indefinitely. Defaults to 10s.
	WriteTimeout time.Duration

	// websocket
	WSAddr      string
	WSListener  net.Listener
	HTTPTimeout time.Duration
	CertFile    string
	KeyFile     string

	// tcp
	TCPAddr string

	// forwarder overrides the default proxy-backed forwarder (mainly for
	// tests and standalone verification).
	forwarder RequestForwarder
}

func newOptions(opts ...Option) *Options {
	opt := &Options{
		MaxConnNum:           20000,
		MaxMsgLen:            4096,
		HTTPTimeout:          10 * time.Second,
		HeartbeatTimeout:     20 * time.Second,
		HeartbeatFactor:      2,
		ShutdownDrainTimeout: 5 * time.Second,
		WriteTimeout:         10 * time.Second,
	}

	for _, o := range opts {
		o(opt)
	}

	if opt.HeartbeatFactor <= 0 {
		opt.HeartbeatFactor = 2
	}
	if opt.HeartbeatTimeout <= 0 {
		opt.HeartbeatTimeout = 20 * time.Second
	}
	if opt.ShutdownDrainTimeout <= 0 {
		opt.ShutdownDrainTimeout = 5 * time.Second
	}
	if opt.WriteTimeout <= 0 {
		opt.WriteTimeout = 10 * time.Second
	}

	return opt
}

// HeartbeatIdleTimeout is the effective server-side heartbeat expiry: the
// configured interval amplified by HeartbeatFactor.
func (o *Options) HeartbeatIdleTimeout() time.Duration {
	return o.HeartbeatTimeout * time.Duration(o.HeartbeatFactor)
}

// Max connections support. Default is 20000
func MaxConnNum(num int) Option {
	return func(options *Options) {
		options.MaxConnNum = num
	}
}

// Max message length. If a message exceeds the limit, the connection sends a close message to the peer. Default is 4096
func MaxMsgLen(length uint32) Option {
	return func(options *Options) {
		options.MaxMsgLen = length
	}
}

// Address of tcp server as "host:port"
func TCPAddr(addr string) Option {
	return func(options *Options) {
		options.TCPAddr = addr
	}
}

// Address of websocket server as "host:port"
func WSAddr(addr string) Option {
	return func(options *Options) {
		options.WSAddr = addr
	}
}

// WSListener injects a ready TCP listener (e.g. bound to 127.0.0.1:0 in
// tests) instead of the connector creating one from WSAddr.
func WSListener(ln net.Listener) Option {
	return func(options *Options) {
		options.WSListener = ln
	}
}

// Timeout for http handshake. Default is 10s
func HTTPTimeout(t time.Duration) Option {
	return func(options *Options) {
		options.HTTPTimeout = t
	}
}

// Cert file for https
func CertFile(f string) Option {
	return func(options *Options) {
		options.CertFile = f
	}
}

// Key file for https
func KeyFile(f string) Option {
	return func(options *Options) {
		options.KeyFile = f
	}
}

// HeartbeatInterval sets the configured heartbeat interval advertised to
// clients and used as the base for the idle timeout. Default is 20s.
func HeartbeatInterval(t time.Duration) Option {
	return func(options *Options) {
		options.HeartbeatTimeout = t
	}
}

// HeartbeatTimeout keeps the historical option name; it sets the configured
// heartbeat interval (see HeartbeatInterval). The server disconnects after
// HeartbeatTimeout * HeartbeatFactor without a heartbeat.
func HeartbeatTimeout(t time.Duration) Option {
	return HeartbeatInterval(t)
}

// HeartbeatFactor sets the multiplier amplifying the heartbeat interval into
// the idle timeout. Default is 2.
func HeartbeatFactor(factor int) Option {
	return func(options *Options) {
		options.HeartbeatFactor = factor
	}
}

// ShutdownDrainTimeout bounds the in-flight request drain during OnDestroy.
func ShutdownDrainTimeout(d time.Duration) Option {
	return func(options *Options) {
		options.ShutdownDrainTimeout = d
	}
}

// WriteTimeout bounds a single websocket write. Default is 10s.
func WriteTimeout(d time.Duration) Option {
	return func(options *Options) {
		options.WriteTimeout = d
	}
}

// Forwarder overrides the default proxy-backed request forwarder.
func Forwarder(f RequestForwarder) Option {
	return func(options *Options) {
		options.forwarder = f
	}
}
