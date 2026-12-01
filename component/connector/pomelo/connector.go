package pomelo

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kudoochui/kudos/component"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/component/proxy"
	"github.com/kudoochui/kudos/component/remote"
	"github.com/kudoochui/kudos/filter"
	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/network"
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
)

// proxyForwarder adapts *proxy.Proxy (whose Go method has no error return) to
// the RequestForwarder interface used by the agent handler.
type proxyForwarder struct {
	p *proxy.Proxy
}

func (f proxyForwarder) Go(nodeName, servicePath, serviceName string, session *rpc.Session,
	args *rpc.Args, reply interface{}, ret chan *client.Call) error {
	f.p.Go(nodeName, servicePath, serviceName, session, args, reply, ret)
	return nil
}

type Connector struct {
	opts          *Options
	nodeId        string
	sessions      *connector.SessionMap
	sessionRemote *connector.SessionRemote
	channelRemote *connector.ChannelRemote
	customerRoute rpc.CustomerRoute
	remote        *remote.Remote
	proxy         *proxy.Proxy
	forwarder     RequestForwarder
	handlerFilter filter.Filter
	connection    connector.Connection
	timers        *connector.Timers
	wsServer      *network.WSServer

	// closing is set atomically when OnDestroy starts; new DATA requests are
	// rejected fast while the in-flight drain runs.
	closing      int32
	shutdownOnce sync.Once
}

func NewConnector(opts ...Option) *Connector {
	options := newOptions(opts...)
	c := &Connector{
		opts:      options,
		sessions:  &connector.SessionMap{},
		forwarder: options.forwarder,
	}
	c.sessionRemote = connector.NewSessionRemote(c)
	c.channelRemote = connector.NewChannelRemote(c)
	c.timers = connector.NewTimer()
	return c
}

func (c *Connector) OnInit(server component.ServerImpl) {
	c.nodeId = server.GetServerId()
	//c.remote = server.GetComponent("remote").(*remote.Remote)
	if p, ok := server.GetComponent("proxy").(*proxy.Proxy); ok && p != nil {
		c.proxy = p
		if c.forwarder == nil {
			c.forwarder = proxyForwarder{p: p}
		}
	}
}

// IsClosing reports whether graceful shutdown has started.
func (c *Connector) IsClosing() bool {
	return atomic.LoadInt32(&c.closing) != 0
}

// SetForwarder replaces the request forwarder (used by tests and embedded
// deployments that wire their own backend).
func (c *Connector) SetForwarder(f RequestForwarder) {
	c.forwarder = f
}

// forward dispatches a decoded request to the backend through the configured
// forwarder.
func (c *Connector) forward(nodeName, servicePath, serviceName string, session *rpc.Session,
	args *rpc.Args, reply interface{}, ret chan *client.Call) error {
	if c.forwarder != nil {
		return c.forwarder.Go(nodeName, servicePath, serviceName, session, args, reply, ret)
	}
	if c.proxy != nil {
		c.proxy.Go(nodeName, servicePath, serviceName, session, args, reply, ret)
		return nil
	}
	return errors.New("pomelo connector: request forwarder is not initialized")
}

func (c *Connector) OnRun(closeSig chan bool) {
	if c.proxy != nil {
		c.proxy.Register(c.sessionRemote)
		c.proxy.Register(c.channelRemote)
	}
	if c.forwarder == nil && c.proxy != nil {
		c.forwarder = proxyForwarder{p: c.proxy}
	}

	go c.timers.RunTimer(closeSig)

	if c.opts.WSAddr != "" || c.opts.WSListener != nil {
		c.wsServer = &network.WSServer{
			Addr:         c.opts.WSAddr,
			MaxConnNum:   c.opts.MaxConnNum,
			MaxMsgLen:    c.opts.MaxMsgLen,
			HTTPTimeout:  c.opts.HTTPTimeout,
			WriteTimeout: c.opts.WriteTimeout,
			CertFile:     c.opts.CertFile,
			KeyFile:      c.opts.KeyFile,
			Listener:     c.opts.WSListener,
			NewAgent: func(conn *network.WSConn) network.Agent {
				// Registration happens only after a successful handshake in
				// agentHandler.handleHandshake; creating the agent here does
				// not touch the session table or the counter.
				return NewAgent(conn, c)
			},
		}
		c.wsServer.Start()
		log.Info("websocket server start at: %s", c.wsServer.Addr)
	}
}

// OnDestroy implements the ordered graceful shutdown:
//  1. stop accepting new connections (close listener + reject upgrades);
//  2. bounded drain of in-flight backend requests on live sessions (connections
//     and write exits stay up so late-but-valid responses can still be
//     delivered);
//  3. close all client connections, wait for agent loops, then release the
//     timer dispatcher and ensure every session is removed.
//
// It is safe to call once (subsequent calls are no-ops).
func (c *Connector) OnDestroy() {
	c.shutdownOnce.Do(func() {
		atomic.StoreInt32(&c.closing, 1)
		log.Info("pomelo connector shutting down")

		// Phase 1: stop accepting new connections.
		if c.wsServer != nil {
			c.wsServer.StopAccept()
			log.Info("phase 1: websocket listener closed, no new connections accepted")
		}

		// Phase 2: bounded drain of in-flight requests. New DATA requests are
		// rejected with a shutdown error by the handler; already dispatched
		// calls get at most ShutdownDrainTimeout to return.
		drainTimeout := c.opts.ShutdownDrainTimeout
		c.drainInflight(drainTimeout)
		log.Info("phase 2: in-flight drain finished (budget=%v), session count=%d",
			drainTimeout, c.sessions.GetSessionCount())

		// Phase 3: tear down connections and release timers / write channels.
		if c.wsServer != nil {
			c.wsServer.CloseConns()
			closeBudget := c.opts.WriteTimeout + 2*time.Second
			if !c.wsServer.WaitHandlers(closeBudget) {
				log.Warning("phase 3: some connection handlers did not exit within %v; forcing cleanup", closeBudget)
			}
			log.Info("phase 3: all websocket connections closed")
		}

		// Guarantee the table and counter are settled even if a handler was
		// still stuck. OnClose is idempotent, so this cannot double-decrement.
		c.sessions.Range(func(k, v interface{}) bool {
			if a, ok := v.(*agent); ok {
				a.OnClose()
			}
			return true
		})

		c.timers.Stop()
		log.Info("pomelo connector destroyed, final session count=%d", c.sessions.GetSessionCount())
	})
}

// drainInflight waits (bounded per remaining budget) for each live agent's
// in-flight request WaitGroup. Agents that disconnect concurrently are removed
// from the map and skipped.
func (c *Connector) drainInflight(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	c.sessions.Range(func(k, v interface{}) bool {
		a, ok := v.(*agent)
		if !ok {
			return true
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return false
		}
		if !connector.WaitGroupTimeout(&a.callWG, remaining) {
			log.Warning("drain: session %d still has in-flight requests after %v; proceeding to force close",
				a.session.GetSessionId(), remaining)
		}
		return true
	})
}

func (c *Connector) Route(f rpc.CustomerRoute) {
	c.customerRoute = f
}

func (c *Connector) SetConnectionListener(conn connector.Connection) {
	c.connection = conn
}

// Set a filter for client handler
func (c *Connector) SetHandlerFilter(f filter.Filter) {
	c.handlerFilter = f
}

func (c *Connector) GetSessionMap() *connector.SessionMap {
	return c.sessions
}
