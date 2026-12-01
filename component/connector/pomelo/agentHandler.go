package pomelo

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"time"

	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/service/msgService"
)

const (
	CODE_OK         = 200
	CODE_USE_ERROR  = 500
	CODE_OLD_CLIENT = 501
)

type agentHandler struct {
	agent *agent
}

func NewAgentHandler(a *agent) *agentHandler {
	return &agentHandler{agent: a}
}

func (h *agentHandler) Handle(buffer *bytes.Buffer) {
	pkgType, body := pkg.Decode(buffer.Bytes())
	switch pkgType {
	case pkg.TYPE_HANDSHAKE:
		h.handleHandshake(body)
	case pkg.TYPE_HANDSHAKE_ACK:
		h.handleHandshakeAck(body)
	case pkg.TYPE_HEARTBEAT:
		h.handleHeartbeat(body)
	case pkg.TYPE_DATA:
		h.handleData(body)
	}
}

// handleHandshake answers the pomelo handshake with the heartbeat interval
// (seconds) and the route dictionary. Only after a well-formed handshake with
// a sys block succeeds is the connection registered in the session table.
// Repeating the handshake on the same connection hits the idempotent
// SessionMap.Register and never duplicates the session or inflates the count.
func (h *agentHandler) handleHandshake(body []byte) {
	var handshake map[string]json.RawMessage
	if err := json.Unmarshal(body, &handshake); err != nil {
		log.Error("handshake decode error: %v", err)
		h.processError(CODE_USE_ERROR)
		return
	}

	if handshake["sys"] == nil {
		log.Error("handshake missing sys block")
		h.processError(CODE_USE_ERROR)
		return
	}

	sys := make(map[string]interface{})
	// Pomelo wire field is whole seconds; the server-side idle timeout uses
	// the configured Duration multiplied by HeartbeatFactor directly.
	sys["heartbeat"] = int64(h.agent.connector.opts.HeartbeatTimeout / time.Second)
	sys["useDict"] = true
	sys["dict"] = msgService.GetMsgService().GetMsgMap()

	res := make(map[string]interface{})
	res["code"] = CODE_OK
	res["sys"] = sys

	bin, err := json.Marshal(res)
	if err != nil {
		log.Error("handshake encode error: %v", err)
		h.processError(CODE_USE_ERROR)
		return
	}

	// Handshake success => the connection must now be findable by session id.
	// Register is idempotent for this agent's single session id.
	if h.agent.connector.sessions.Register(h.agent) {
		log.Info("handshake registered session %d, session count=%d",
			h.agent.session.GetSessionId(), h.agent.connector.sessions.GetSessionCount())
	} else {
		log.Debug("duplicate handshake on session %d; registration unchanged, count=%d",
			h.agent.session.GetSessionId(), h.agent.connector.sessions.GetSessionCount())
	}

	buffer := pkg.Encode(pkg.TYPE_HANDSHAKE, bin)
	h.agent.Write(buffer)
}

// handleHandshakeAck is the client's confirmation of the handshake and is
// treated as the first heartbeat: it starts/renews the idle timeout and the
// server replies with a heartbeat frame.
func (h *agentHandler) handleHandshakeAck(body []byte) {
	h.handleHeartbeat(body)
}

// handleHeartbeat answers with a heartbeat frame and resets the timeout timer
// to HeartbeatTimeout * HeartbeatFactor from now.
func (h *agentHandler) handleHeartbeat(body []byte) {
	buffer := pkg.Encode(pkg.TYPE_HEARTBEAT, nil)
	h.agent.Write(buffer)

	h.agent.renewHeartbeat()
}

func (h *agentHandler) handleData(body []byte) {
	msgId, msgType, route, data := message.Decode(body)
	_ = msgType

	// Shutdown phase 2: do not admit new requests; answer with the original
	// message id so the client can resolve its pending call. Already
	// dispatched requests are tracked by callWG and drained bounded.
	if h.agent.connector.IsClosing() {
		h.agent.WriteResponse(msgId, &rpc.Reply{
			Code:   CODE_USE_ERROR,
			ErrMsg: "server is shutting down",
		})
		return
	}

	msgInfo := msgService.GetMsgService().GetMsgByRouteId(uint32(route))
	if msgInfo == nil {
		log.Error("invalid route id: %d", route)
		return
	}

	// Copy the payload out of the pooled read buffer: the read loop recycles
	// that buffer as soon as Handle returns, while the request is forwarded
	// asynchronously to the backend and may outlive this call.
	payloadCopy := make([]byte, len(data))
	copy(payloadCopy, data)

	args := &rpc.Args{
		MsgId:  msgId,
		MsgReq: payloadCopy,
	}

	msgResp := reflect.New(msgInfo.MsgRespType.Elem()).Interface()
	rr := strings.Split(msgInfo.Route, ".")
	if len(rr) < 3 {
		log.Error("route format error: %s", msgInfo.Route)
		return
	}
	nodeName := rr[0]
	servicePath := rr[1]
	serviceName := rr[2]

	if h.agent.connector.customerRoute != nil {
		var err error
		servicePath, err = h.agent.connector.customerRoute(h.agent.session, servicePath, serviceName)
		if err != nil {
			log.Error("customer route error: %v", err)
			h.agent.WriteResponse(msgId, &rpc.Reply{
				Code:   CODE_USE_ERROR,
				ErrMsg: err.Error(),
			})
			return
		}
	}
	if h.agent.connector.handlerFilter != nil {
		h.agent.connector.handlerFilter.Before(servicePath+"."+serviceName, args)
	}

	// Track the in-flight call for bounded shutdown drain. The matching Done
	// runs in writeLoop when the backend Call is consumed (or when a
	// synchronous dispatch error is returned below).
	h.agent.callWG.Add(1)
	err := h.agent.connector.forward(nodeName, servicePath, serviceName,
		h.agent.session, args, msgResp, h.agent.chanRet)
	if err != nil {
		h.agent.callWG.Done()
		log.Error("forward request msgId=%d route=%s error: %v", msgId, msgInfo.Route, err)
		h.agent.WriteResponse(msgId, &rpc.Reply{
			Code:   CODE_USE_ERROR,
			ErrMsg: err.Error(),
		})
	}
}

func (h *agentHandler) processError(code int) {
	r := make(map[string]int)
	r["code"] = code
	bin, _ := json.Marshal(r)
	buffer := pkg.Encode(pkg.TYPE_HANDSHAKE, bin)
	h.agent.Write(buffer)
}
