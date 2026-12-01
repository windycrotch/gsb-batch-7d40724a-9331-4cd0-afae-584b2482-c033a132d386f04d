package main

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"sync"
	"time"

	"github.com/kudoochui/kudos/component"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/component/connector/pomelo"
	"github.com/kudoochui/kudos/component/proxy"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/service/msgService"
)

// ---------- tiny test reporter ----------

type reporter struct {
	mu      sync.Mutex
	pass    int
	fail    int
	checked []string
}

func (r *reporter) logf(format string, args ...interface{}) {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Printf(format+"\n", args...)
}

func (r *reporter) check(name string, want, got interface{}) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	ok := fmt.Sprintf("%v", want) == fmt.Sprintf("%v", got)
	if ok {
		r.pass++
		fmt.Printf("  [PASS] %-52s expected=%v actual=%v\n", name, want, got)
	} else {
		r.fail++
		fmt.Printf("  [FAIL] %-52s expected=%v actual=%v\n", name, want, got)
	}
	r.checked = append(r.checked, name)
	return ok
}

func (r *reporter) summary() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	fmt.Printf("\n================ verification summary ================\n")
	fmt.Printf("  checks passed: %d, failed: %d\n", r.pass, r.fail)
	if r.fail > 0 {
		fmt.Println("  RESULT: FAIL")
		return 1
	}
	fmt.Println("  RESULT: ALL CHECKS PASSED")
	return 0
}

// ---------- harness ----------

type fakeServer struct{ id string }

func (s *fakeServer) GetServerId() string { return s.id }
func (s *fakeServer) GetComponent(name string) component.Component {
	if name == "proxy" {
		// A real Proxy component; its RPC client is never used because the
		// demo injects a scripted RequestForwarder.
		return proxy.NewProxy()
	}
	return nil
}

type harness struct {
	c        *pomelo.Connector
	ln       net.Listener
	addr     string
	closeSig chan bool
	fwd      *scriptedForwarder
}

type harnessConfig struct {
	hbInterval  time.Duration
	hbFactor    int
	drainBudget time.Duration
	writeTO     time.Duration
	fwdDelay    time.Duration
	gate        <-chan struct{}
}

func defaultHarnessConfig() harnessConfig {
	return harnessConfig{
		hbInterval:  250 * time.Millisecond, // advertised base (wire field is whole seconds)
		hbFactor:    2,                      // effective idle timeout = 250ms*2 = 500ms
		drainBudget: 2 * time.Second,
		writeTO:     time.Second,
	}
}

func startHarness(rep *reporter, cfg harnessConfig) *harness {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen: %v\n", err)
		os.Exit(2)
	}
	fwd := newScriptedForwarder(cfg.fwdDelay, cfg.gate)
	c := pomelo.NewConnector(
		pomelo.WSListener(ln),
		pomelo.Forwarder(fwd),
		pomelo.HeartbeatInterval(cfg.hbInterval),
		pomelo.HeartbeatFactor(cfg.hbFactor),
		pomelo.ShutdownDrainTimeout(cfg.drainBudget),
		pomelo.WriteTimeout(cfg.writeTO),
	)
	c.OnInit(&fakeServer{id: "gw-demo"})
	closeSig := make(chan bool, 1)
	c.OnRun(closeSig)

	// Let the HTTP server accept and start serving.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		probe, err := net.Dial("tcp", ln.Addr().String())
		if err == nil {
			_ = probe.Close()
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return &harness{
		c:        c,
		ln:       ln,
		addr:     ln.Addr().String(),
		closeSig: closeSig,
		fwd:      fwd,
	}
}

func (h *harness) shutdown() {
	close(h.closeSig) // mirrors app.Destroy closing the component signal
	h.c.OnDestroy()
}

func (h *harness) sessionMap() *connector.SessionMap { return h.c.GetSessionMap() }

// expectCount polls until the counter reaches want or the timeout elapses,
// then reports the stage check.
func expectCount(rep *reporter, stage string, m *connector.SessionMap, want int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	got := m.Count()
	for time.Now().Before(deadline) {
		got = m.Count()
		if got == want {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	return rep.check(stage, want, got)
}

func routeIDFromDict(hs map[string]interface{}, route string) (float64, bool) {
	sys, ok := hs["sys"].(map[string]interface{})
	if !ok {
		return 0, false
	}
	dict, ok := sys["dict"].(map[string]interface{})
	if !ok {
		return 0, false
	}
	id, ok := dict[route].(float64)
	return id, ok
}

func decodeReply(ev *pkgEvent) *DemoReply {
	var r DemoReply
	_ = json.Unmarshal(ev.Payload, &r)
	return &r
}

// ---------- scenarios ----------

func main() {
	rep := &reporter{}

	// Register the route the clients request. Route id 1 is published in the
	// handshake dictionary exactly like a real game's route table.
	msgService.GetMsgService().Register("game.echo.Echo", 1, 0, &DemoReq{}, &DemoReply{})

	rep.logf("============================================================")
	rep.logf(" Kudos WebSocket gateway lifecycle verification")
	rep.logf(" heartbeat base=250ms factor=2 -> idle timeout=500ms")
	rep.logf("============================================================")

	scenarioHandshakeAndRouting(rep)       // harness A: stages 1-4
	scenarioClientDisconnectLateReply(rep) // harness B: stage 5
	scenarioShutdownDrainComplete(rep)     // harness C: stage 6a
	scenarioShutdownDrainBounded(rep)      // harness D: stage 6b
	scenarioShutdownIdleClient(rep)        // harness E: stage 7

	code := rep.summary()
	os.Exit(code)
}

// scenarioHandshakeAndRouting covers: handshake registration + lookup,
// duplicate handshake idempotency, request/response with original msg id,
// shared response/push write exit under interleaving, heartbeat renewal and
// timeout disconnect cleanup.
func scenarioHandshakeAndRouting(rep *reporter) {
	rep.logf("\n--- Scenario A: handshake / routing / heartbeat / timeout ---")
	h := startHarness(rep, defaultHarnessConfig())
	m := h.sessionMap()
	defer h.shutdown()

	client, err := dialWS(h.addr)
	if err != nil {
		rep.check("A dial websocket", "no error", err)
		os.Exit(2)
	}
	defer client.close()

	// Stage 1: handshake -> heartbeat interval + route dict; session table.
	hs, err := client.sendHandshake()
	if err != nil {
		rep.check("A handshake response", "no error", err)
		os.Exit(2)
	}
	rep.check("A handshake code", float64(200), hs["code"])
	if sys, ok := hs["sys"].(map[string]interface{}); ok {
		rep.logf("  handshake sys.heartbeat=%v (pomelo wire field: whole seconds; server uses configured Duration*factor)",
			sys["heartbeat"])
	}
	routeID, ok := routeIDFromDict(hs, "game.echo.Echo")
	rep.check("A route dictionary contains game.echo.Echo", float64(1), routeID)
	if !ok {
		rep.check("A route dict present", true, false)
	}

	if !expectCount(rep, "S1 握手成功后会话数/计数", m, 1, 3*time.Second) {
		return
	}
	ids := m.SessionIDs()
	if len(ids) != 1 {
		rep.check("S1 会话可按会话号查到 (ids len)", 1, len(ids))
		return
	}
	sid := ids[0]
	agent, err := m.GetAgent(sid)
	rep.check("S1 GetAgent(sessionId) 命中", true, err == nil && agent != nil)
	if err != nil {
		rep.logf("  GetAgent error: %v", err)
	}
	rep.logf("  registered session id=%d", sid)

	// Stage 2: repeated handshake on the SAME connection must not duplicate.
	hs2, err := client.sendHandshake()
	if err != nil {
		rep.check("A duplicate handshake response", "no error", err)
	}
	rep.check("A duplicate handshake code", float64(200), hs2["code"])
	expectCount(rep, "S2 同一连接重复握手后计数不膨胀", m, 1, 1*time.Second)
	ids2 := m.SessionIDs()
	rep.check("S2 重复握手后会话号不变", sid, func() int64 {
		if len(ids2) == 1 {
			return ids2[0]
		}
		return -1
	}())
	// Keep the agent reference for later duplicate-cleanup checks.
	_ = agent

	// Stage 3a: request/response carrying the ORIGINAL message id.
	payload := []byte(`{"text":"hello"}`)
	if err := client.sendRequest(42, uint16(routeID), payload); err != nil {
		rep.check("A send request msgId=42", "no error", err)
	}
	evs, err := client.collect(3*time.Second, func(evs []pkgEvent) bool {
		for _, ev := range evs {
			if ev.PkgType == 4 && ev.MsgType == message.TYPE_RESPONSE && ev.MsgId == 42 {
				return true
			}
		}
		return false
	})
	if err != nil {
		rep.check("A collect response msgId=42", "no error", err)
	}
	var resp42 *pkgEvent
	for i := range evs {
		if evs[i].PkgType == 4 && evs[i].MsgType == message.TYPE_RESPONSE && evs[i].MsgId == 42 {
			resp42 = &evs[i]
		}
	}
	if rep.check("S3 请求按原消息号 42 回包", true, resp42 != nil) && resp42 != nil {
		r := decodeReply(resp42)
		rep.check("S3 后端回包内容透传", `echo:{"text":"hello"}`, r.Text)
	}

	// Stage 3b: a server push uses the SAME write exit and arrives intact.
	agentIface, _ := m.GetAgent(sid)
	agentIface.PushMessage(uint32(routeID), []byte(`{"from":"server-push"}`))
	evs, err = client.collect(3*time.Second, func(evs []pkgEvent) bool {
		for _, ev := range evs {
			if ev.PkgType == 4 && ev.MsgType == message.TYPE_PUSH && ev.Route == uint16(routeID) {
				return true
			}
		}
		return false
	})
	if err != nil {
		rep.check("A collect push", "no error", err)
	}
	var pushOK bool
	for _, ev := range evs {
		if ev.PkgType == 4 && ev.MsgType == message.TYPE_PUSH && ev.Route == uint16(routeID) {
			pushOK = true
			var pm map[string]string
			_ = json.Unmarshal(ev.Payload, &pm)
			rep.check("S3 推送内容完整", "server-push", pm["from"])
		}
	}
	rep.check("S3 响应与推送共用写出口且推送可达", true, pushOK)

	// Stage 3c: interleaved responses and pushes under concurrent producers.
	const n = 16
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		msgID := 1000 + i
		text := fmt.Sprintf(`{"text":"req-%d"}`, i)
		if err := client.sendRequest(msgID, uint16(routeID), []byte(text)); err != nil {
			rep.check(fmt.Sprintf("A stress send %d", msgID), "no error", err)
		}
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			a, err := m.GetAgent(sid)
			if err == nil {
				a.PushMessage(uint32(routeID), []byte(fmt.Sprintf(`{"push":%d}`, i)))
			}
		}(i)
	}
	wg.Wait()
	evs, err = client.collect(6*time.Second, func(evs []pkgEvent) bool {
		resp := map[int]bool{}
		push := 0
		for _, ev := range evs {
			if ev.PkgType == 4 && ev.MsgType == message.TYPE_RESPONSE && ev.MsgId >= 1000 && ev.MsgId < 1000+n {
				resp[ev.MsgId] = true
			}
			if ev.PkgType == 4 && ev.MsgType == message.TYPE_PUSH && ev.Route == uint16(routeID) {
				push++
			}
		}
		return len(resp) == n && push >= n
	})
	if err != nil {
		rep.check("A stress collect", "no error", err)
	}
	respIDs := map[int]bool{}
	pushCount := 0
	for _, ev := range evs {
		if ev.PkgType == 4 && ev.MsgType == message.TYPE_RESPONSE && ev.MsgId >= 1000 && ev.MsgId < 1000+n {
			respIDs[ev.MsgId] = true
		}
		if ev.PkgType == 4 && ev.MsgType == message.TYPE_PUSH && ev.Route == uint16(routeID) {
			pushCount++
		}
	}
	rep.check("S3c 16 个并发请求全部按原消息号回包", n, len(respIDs))
	rep.check("S3c 16 个并发推送全部经同一写出口送达", true, pushCount >= n)
	rep.logf("  S3c observed %d push frames and %d/16 response ids in the collection window", pushCount, len(respIDs))

	// Stage 4: heartbeat renewal keeps the session alive; then silence triggers
	// the configured interval*factor timeout and cleanup.
	hbStop := make(chan struct{})
	client.startHeartbeat(100*time.Millisecond, hbStop)
	time.Sleep(700 * time.Millisecond) // > several renewals; idle timeout is 500ms
	expectCount(rep, "S4a 心跳续期期间会话保持 1", m, 1, 1*time.Second)
	close(hbStop)

	if err := client.waitClosed(3 * time.Second); err != nil {
		rep.check("S4b 超时后服务端断开连接", "closed", err.Error())
	} else {
		rep.check("S4b 超时后服务端断开连接", "closed", "closed")
	}
	expectCount(rep, "S4c 超时断开后会话移除、计数回落 0", m, 0, 3*time.Second)

	// Repeated cleanup from another path must not make the counter negative.
	m.DelSession(agent)
	m.DelSession(agent)
	rep.check("S4d 重复清理后计数不为负且仍为 0", int64(0), m.Count())
}

// scenarioClientDisconnectLateReply covers client-initiated disconnect while a
// backend request is in flight, plus a late backend response arriving after
// cleanup: it must be dropped (never written to the closed conn) and the
// delivery must not block.
func scenarioClientDisconnectLateReply(rep *reporter) {
	rep.logf("\n--- Scenario B: client disconnect + late backend response ---")
	gate := make(chan struct{})
	cfg := defaultHarnessConfig()
	cfg.gate = gate
	h := startHarness(rep, cfg)
	m := h.sessionMap()
	defer h.shutdown()

	client, err := dialWS(h.addr)
	if err != nil {
		rep.check("B dial", "no error", err)
		return
	}
	defer client.close()

	hs, err := client.sendHandshake()
	if err != nil {
		rep.check("B handshake", "no error", err)
		return
	}
	routeID, _ := routeIDFromDict(hs, "game.echo.Echo")
	expectCount(rep, "S5a 客户端握手后计数=1", m, 1, 3*time.Second)
	sid := m.SessionIDs()[0]
	agent, _ := m.GetAgent(sid)

	if err := client.sendRequest(777, uint16(routeID), []byte(`{"text":"late"}`)); err != nil {
		rep.check("B send gated request", "no error", err)
	}
	select {
	case <-h.fwd.started:
		rep.logf("  gated backend request msgId=777 is in flight")
	case <-time.After(3 * time.Second):
		rep.check("B forwarder entered", "started", "timeout")
		return
	}

	// Client actively disconnects while the request is still outstanding.
	client.close()
	if err := client.waitClosed(2 * time.Second); err != nil {
		rep.check("S5b 客户端主动断开", "closed", err.Error())
	} else {
		rep.check("S5b 客户端主动断开", "closed", "closed")
	}
	expectCount(rep, "S5c 主动断开后会话移除、计数回落 0", m, 0, 3*time.Second)

	// Racing/repeated cleanup must stay at zero.
	m.DelSession(agent)
	m.RemoveSession(sid)
	rep.check("S5d 重复清理计数仍为 0（不为负）", int64(0), m.Count())

	// Backend responds late: release the gate. The result is delivered into
	// the agent's buffered result channel with no receiver; it must not block
	// the backend goroutine or crash the process, and nothing is written.
	close(gate)
	time.Sleep(400 * time.Millisecond)
	rep.check("S5e 迟到后端响应被安全丢弃（进程存活、计数=0）", int64(0), m.Count())
	rep.check("S5f 后端调用确实发生过", int32(1), h.fwd.CallCount())

	// The closed client must not have received the late response.
	evs := client.drainEvents()
	gotLate := false
	for _, ev := range evs {
		if ev.MsgId == 777 {
			gotLate = true
		}
	}
	rep.check("S5g 迟到响应未写回已关闭连接", false, gotLate)
}

// scenarioShutdownDrainComplete covers graceful shutdown where in-flight
// requests finish within the drain budget and their responses are still
// delivered on the shared write exit before connections are closed.
func scenarioShutdownDrainComplete(rep *reporter) {
	rep.logf("\n--- Scenario C: server shutdown with completing in-flight request ---")
	cfg := defaultHarnessConfig()
	cfg.fwdDelay = 200 * time.Millisecond
	cfg.drainBudget = 3 * time.Second
	h := startHarness(rep, cfg)
	m := h.sessionMap()

	client, err := dialWS(h.addr)
	if err != nil {
		rep.check("C dial", "no error", err)
		return
	}
	defer client.close()
	hs, err := client.sendHandshake()
	if err != nil {
		rep.check("C handshake", "no error", err)
		return
	}
	routeID, _ := routeIDFromDict(hs, "game.echo.Echo")
	expectCount(rep, "S6a 关服前握手计数=1", m, 1, 3*time.Second)

	if err := client.sendRequest(2002, uint16(routeID), []byte(`{"text":"drain-ok"}`)); err != nil {
		rep.check("C send request 2002", "no error", err)
	}
	// Wait until the request has been dispatched to the backend and counted
	// in the agent's in-flight WaitGroup (Add happens before forwarder.Go).
	select {
	case <-h.fwd.started:
	case <-time.After(3 * time.Second):
		rep.check("C forwarder entered before drain", "started", "timeout")
	}

	shutdownDone := make(chan struct{})
	var shutdownDur time.Duration
	go func() {
		start := time.Now()
		close(h.closeSig)
		h.c.OnDestroy()
		shutdownDur = time.Since(start)
		close(shutdownDone)
	}()

	// The response (backend delay 200ms) must be delivered during the drain
	// phase while the connection is still open.
	evs, collectErr := client.collect(4*time.Second, func(evs []pkgEvent) bool {
		for _, ev := range evs {
			if ev.PkgType == 4 && ev.MsgType == message.TYPE_RESPONSE && ev.MsgId == 2002 {
				return true
			}
		}
		return false
	})
	var got2002 bool
	for _, ev := range evs {
		if ev.MsgId == 2002 && ev.MsgType == message.TYPE_RESPONSE {
			got2002 = true
			r := decodeReply(&ev)
			rep.check("S6b 排空窗口内在途响应按原消息号送达", `echo:{"text":"drain-ok"}`, r.Text)
		}
	}
	if collectErr != nil && !got2002 {
		rep.check("S6b 排空窗口内在途响应", "received", collectErr.Error())
	}
	rep.check("S6b 排空窗口内在途响应按原消息号送达", true, got2002)

	select {
	case <-shutdownDone:
		rep.logf("  OnDestroy returned after %v (drain budget=3s)", shutdownDur)
		rep.check("S6c 关服有界收尾（< drain budget + close grace）", true, shutdownDur < 8*time.Second)
	case <-time.After(8 * time.Second):
		rep.check("S6c OnDestroy 必须有界返回", "returned", "timeout")
	}
	expectCount(rep, "S6d 关服后排空完成、会话表清空计数=0", m, 0, 2*time.Second)

	// Phase 1 effect: the listener no longer accepts new connections.
	if dialErr := checkDialRejected(h.addr); dialErr != nil {
		rep.check("S6e 关服后停止接收新连接", true, true)
		rep.logf("  new dial rejected as expected: %v", dialErr)
	} else {
		rep.check("S6e 关服后停止接收新连接", true, false)
	}
}

// scenarioShutdownDrainBounded covers a backend that never returns: the drain
// waits only for the configured budget, then force-releases connections and
// channels; the late result afterwards is dropped without blocking.
func scenarioShutdownDrainBounded(rep *reporter) {
	rep.logf("\n--- Scenario D: server shutdown with hung backend (bounded drain) ---")
	gate := make(chan struct{})
	cfg := defaultHarnessConfig()
	cfg.gate = gate
	cfg.drainBudget = 250 * time.Millisecond
	h := startHarness(rep, cfg)
	m := h.sessionMap()

	client, err := dialWS(h.addr)
	if err != nil {
		rep.check("D dial", "no error", err)
		return
	}
	defer client.close()
	hs, err := client.sendHandshake()
	if err != nil {
		rep.check("D handshake", "no error", err)
		return
	}
	routeID, _ := routeIDFromDict(hs, "game.echo.Echo")
	expectCount(rep, "S7a 关服前握手计数=1", m, 1, 3*time.Second)

	if err := client.sendRequest(3003, uint16(routeID), []byte(`{"text":"hung"}`)); err != nil {
		rep.check("D send hung request", "no error", err)
	}
	select {
	case <-h.fwd.started:
	case <-time.After(3 * time.Second):
		rep.check("D forwarder started", "started", "timeout")
		return
	}

	shutdownDone := make(chan struct{})
	var shutdownDur time.Duration
	go func() {
		start := time.Now()
		close(h.closeSig)
		h.c.OnDestroy()
		shutdownDur = time.Since(start)
		close(shutdownDone)
	}()

	select {
	case <-shutdownDone:
		rep.logf("  OnDestroy returned after %v with drain budget=250ms", shutdownDur)
		// Drain budget 250ms + connection close/handler wait (writeTO 1s + 2s
		// cap, normally immediate). Must be bounded well below a hang.
		rep.check("S7b 卡住的在途请求不会无限拖延关服", true, shutdownDur < 5*time.Second)
	case <-time.After(6 * time.Second):
		rep.check("S7b 关服必须有界返回", "returned", "timeout")
	}
	expectCount(rep, "S7c 强制收尾后计数回落 0", m, 0, 2*time.Second)

	if err := client.waitClosed(3 * time.Second); err != nil {
		rep.check("S7d 关服关闭客户端连接", "closed", err.Error())
	} else {
		rep.check("S7d 关服关闭客户端连接", "closed", "closed")
	}
	if dialErr := checkDialRejected(h.addr); dialErr != nil {
		rep.check("S7e 关服后新连接被拒", true, true)
		rep.logf("  new dial rejected as expected: %v", dialErr)
	} else {
		rep.check("S7e 关服后新连接被拒", true, false)
	}

	// Backend finally responds after force teardown.
	close(gate)
	time.Sleep(400 * time.Millisecond)
	rep.check("S7f 迟到响应不阻塞、不崩溃、计数保持 0", int64(0), m.Count())
	evs := client.drainEvents()
	for _, ev := range evs {
		if ev.MsgId == 3003 {
			rep.check("S7g 迟到响应未写回已关闭连接", false, true)
			return
		}
	}
	rep.check("S7g 迟到响应未写回已关闭连接", false, false)
}

// scenarioShutdownIdleClient covers the third cleanup trigger (server shutdown)
// for a healthy idle connection with no in-flight request.
func scenarioShutdownIdleClient(rep *reporter) {
	rep.logf("\n--- Scenario E: server shutdown with healthy idle client ---")
	h := startHarness(rep, defaultHarnessConfig())
	m := h.sessionMap()

	client, err := dialWS(h.addr)
	if err != nil {
		rep.check("E dial", "no error", err)
		return
	}
	defer client.close()
	if _, err := client.sendHandshake(); err != nil {
		rep.check("E handshake", "no error", err)
		return
	}
	expectCount(rep, "S8a 空闲客户端握手后计数=1", m, 1, 3*time.Second)

	h.shutdown()

	if err := client.waitClosed(3 * time.Second); err != nil {
		rep.check("S8b 关服时空闲连接被关闭", "closed", err.Error())
	} else {
		rep.check("S8b 关服时空闲连接被关闭", "closed", "closed")
	}
	expectCount(rep, "S8c 关服清理后计数=0", m, 0, 2*time.Second)
	if dialErr := checkDialRejected(h.addr); dialErr != nil {
		rep.check("S8d 关服后停止接收新连接", true, true)
		rep.logf("  new dial rejected as expected: %v", dialErr)
	} else {
		rep.check("S8d 关服后停止接收新连接", true, false)
	}
}

// checkDialRejected dials the harness address and returns the dial error when
// the listener is closed (the expected post-shutdown state).
func checkDialRejected(addr string) error {
	conn, err := net.DialTimeout("tcp", addr, time.Second)
	if err != nil {
		return err
	}
	_ = conn.Close()
	return nil
}
