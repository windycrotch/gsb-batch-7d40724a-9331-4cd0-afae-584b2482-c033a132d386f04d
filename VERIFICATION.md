# WebSocket 网关会话登记 / 心跳续期 / 断开清理 / 关服排空 — 补齐与验证

本文件说明本次对 pomelo WebSocket 接入链路的补齐内容、运行方式，以及各阶段
会话表条目数与计数的预期变化。叙述式可复现样例见
[`examples/ws-session-demo/README.md`](examples/ws-session-demo/README.md)
（含完整阶段对照表与实测输出）。

## 背景：原链路的缺口

`component/connector/pomelo` 是“WS 接入 → 握手拿心跳间隔与路由字典 →
按路由转发后端 → 按原消息号回包”的链路。原实现存在以下不完整点：

1. **登记时机错误且非幂等**：`WSServer.NewAgent` 回调里（连接刚建立、
   尚未握手）就 `SessionMap.AddSession`，而 `AddSession` 无条件
   `Store + counter++`；同一连接重复握手/重复回调会虚高计数。
2. **清理非幂等、计数可能为负**：`DelSession` 无条件 `Delete + counter--`，
   超时、客户端断开、关服三条路径竞争时会重复递减。
3. **心跳计时有竞态**：每次心跳 `ClearTimeout` 经 `chanStop` 异步停旧定时器，
   旧 `time.AfterFunc` 回调可能已入 `ChanTimer`，边界上会在刚续期后误触发；
   超时时长硬编码 `2*HeartbeatTimeout`，无可配乘数。
4. **写出口不统一且有关闭风险**：响应在 `chanRet` 分支里直接
   `conn.WriteMessage`，而读循环中路由错误路径的 `WriteResponse` 也直接写
   连接（与写协程并发写 gorilla 连接）；`Run` 结束时 `close(writeChan)`，
   之后任何 `Write`（推送/握手/心跳）都可能 panic（send on closed channel）
   或在缓冲满时永久阻塞；迟到后端响应在连接关闭后仍可能写 socket。
5. **关服顺序不完整**：`Connector.OnDestroy` 只 `wsServer.Close()`
   （关监听+关连接+`wg.Wait` 无界），没有“停新连接 → 有界排空在途请求 →
   释放计时器/写通道”的阶段划分，也没有在途请求计数与超时预算。
6. **WS 写无超时/无串行保护**：`WSConn.WriteMessage` 未加锁、未设写截止，
   对端僵死时写协程可能长时间阻塞；`Close` 里的 `*net.TCPConn` 强转在
   TLS 下会 panic。
7. 附带：`rpcx/codec/codec.go` 按新版 thrift 签名调用
   `TDeserializer.Read(ctx, ...)`，与 go.mod 锁定的 apache/thrift v0.13.0
   （无 ctx 参数）不兼容，导致整条 connector 闭包在现代工具链下无法编译。

## 改动清单

| 文件 | 改动 |
|---|---|
| `component/connector/sessionMap.go` | 重写为幂等注册表：`Register` 用 `LoadOrStore`，仅新条目 `+1`；`Unregister/RemoveSession` 用 `LoadAndDelete`，仅有效删除 `-1`；新增 `GetSession/Count/SessionIDs`；`AddSession/DelSession/GetSessionCount` 保持原 API 且语义幂等，计数恒等于表大小、不可能为负。 |
| `component/connector/watchdog.go`（新增） | `Watchdog`：epoch 代际守卫的可重置超时定时器；`Reset` 刷新 `心跳间隔×因子` deadline，旧回调因 epoch 不匹配被丢弃；`Stop` 安全；附 `WaitGroupTimeout` 有界等待。 |
| `component/connector/timer.go` | `ClearTimeout` 在 dispatcher 已退出/停止队列满时直接 `Stop`，不再向无人接收的 channel 阻塞；新增 `Timers.Stop`。 |
| `network/ws_conn.go` | `WriteMessage` 加互斥锁并按 `WriteTimeout` 设置写截止（写完清除），保证单一写出口之外的 wrapper 级串行与“写协程不永久阻塞”；`Close` 安全断言 `*net.TCPConn`（TLS 不再 panic）。 |
| `network/ws_server.go` | 支持注入 `Listener`（测试绑定 :0 取端口）与 `WriteTimeout`；新增有序关停原语 `StopAccept`（关监听+拒绝升级）、`CloseConns`、`WaitHandlers(timeout)`；`Close` 保留旧语义；修复关停后竞态升级。 |
| `component/connector/pomelo/options.go` | 新增 `HeartbeatFactor`（默认 2）、`HeartbeatInterval`（`HeartbeatTimeout` 保留为别名，语义为配置的心跳间隔基准）、`ShutdownDrainTimeout`（默认 5s）、`WriteTimeout`（默认 10s）、`WSListener`、`Forwarder`；`HeartbeatIdleTimeout()=间隔×因子`。 |
| `component/connector/pomelo/agent.go` | 重写 agent 生命周期：单一 `writeLoop` 同时消费 `chanRet`（后端响应）与 `writeChan`（所有预编码帧），是唯一 `conn.WriteMessage` 调用点；响应/推送/握手/心跳/错误全部经此出口；`Write` 用 `select{发送 | <-done}`，channel 永不 close，关停时丢弃并归还池缓冲，杜绝 panic/永久阻塞；`beginClose/OnClose` 双 `sync.Once` 幂等；watchdog 归属 agent；`callWG` 在响应**写完/丢弃后** `Done`，供关服排空；迟到响应在 `state!=Active` 时丢弃。 |
| `component/connector/pomelo/agentHandler.go` | 握手成功（code=200 且含 sys）后才 `sessions.Register`（重复握手幂等）；握手响应仍下发 `sys.heartbeat` 与路由字典；心跳/ACK 回复并 `Watchdog.Reset`；DATA 处理增加关服快速失败（按原 msgId 回错误）、`callWG.Add` 与可注入 `RequestForwarder`；请求 payload 从池化读缓冲**拷贝**后再异步转发，避免读缓冲复用导致的数据竞争/串包。 |
| `component/connector/pomelo/connector.go` | `OnRun` 不再在 NewAgent 时登记；`OnInit` 适配 proxy 并默认包装 `proxyForwarder`；`OnDestroy` 三阶段有序关停（① StopAccept ② `drainInflight(ShutdownDrainTimeout)` 按会话有界等待 callWG ③ CloseConns+有界 WaitHandlers+Range 幂等 OnClose+timers.Stop），`shutdownOnce` 保证只执行一次；新增 `IsClosing/SetForwarder`。 |
| `rpcx/codec/codec.go` | 修正 thrift v0.13 的 `TDeserializer.Read` 调用签名（去掉多余 ctx 实参），恢复 connector 闭包编译。 |
| `go.mod` / `go.sum` | 增加 `replace google.golang.org/grpc => v1.26.0`，解决旧 etcd 客户端与 MVS 选中的 grpc v1.31 的 API 不兼容（仅影响服务发现传递依赖编译）。 |
| `component/connector/session_map_test.go`、`watchdog_test.go`（新增） | 注册表/计数/防负/并发竞争、Watchdog 触发/续期/停止单测（`-race` 通过）。 |
| `component/connector/pomelo/lifecycle_test.go`（新增） | 包内 E2E：真实 WSServer+gorilla 客户端，覆盖握手登记/重复握手/原消息号回包/心跳续期与超时清理、主动断开+迟到响应、关服有界排空（`-race` 通过）。 |
| `examples/ws-session-demo/`（新增独立模块） | 41 项断言的叙述式可复现样例 + `run.sh` + README 阶段计数对照表。 |
| `verify.sh`（新增） | 一键运行全部三层验证。 |

> 说明：`component/connector/protobuf` 是另一套协议适配器，本次共享了
> 幂等的 `SessionMap`（登记/清理计数语义同样受益），但其 agent 写循环未在
> 本次任务描述的“握手+路由字典”链路上重构；任务要求的链路对应 pomelo 连接器。

## 如何运行验证

```bash
# 一键（Git Bash）：基础件单测 + pomelo 包内 E2E(-race) + 叙述演示
bash verify.sh

# 或分层运行：
go test -race ./component/connector/ ./component/connector/pomelo/
cd examples/ws-session-demo && bash run.sh     # 期望 41 checks passed, exit 0
```

本机（Windows 11 + Go 1.27.4，goproxy.cn 可达，复用
`C:\Users\admin\go\pkg\mod` 缓存）实测：

- `go test -race -count=1 ./component/connector/` —— ok
- `go test -race -count=1 ./component/connector/pomelo/` —— 3/3 PASS
- 演示 `go run -race .` —— `checks passed: 41, failed: 0`，0 data race，退出码 0

## 各阶段会话数与计数（预期与实测一致）

计数指 `SessionMap.GetSessionCount()/Count()`（原子计数器，等于表内条目数）。

1. **启动后、握手前**：连接可以已建立（WS 升级），但不入会话表 → 表 0 / 计数 0。
2. **握手成功**：该连接出现在表中，可按会话号查到 → 表 1 / 计数 1。
3. **同一连接重复握手**：幂等登记 → 表 1 / 计数 1，会话号不变。
4. **心跳续期**：每次心跳把超时重置为 `心跳间隔 × HeartbeatFactor`
   （样例 250ms×2=500ms）；持续心跳期间始终 1 / 1。
5. **超时断开**：超时回调关闭连接 → 读循环结束 → 幂等清理 → 表 0 / 计数 0；
   此后无论再触发多少次清理（超时/断开/关服竞争），计数保持 0、不为负。
6. **客户端主动断开**（含在途请求）：同上，1→0；迟到后端响应被丢弃，
   不写已关闭连接，投递不阻塞写/后端协程。
7. **关服排空**：先停监听（新连接被拒）；在途请求在预算内收尾时会话仍为
   1 / 1，响应可经同一写出口按原消息号送达；预算耗尽（卡死后端）则强制进入
   阶段③；最后关闭连接、幂等清表、释放计时器与写通道 → 表 0 / 计数 0。
   实测正常排空 ~200ms（等 200ms 后端），卡死场景预算 250ms 后
   `OnDestroy` ~254ms 返回。

详细逐场景输出与对照表见 `examples/ws-session-demo/README.md`。

## 环境与限制

- 仓库是 2021 年的框架快照，**与本链路无关的包仍有既存编译问题**
  （如 `config/xml`、`config/yaml` 的 `Configer.GetMap` 接口不匹配、
  `log/beego/es` 的 `OwnLocal/goes` API 变更、`service/sessionService`
  调用旧 rpc API、`protocol/pomelo/message` 测试引用已删除的
  `NewMessagePacker`）。这些在本次改动前就存在，不在任务链路内；
  本任务涉及的 `component/connector/...`、`network`、
  `protocol/pomelo/{pkg,message}`（非测试）、`service/{msgService,codecService,idService}`
  均已编译/测试通过。
- 模块默认 `GOPROXY=proxy.golang.org` 在当前网络不可达；验证脚本默认改用
  `https://goproxy.cn,direct` 并复用本机模块缓存。
- 演示用脚本化 forwarder 替代真实 rpcx/后端；生产接线仍走
  `proxy.Proxy.Go`（`OnInit` 自动适配为 `RequestForwarder`），
  消息号、通道与写出口机制与真实链路完全一致。
