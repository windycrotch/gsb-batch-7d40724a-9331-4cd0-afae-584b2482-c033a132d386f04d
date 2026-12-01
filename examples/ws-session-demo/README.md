# WebSocket 网关会话生命周期验证样例（ws-session-demo）

本样例**直接 import 并启动仓库中真实的 `component/connector/pomelo` 连接器**
（真实 `network.WSServer` + gorilla/websocket + 真实 pomelo 编解码），
只把“转发到后端 RPC 服务”这一段替换为脚本化的 `RequestForwarder`
（`forwarder.go`），因此验证的是本次补齐的真实链路代码，而不是一份仿写。

## 运行

需要 Go 1.17+（本机实测 Go 1.27）。依赖为仓库 2021 年的旧版本树，
本独立模块通过 `go.mod` 中的两条 `replace` 让链路在现代工具链下可编译：

- `replace github.com/kudoochui/kudos => ../../`（使用仓库内的真实代码）
- `replace google.golang.org/grpc => google.golang.org/grpc v1.26.0`
  （旧 etcd v3.3 客户端需要 grpc 1.30 之前的 Balancer API；仅影响
  rpcx 服务发现的传递依赖编译，样例不初始化注册中心）

Git Bash：

```bash
cd examples/ws-session-demo
bash run.sh
# 或： go run .
```

PowerShell：

```powershell
cd examples/ws-session-demo
$env:GOPROXY="https://goproxy.cn,direct"
go run .
```

也可以在仓库根目录一键运行全部验证（单测 + 包内 E2E + 本演示）：

```bash
bash verify.sh
```

预期结尾输出：`checks passed: 41, failed: 0` / `RESULT: ALL CHECKS PASSED`，
进程退出码 0。加竞态检测：`go run -race .`（已实测 0 data race）。

## 验证的链路

```
游戏客户端 --WS/pomelo--> WSServer(network)
   -> pomelo.agent.Run 读循环 -> agentHandler
        HANDSHAKE  -> 回 sys.heartbeat + dict，并 SessionMap.Register（幂等）
        HEARTBEAT/ACK -> 回 HEARTBEAT，并 Watchdog.Reset（超时=心跳间隔×因子）
        DATA(请求) -> 原消息号记入 rpc.Args.MsgId -> RequestForwarder -> 后端
        后端结果 -> agent.chanRet -> 唯一写协程 writeLoop -> 按原 MsgId 回 RESPONSE
   推送(Push/远程 ChannelRemote) -> writeChan -> 同一个 writeLoop -> 同一写出口
```

## 各阶段会话表条目数与计数（SessionMap.Count）的预期变化

样例配置：心跳间隔基准 `HeartbeatInterval=250ms`，`HeartbeatFactor=2`，
故服务端空闲超时 = **250ms × 2 = 500ms**；心跳每 100ms 一次。
`SessionMap` 用 `sync.Map` + 原子计数，`Register` 仅在首次存入时 +1，
`Unregister/Remove` 仅在真正删除时 -1，重复清理为 no-op，计数不可能为负。

| 阶段 | 样例检查 | 会话表条目数 | 原子计数 | 说明 |
|---|---|---:|---:|---|
| 初始（连接器已启动，无客户端） | — | 0 | 0 | 监听器已就绪，`NewAgent` 不登记 |
| **握手成功**（收到 code=200、含 heartbeat 与路由字典） | S1 | 1 | 1 | 连接按会话号入表，`GetAgent(sid)` 可查；握手响应里拿到 `heartbeat` 与 `dict["game.echo.Echo"]=100` |
| **同一连接重复握手** | S2 | 1 | 1 | 同一 agent/同一 sessionId 走 `LoadOrStore`，重复登记被忽略，会话号不变、计数不膨胀 |
| 请求/响应 + 推送（含 16 请求 + 16 推送并发交错） | S3 | 1 | 1 | 响应按原消息号（42、1000..1015）回包；推送与响应共用 `writeLoop` 一个写出口，帧不交错、不丢失 |
| **心跳续期**（每 100ms 心跳，持续 700ms） | S4a | 1 | 1 | 每次心跳 `Watchdog.Reset` 刷新 500ms  deadline（epoch 防旧回调误触发），连接保持 |
| 停止心跳，**超时触发** | S4b/S4c | 1→0 | 1→0 | 500ms 无心跳，watchdog 回调 `Close()` → 读循环退出 → `OnClose` 幂等清理，计数回落 0；客户端读到连接关闭 |
| 超时后再次/重复清理 | S4d | 0 | 0 | 重复 `DelSession` 不再递减，计数不为负 |
| **客户端主动断开**（有在途请求 msgId=777，后端 gate 未放行） | S5a/S5b/S5c | 1→0 | 1→0 | 客户端 TCP 关闭 → 服务端读失败 → `OnClose` 移除；三条清理路径（读循环/OnClose/外部）竞争只减一次 |
| 断开后**迟到的后端响应**才放行 | S5e/S5f/S5g | 0 | 0 | 结果投递到已无消费者的带缓冲 `chanRet`（非阻塞，不卡后端协程）；写协程已退出，响应不会写回关闭连接；客户端未收到 msgId=777 |
| **关服排空（在途请求 200ms 后正常返回）** | S6a/S6b/S6c/S6d | 1→（排空期间保持 1）→0 | 1→0 | `OnDestroy` 顺序：① `StopAccept` 关监听、拒新升级；② 有界 drain 等 `callWG`，响应在连接仍开时经同一写出口按 msgId=2002 送达，`OnDestroy` 约 200ms 返回；③ `CloseConns` + 等 handler + `OnClose` 清表 |
| 关服后新连接 | S6e | — | — | 监听已关，新 dial 被拒绝（connection refused） |
| **关服排空（后端卡死，drain 预算 250ms）** | S7a–S7g | 1→0 | 1→0 | 预算到点打印 warning 并强制进入阶段③；`OnDestroy` 实测 ~254ms 返回（不被卡死后端拖住）；客户端被关；新连接被拒；之后放行 gate 的迟到响应被安全丢弃，计数保持 0 |
| **关服时健康空闲连接**（无在途请求） | S8a–S8d | 1→0 | 1→0 | 三、关服路径之一：阶段③关闭连接 → 客户端感知关闭 → 会话移除；监听不再接受新连接 |
| 演示结束（Scenario A/B 的 harness  deferred shutdown） | — | 0 | 0 | 所有连接器 `OnDestroy` 幂等，最终计数均为 0 |

实测一次完整运行（Windows 11 + Go 1.27，本机 loopback）的关键时间点：

- Scenario C（正常排空）：`OnDestroy returned after 201.6ms (drain budget=3s)`，
  客户端在排空窗口收到 `msgId=2002` 的 `echo:{"text":"drain-ok"}`。
- Scenario D（卡死后端）：`drain: session ... still has in-flight requests after 250ms; proceeding to force close`，
  `OnDestroy returned after 253.7ms with drain budget=250ms`。
- 全部 41 项断言通过；`go run -race .` 无 data race。

## 三个文件的角色

- `main.go`：5 个场景、断言器与阶段计数检查（S1–S8）。
- `client.go`：最小 pomelo-over-WebSocket 客户端（握手解析 dict、心跳、
  按消息号等响应、收集帧序列、等待关闭），写操作加锁以支持心跳协程并发。
- `forwarder.go`：脚本化后端，可配置延迟/闸门，模拟正常回包、慢后端、
  永不返回的后端以及“断开后才迟到”的响应；投递方式与 rpcx 的
  `Call.done` 一致（带缓冲通道 + 非阻塞发送）。

## 与仓库内 `go test` 的对应

仓库内另有等价的包级测试（真实连接器 + 真实 WS，`go test -race` 通过）：

- `component/connector/session_map_test.go`：登记幂等、重复清理防负、
  200 并发登记/三路径竞争清理。
- `component/connector/watchdog_test.go`：超时触发、续期重置、Stop 防触发。
- `component/connector/pomelo/lifecycle_test.go`：握手/重复握手/心跳超时、
  主动断开+迟到响应、关服有界排空三个 E2E 测试。

运行：

```bash
go test -race ./component/connector/ ./component/connector/pomelo/
```
