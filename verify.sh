#!/usr/bin/env bash
#
# verify.sh — 本地可复现的 WebSocket 网关会话/心跳/清理/关服排空验证。
#
# 依次执行：
#   1. component/connector 基础件单测（SessionMap 幂等登记/计数/防负、Watchdog 续期）
#   2. component/connector/pomelo 真实连接器的端到端测试（真实 WebSocket + 真实 pomelo 协议）
#   3. examples/ws-session-demo 叙述式演示（打印各阶段会话数/计数预期与实测）
#
# 用法：
#   bash verify.sh
#
# 说明：本快照依赖为 2021 年版本，在现代 Go 工具链下需要通过 goproxy.cn
# 拉取缺失模块，并使用 go.mod 中已加的 grpc v1.26.0 replace（仅影响
# rpcx 服务发现传递依赖的旧 etcd 客户端编译）。脚本会复用本机已有的
# Go 模块缓存以加速。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOFLAGS="${GOFLAGS:--mod=mod}"

# 复用用户主目录下已有的模块缓存（Windows 上的 Git Bash 路径需转换）。
if [ -z "${GOMODCACHE:-}" ] && [ -d "$HOME/go/pkg/mod" ]; then
  if command -v cygpath >/dev/null 2>&1; then
    export GOMODCACHE="$(cygpath -w "$HOME/go/pkg/mod")"
  fi
fi

echo "============================================================"
echo "[1/3] connector 基础件单元测试：SessionMap / Watchdog"
echo "============================================================"
go test -count=1 ./component/connector/

echo
echo "============================================================"
echo "[2/3] pomelo 连接器生命周期端到端测试（真实 WS + 真实协议）"
echo "============================================================"
if command -v gcc >/dev/null 2>&1; then
  CGO_ENABLED=1 go test -race -count=1 -timeout 180s ./component/connector/pomelo/
else
  go test -count=1 -timeout 180s ./component/connector/pomelo/
fi

echo
echo "============================================================"
echo "[3/3] 叙述式端到端演示：examples/ws-session-demo"
echo "============================================================"
( cd examples/ws-session-demo && go run . )

echo
echo "============================================================"
echo "全部验证步骤完成。"
echo "============================================================"
