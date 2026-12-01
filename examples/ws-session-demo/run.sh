#!/usr/bin/env bash
# 运行 ws-session-demo：真实启动 kudos pomelo WebSocket 连接器，
# 用内置 pomelo 客户端跑通握手/重复握手/请求回包/推送/心跳续期/超时断开/
# 主动断开+迟到响应/关服有界排空 等场景，并打印各阶段会话数与计数。
#
# 用法： bash run.sh
set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$DIR"

export GOPROXY="${GOPROXY:-https://goproxy.cn,direct}"
export GOFLAGS="${GOFLAGS:--mod=mod}"
if [ -z "${GOMODCACHE:-}" ] && [ -d "$HOME/go/pkg/mod" ]; then
  if command -v cygpath >/dev/null 2>&1; then
    export GOMODCACHE="$(cygpath -w "$HOME/go/pkg/mod")"
  fi
fi

go run .
