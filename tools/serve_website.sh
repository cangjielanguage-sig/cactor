#!/usr/bin/env bash
# 构建并启动 CActor 官网。
#
#   tools/serve_website.sh
#   CACTOR_SITE_PORT=9000 tools/serve_website.sh
#
# 官网是独立 cjpm 工程（website/），只依赖 Lou；不属于根 workspace 成员，
# 因此不改动 tools/ci.sh 的模块门禁。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck disable=SC1091
source "$ROOT/tools/env.sh" >/dev/null 2>&1 || true

cd "$ROOT/website"
cjpm build -o cactor_website
exec ./target/release/bin/cactor_website
