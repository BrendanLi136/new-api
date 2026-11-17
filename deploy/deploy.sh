#!/usr/bin/env bash
# 只构建一个 new-api 镜像，其它一律不管。
#
# 用法（在仓库根目录执行）：
#   bash deploy/deploy.sh
#   bash deploy/deploy.sh my-tag:latest    # 可选：指定镜像名和 tag

set -euo pipefail

DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$DIR/.." && pwd)"
IMAGE="${1:-new-api:local}"

BASE_VERSION="$(cd "$ROOT" && git describe --tags --always 2>/dev/null || echo dev)"
printf '%s+%s\n' "$BASE_VERSION" "$(date -u +%Y%m%d%H%M%S)" > "$ROOT/VERSION"

echo "构建 $IMAGE ..."
cd "$ROOT"
DOCKER_BUILDKIT=1 docker build -t "$IMAGE" .
echo "完成：$IMAGE"
