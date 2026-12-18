#!/usr/bin/env bash
# 在 Linux 构建机上执行。只更新代码、构建和导出镜像，不启动或替换服务。
set -euo pipefail

usage() {
    cat <<'EOF'
用法：bash deploy/deploy.sh [--no-pull] [标签]
  bash deploy/deploy.sh                  快进更新当前分支，以 git-<提交号> 为标签
  bash deploy/deploy.sh rc53.1           更新并导出 new-api:rc53.1
  bash deploy/deploy.sh --no-pull rc53.1 仅打包当前提交，不拉取远端
产物在 build/ 下，包含可直接 docker load 的 .tar.gz 和 .sha256 校验文件。
EOF
}

if [[ ${1-} == -h || ${1-} == --help ]]; then
    usage
    exit 0
fi
pull=true
if [[ ${1-} == --no-pull ]]; then
    pull=false
    shift
fi
tag=${1-}
tag=${tag#new-api:}
if (( $# > 1 )) || [[ $# == 1 && ! $tag =~ ^[a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127}$ ]]; then
    usage >&2
    exit 2
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."
mkdir -p build
exec 9>build/.package.lock
flock -n 9 || { echo '已有打包任务正在运行。' >&2; exit 1; }

changes=$(git status --porcelain)
if [[ -n $changes ]]; then
    printf '工作区有未提交的改动，已停止打包。\n%s\n' "$changes" >&2
    exit 1
fi
revision=$(git rev-parse HEAD)
if [[ $pull == true ]]; then
    git pull --ff-only --no-rebase --no-tags
    updated=$(git rev-parse HEAD)
    upstream=$(git rev-parse '@{upstream}')
    if [[ $updated != "$upstream" ]]; then
        echo '本地与上游提交不一致，已停止打包。仅打包本地提交请用 --no-pull。' >&2
        exit 1
    fi
    # 本次更新也可能修改了打包脚本。
    if [[ $revision != "$updated" ]]; then
        exec bash deploy/deploy.sh --no-pull "$@"
    fi
fi

version="git-${revision:0:12}"
tag=${tag:-$version}
image="new-api:$tag"
archive="new-api-$tag-linux-amd64.tar.gz"
printf '分支 %s\n提交 %s\n镜像 %s\n' "$(git branch --show-current)" "$revision" "$image"

# 只导出该提交的源码，避免将本机配置、测试目录或历史镜像送入构建上下文。
tmp=$(mktemp -d "$PWD/build/.package.XXXXXXXX")
trap 'rm -rf -- "$tmp"' EXIT
mkdir "$tmp/src"
git archive "$revision" | tar -xf - -C "$tmp/src"
printf '%s\n' "$version" > "$tmp/src/VERSION"

# 在支持资源限制的 Buildx 上，为同机运行的服务保留余量。
limits=()
if [[ $(docker buildx build --help) == *--resource* ]]; then
    limits=(--resource cpu-quota=200000 --resource memory=3500m)
fi
docker buildx build --load --platform linux/amd64 "${limits[@]}" \
    --label "org.opencontainers.image.revision=$revision" \
    --label "org.opencontainers.image.version=$version" \
    --tag "new-api:$version" "$tmp/src"
actual=$(docker run --rm --network none --pull=never "new-api:$version" --version)
if [[ $actual != "$version" ]]; then
    printf '镜像版本校验失败，预期 %s，实际 %s。\n' "$version" "$actual" >&2
    exit 1
fi
if [[ $tag != "$version" ]]; then
    docker image tag "new-api:$version" "$image"
fi

docker image save "$image" | gzip -n -3 > "$tmp/$archive"
gzip -t "$tmp/$archive"
(cd "$tmp" && sha256sum "$archive" > "$archive.sha256")
mv -f "$tmp/$archive" "$tmp/$archive.sha256" build/
printf '打包完成 %s\n复制 %s/build/ 下的两个文件到目标机，在同一目录执行\n' "$image" "$PWD"
printf '  sha256sum -c %s.sha256 && docker load -i %s\n' "$archive" "$archive"
