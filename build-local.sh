#!/bin/bash
set -euo pipefail
VERSION=${1:-1.14.0-Mustang.local}
GO=~/go-1.26.11/bin/go
ROOT=$(cd "$(dirname "$0")" && pwd)
LDFLAGS="-X github.com/sagernet/sing-box/constant.Version=${VERSION} $(cat "$ROOT/release/LDFLAGS") -s -w -buildid="
mkdir -p "$ROOT/dist"
build_one() {
  local name=$1 goos=$2 goarch=$3 tags_file=$4 out=$5
  echo "==> $name ($goos/$goarch)"
  TAGS=$(cat "$ROOT/$tags_file")
  CGO_ENABLED=0 GOOS=$goos GOARCH=$goarch $GO build -trimpath -o "$ROOT/dist/$out" -tags "$TAGS" -ldflags "$LDFLAGS" ./cmd/sing-box
}
build_one "windows-amd64" windows amd64 release/DEFAULT_BUILD_TAGS_WINDOWS sing-box-windows-amd64.exe
build_one "linux-amd64" linux amd64 release/DEFAULT_BUILD_TAGS_OTHERS linux-amd64/sing-box
build_one "linux-arm64" linux arm64 release/DEFAULT_BUILD_TAGS_OTHERS linux-arm64/sing-box
echo "done:"
ls -lh "$ROOT/dist/" "$ROOT/dist/"*/*
"$ROOT/dist/linux-amd64/sing-box" version
