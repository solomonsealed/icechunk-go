#!/usr/bin/env bash
# Builds the Go WebAssembly module and copies Go's JS support file next to it.
# Prints the build command and the module's size, raw and compressed, which
# CI's wasm-size workflow reports: this script alone sets the target, the
# flags and the compression.
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p build
target=(GOOS=js GOARCH=wasm)
flags=(-trimpath -ldflags="-s -w")
compress=(gzip -9)
echo "${target[*]} go build$(printf ' %q' "${flags[@]}") -o build/app.wasm ."
env "${target[@]}" go build "${flags[@]}" -o build/app.wasm .
goroot="$(go env GOROOT)"
# -f replaces an earlier run's copy, which is read-only when GOROOT is a
# toolchain in the module cache (GOTOOLCHAIN=go1.x.y).
if [ -f "$goroot/lib/wasm/wasm_exec.js" ]; then
  cp -f "$goroot/lib/wasm/wasm_exec.js" build/
else
  cp -f "$goroot/misc/wasm/wasm_exec.js" build/ # Go < 1.24
fi
raw=$(wc -c < build/app.wasm | tr -d ' ')
gz=$("${compress[@]}" -c build/app.wasm | wc -c | tr -d ' ')
echo "build/app.wasm: $raw bytes ($gz bytes gzipped with ${compress[*]})"
