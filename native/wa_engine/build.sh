#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

export MACOSX_DEPLOYMENT_TARGET="${MACOSX_DEPLOYMENT_TARGET:-15.0}"
export CGO_ENABLED=1

go build -buildmode=c-archive -o libwa_engine.a .

ls -lh libwa_engine.a libwa_engine.h
