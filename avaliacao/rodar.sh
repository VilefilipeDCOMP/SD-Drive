#!/usr/bin/env bash
set -eu
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
python_avaliacao=${SD_PARTE2_PYTHON:-.venv/bin/python}
fonte_avaliacao=${SD_PARTE2_FONTE:-$PWD}
stubs=$(mktemp -d /tmp/sdparte2-stubs.XXXXXXXX)
trap 'rm -r -- "$stubs"' EXIT
export PYTHONDONTWRITEBYTECODE=1
export PYTHONPATH="$stubs:$fonte_avaliacao/src:$PWD/avaliacao"
"$python_avaliacao" -m grpc_tools.protoc -I"$fonte_avaliacao/proto" --python_out="$stubs" --grpc_python_out="$stubs" "$fonte_avaliacao/proto/dcomp_drive.proto"
"$python_avaliacao" avaliacao/executar.py "$@"
