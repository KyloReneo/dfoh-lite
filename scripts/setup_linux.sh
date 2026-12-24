#!/usr/bin/env bash
# Install into this checkout's isolated venv, then run existing offline preflight.
set -Eeuo pipefail
trap 'printf "ERROR: setup failed at line %s; no production job was started.\n" "$LINENO" >&2' ERR

if [[ "${1:-}" == "--help" ]]; then
    printf '%s\n' 'Usage: DFOH_DATA_ROOT=/srv/dfoh [PYTHON312=/path/to/python3.12] bash scripts/setup_linux.sh' \
        'Requires Linux, an existing writable absolute data root, and Python 3.12.' \
        'No global packages, OS Python changes, downloads of source datasets, or processing jobs.'
    exit 0
fi
[[ $# -eq 0 ]] || { echo 'ERROR: unexpected argument; use --help.' >&2; exit 2; }
[[ "$(uname -s)" == Linux ]] || { echo 'ERROR: this setup script requires Linux.' >&2; exit 1; }
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
PYTHON="${PYTHON312:-python3.12}"
command -v "$PYTHON" >/dev/null 2>&1 || {
    echo 'ERROR: Python 3.12 is unavailable. Install it separately; set PYTHON312 to its executable. See docs/SERVER_DEPLOYMENT.md.' >&2
    exit 1
}
"$PYTHON" -c 'import struct,sys; assert sys.version_info[:2] == (3,12) and struct.calcsize("P")==8, "Require 64-bit Python 3.12"'
DATA_ROOT="${DFOH_DATA_ROOT:-/srv/dfoh}"
[[ "$DATA_ROOT" == /* && -d "$DATA_ROOT" && -w "$DATA_ROOT" && -x "$DATA_ROOT" ]] || {
    echo "ERROR: data root must be an existing writable/searchable absolute directory: $DATA_ROOT" >&2
    exit 1
}
cd -- "$ROOT"
if [[ -e .venv ]]; then
    [[ -x .venv/bin/python ]] || { echo 'ERROR: existing .venv is not a Linux venv; refusing replacement.' >&2; exit 1; }
    .venv/bin/python -c 'import sys; assert sys.version_info[:2] == (3,12) and sys.prefix != sys.base_prefix, "Existing .venv must use Python 3.12; use a separate checkout instead of deleting it blindly"'
else
    "$PYTHON" -m venv .venv
fi
VENV_PYTHON="$ROOT/.venv/bin/python"
export PIP_REQUIRE_VIRTUALENV=true
export PYTHONNOUSERSITE=1
unset PYTHONHOME PYTHONPATH PIP_TARGET PIP_PREFIX PIP_USER
"$VENV_PYTHON" -m pip --isolated install --upgrade pip
"$VENV_PYTHON" -m pip --isolated install -e '.[dev,bgpkit]'
"$VENV_PYTHON" -m pip --isolated check
"$VENV_PYTHON" - <<'PY'
import importlib
import sys
modules = ('pybgpkit_parser', 'pyarrow', 'duckdb', 'networkx', 'pydantic', 'ijson', 'psutil')
for name in modules:
    try:
        module = importlib.import_module(name)
    except Exception as exc:
        raise SystemExit(f'ERROR: required import {name} failed: {exc}. Check Python 3.12 Linux wheels/native libraries; no production fallback is allowed.') from exc
    print(f'IMPORT OK: {name} {getattr(module, "__version__", "available")}')
print(f'Venvironment: {sys.executable}')
PY
"$VENV_PYTHON" "$ROOT/scripts/server_preflight.py" \
    --root "$ROOT" --config configs/server.yaml --data-root "$DATA_ROOT"
printf '%s\n' 'Setup/preflight passed. No processing service or pipeline has been started.'
