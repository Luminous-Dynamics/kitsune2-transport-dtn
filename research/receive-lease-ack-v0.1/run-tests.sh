#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"
PYTHONWARNINGS=error::ResourceWarning python3 -m compileall -q lease_model.py tests
PYTHONWARNINGS=error::ResourceWarning python3 -m unittest discover -s tests -v
