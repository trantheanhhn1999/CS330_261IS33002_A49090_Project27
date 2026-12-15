#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
exec .venv/bin/python -m streamlit run dashboard/app.py --server.address 127.0.0.1 "$@"
