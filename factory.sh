#!/usr/bin/env bash
# Usage: ./factory.sh setup | run TICKET | approve TICKET --by NAME | ship TICKET | watch | status
set -euo pipefail
cd "$(dirname "$0")"
command -v uv >/dev/null || { echo "uv is needed: https://docs.astral.sh/uv/getting-started/installation/"; exit 1; }
if [ "${1:-}" = "setup" ]; then
    uv sync --locked
    # The factory merges into the repository it lives in, so it gets its own.
    if [ ! -e .git ]; then
        git init -q -b main
        git add -A
        git -c user.name=dbt-factory -c user.email=dbt-factory@localhost commit -q -m "Start the dbt factory"
    fi
    echo "Ready. Try: uv run factory demo"
    exit
fi
exec uv run factory "$@"
