#!/usr/bin/env bash
# Usage: ./factory.sh setup | run TICKET | approve TICKET --by NAME | ship TICKET | watch | status
set -euo pipefail
cd "$(dirname "$0")"
if [ "${1:-}" = "setup" ]; then
    python3 -c 'import sys; sys.exit(sys.version_info[:2] < (3, 13))' || { echo "Python 3.13 or newer is needed."; exit 1; }
    [ -d .venv ] || python3 -m venv .venv
    .venv/bin/pip install -q -r requirements.txt
    # The factory merges into the repository it lives in, so it gets its own.
    if [ ! -e .git ]; then
        git init -q -b main
        git add -A
        git -c user.name=dbt-factory -c user.email=dbt-factory@localhost commit -q -m "Start the dbt factory"
    fi
    echo "Ready. Try: ./factory.sh run DATA-101 --agent replay"
    exit
fi
[ -x .venv/bin/python ] || { echo "Run ./factory.sh setup first."; exit 1; }
exec .venv/bin/python -m factory "$@"
