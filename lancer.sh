#!/bin/sh
cd "$(dirname "$0")"
(sleep 1; xdg-open http://127.0.0.1:8080 >/dev/null 2>&1 || open http://127.0.0.1:8080 2>/dev/null) &
exec python3 fouine.py serve "$@"
