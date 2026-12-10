#!/usr/bin/env bash
# =============================================================================
#  Detiene los componentes de Airflow.  Con --todo también detiene PostgreSQL.
# =============================================================================
set -uo pipefail
source "$(dirname "$0")/env.sh"

for comp in triggerer dag-processor scheduler api-server; do
  pidf="$RUN_DIR/$comp.pid"
  [ -f "$pidf" ] || continue
  pid="$(cat "$pidf")"
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM -- "-$pid" 2>/dev/null || kill -TERM "$pid"
    for _ in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
    kill -0 "$pid" 2>/dev/null && kill -KILL -- "-$pid" 2>/dev/null
    echo "   $comp detenido"
  fi
  rm -f "$pidf"
done

if [ "${1:-}" = "--todo" ]; then
  pg_ctl -D "$PGDATA" -m fast stop >/dev/null 2>&1 && echo "   PostgreSQL detenido"
fi
