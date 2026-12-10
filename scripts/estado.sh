#!/usr/bin/env bash
# =============================================================================
#  Muestra el estado de PostgreSQL, de cada componente de Airflow y de los DAGs.
# =============================================================================
set -uo pipefail
source "$(dirname "$0")/env.sh"

echo "== PostgreSQL =="
pg_isready -h localhost -p "$PGPORT"

echo; echo "== Procesos de Airflow =="
for comp in api-server scheduler dag-processor triggerer; do
  pidf="$RUN_DIR/$comp.pid"
  if [ -f "$pidf" ] && kill -0 "$(cat "$pidf")" 2>/dev/null; then
    printf "   %-14s CORRIENDO (pid %s)\n" "$comp" "$(cat "$pidf")"
  else
    printf "   %-14s detenido\n" "$comp"
  fi
done

echo; echo "== Salud reportada por la API (/api/v2/monitor/health) =="
curl -s "http://localhost:${AIRFLOW_PORT}/api/v2/monitor/health" \
  | python -m json.tool 2>/dev/null || echo "   api-server no responde"

echo; echo "== DAGs =="
airflow dags list -o table 2>/dev/null | grep -vE "warning|Warning" || true
