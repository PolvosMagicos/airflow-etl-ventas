#!/usr/bin/env bash
# =============================================================================
#  Inicia PostgreSQL y los 4 componentes de Airflow 3 como procesos separados:
#    api-server    -> interfaz web + API REST + Execution API   (puerto 8080)
#    scheduler     -> decide qué tareas ejecutar y las lanza (LocalExecutor)
#    dag-processor -> lee y serializa los archivos de la carpeta dags/
#    triggerer     -> ejecuta tareas diferidas (deferrable / async)
#  Logs en ./run/<componente>.log    PIDs en ./run/<componente>.pid
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$RUN_DIR"

if ! pg_ctl -D "$PGDATA" status >/dev/null 2>&1; then
  echo ">> Iniciando PostgreSQL (puerto $PGPORT)"
  pg_ctl -D "$PGDATA" -l "$RUN_DIR/postgres.log" -w start >/dev/null
fi

iniciar () {   # $1 = componente de airflow
  local pidf="$RUN_DIR/$1.pid"
  if [ -f "$pidf" ] && kill -0 "$(cat "$pidf")" 2>/dev/null; then
    echo "   $1 ya está corriendo (pid $(cat "$pidf"))"
    return
  fi
  # setsid: cada componente en su propio grupo de procesos (para detenerlo limpio)
  setsid nohup airflow "$1" >"$RUN_DIR/$1.log" 2>&1 &
  echo $! > "$pidf"
  echo "   $1 iniciado (pid $!)"
}

echo ">> Iniciando componentes de Airflow"
iniciar api-server
iniciar scheduler
iniciar dag-processor
iniciar triggerer

echo -n ">> Esperando la interfaz web en http://localhost:${AIRFLOW_PORT} "
for _ in $(seq 1 90); do
  if curl -sf "http://localhost:${AIRFLOW_PORT}/api/v2/monitor/health" >/dev/null; then
    echo " OK"
    echo ">> Abrir http://localhost:${AIRFLOW_PORT}   (usuario: admin / clave: admin)"
    exit 0
  fi
  echo -n "."; sleep 2
done
echo " sin respuesta; revisar $RUN_DIR/api-server.log"
exit 1
