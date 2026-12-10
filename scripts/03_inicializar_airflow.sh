#!/usr/bin/env bash
# =============================================================================
#  Paso 3: Inicializar Airflow
#    - Migra (crea) el esquema de metadatos en PostgreSQL (airflow_meta)
#    - Usuario de la interfaz web: admin / admin
#    - Conexiones a las bases origen y central
#    - Variables usadas por los DAGs
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$AIRFLOW_HOME" "$RUN_DIR" \
         "$DATA_DIR"/{landing,procesados,maestros,reportes}

echo ">> airflow db migrate (metadatos en ${AF_DB_NAME}@${PGHOST}:${PGPORT})"
airflow db migrate

# Contraseña fija para la demo (Simple Auth Manager lee este JSON)
if [ ! -f "$AIRFLOW_HOME/passwords.json" ]; then
  echo '{"admin": "admin"}' > "$AIRFLOW_HOME/passwords.json"
fi

echo ">> Conexiones"
crear_conexion () {   # $1=id  $2=uri  $3=descripción
  airflow connections delete "$1" >/dev/null 2>&1 || true
  airflow connections add "$1" --conn-uri "$2" --conn-description "$3" >/dev/null
  echo "   $1 -> ${2%%:*}://...@${2##*@}"
}
crear_conexion erp_origen \
  "postgresql://${DW_DB_USER}:${DW_DB_PASS}@${PGHOST}:${PGPORT}/${ERP_DB_NAME}" \
  "ERP origen (solo lectura para el ETL)"
crear_conexion erp_admin \
  "postgresql://${ERP_DB_USER}:${ERP_DB_PASS}@${PGHOST}:${PGPORT}/${ERP_DB_NAME}" \
  "ERP origen con escritura (lo usa el simulador de fuentes)"
crear_conexion dw_central \
  "postgresql://${DW_DB_USER}:${DW_DB_PASS}@${PGHOST}:${PGPORT}/${DW_DB_NAME}" \
  "Data Warehouse central (destino)"

echo ">> Variables"
airflow variables set etl_umbral_rechazo_pct 15            >/dev/null
airflow variables set etl_landing_dir      "$DATA_DIR/landing"    >/dev/null
airflow variables set etl_procesados_dir   "$DATA_DIR/procesados" >/dev/null
airflow variables set etl_maestros_dir     "$DATA_DIR/maestros"   >/dev/null
airflow variables set etl_reportes_dir     "$DATA_DIR/reportes"   >/dev/null
airflow variables list

echo ">> Airflow inicializado. Usuario web: admin / admin"
