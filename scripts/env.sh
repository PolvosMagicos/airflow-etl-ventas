#!/usr/bin/env bash
# =============================================================================
#  Variables de entorno del laboratorio Apache Airflow
#  Uso:  source scripts/env.sh
#
#  Toda la configuración de Airflow se hace con variables AIRFLOW__SECCION__CLAVE
#  (tienen prioridad sobre airflow.cfg), así queda visible en un solo lugar.
# =============================================================================

LAB_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export LAB_DIR

# --- Versiones ---------------------------------------------------------------
export AIRFLOW_VERSION="3.4.0"
export PYTHON_BIN="${PYTHON_BIN:-python3}"

# --- Rutas -------------------------------------------------------------------
export VENV_DIR="$LAB_DIR/.venv"
export AIRFLOW_HOME="$LAB_DIR/airflow_home"
export DATA_DIR="$LAB_DIR/data"
export RUN_DIR="$LAB_DIR/run"          # PIDs y logs de los servicios

# --- PostgreSQL local (instancia propia del laboratorio, puerto 5433) ---------
export PGDATA="$LAB_DIR/.pgdata"
export PGHOST="localhost"
export PGPORT="5433"
export PG_SUPERUSER="postgres"
export PG_SUPERPASS="postgres"
export PGOPTIONS="--client-min-messages=warning"   # oculta NOTICEs de psql

# Binarios de PostgreSQL (initdb, pg_ctl...). En Debian/Ubuntu están en
# /usr/lib/postgresql/<ver>/bin; en NixOS se resuelve el enlace simbólico real.
if command -v initdb >/dev/null 2>&1; then
  PG_BIN="$(dirname "$(readlink -f "$(command -v initdb)")")"
else
  PG_BIN="$(ls -d /usr/lib/postgresql/*/bin 2>/dev/null | sort -V | tail -1)"
fi
if [ -n "${PG_BIN:-}" ]; then
  case ":$PATH:" in *":$PG_BIN:"*) ;; *) export PATH="$PG_BIN:$PATH" ;; esac
fi

# Base de metadatos de Airflow
export AF_DB_NAME="airflow_meta"
export AF_DB_USER="airflow"
export AF_DB_PASS="airflow"

# Base origen (sistema transaccional / ERP de tiendas)
export ERP_DB_NAME="erp_origen"
export ERP_DB_USER="erp_user"
export ERP_DB_PASS="erp_pass"

# Base central (Data Warehouse)
export DW_DB_NAME="dw_central"
export DW_DB_USER="etl_user"
export DW_DB_PASS="etl_pass"

# --- Configuración de Airflow --------------------------------------------------
export AIRFLOW__CORE__DAGS_FOLDER="$LAB_DIR/dags"
export AIRFLOW__CORE__EXECUTOR="LocalExecutor"
export AIRFLOW__CORE__PARALLELISM="16"
export AIRFLOW__CORE__LOAD_EXAMPLES="False"
export AIRFLOW__CORE__DEFAULT_TIMEZONE="America/Lima"
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION="True"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://${AF_DB_USER}:${AF_DB_PASS}@${PGHOST}:${PGPORT}/${AF_DB_NAME}"

# API server (UI web + REST API + Execution API) en el puerto 8080
export AIRFLOW_PORT="${AIRFLOW_PORT:-8080}"
export AIRFLOW__API__HOST="0.0.0.0"
export AIRFLOW__API__PORT="$AIRFLOW_PORT"
export AIRFLOW__API__BASE_URL="http://localhost:${AIRFLOW_PORT}"
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://localhost:${AIRFLOW_PORT}/execution/"

# Autenticación (Simple Auth Manager): usuario admin / contraseña en passwords.json
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS="admin:admin"
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="$AIRFLOW_HOME/passwords.json"

# El DAG processor detecta archivos nuevos rápido (útil en clase)
export AIRFLOW__DAG_PROCESSOR__REFRESH_INTERVAL="20"
export AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL="10"

# El paquete dags/comun (código compartido) debe ser importable en todos los procesos
export PYTHONPATH="$LAB_DIR/dags${PYTHONPATH:+:$PYTHONPATH}"

# --- NixOS: las ruedas "manylinux" (numpy, pandas, psycopg2...) necesitan
#     libstdc++/zlib en la ruta de búsqueda. En otras distros no hace falta.
if [ -e /etc/NIXOS ] && [ -n "${NIX_LD_LIBRARY_PATH:-}" ]; then
  export LD_LIBRARY_PATH="${NIX_LD_LIBRARY_PATH}${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi

# Activar el entorno virtual si ya existe
if [ -f "$VENV_DIR/bin/activate" ]; then
  # shellcheck disable=SC1091
  source "$VENV_DIR/bin/activate"
fi
