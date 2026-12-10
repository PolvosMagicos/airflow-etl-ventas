#!/usr/bin/env bash
# =============================================================================
#  Paso 1: Instalar Apache Airflow en un entorno virtual de Python
#  Método oficial: pip + archivo de "constraints" (versiones probadas juntas)
#  https://airflow.apache.org/docs/apache-airflow/stable/installation/installing-from-pypi.html
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"

PY_VER="$("$PYTHON_BIN" -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PY_VER}.txt"

echo ">> Python ${PY_VER}  |  Airflow ${AIRFLOW_VERSION}"
echo ">> Constraints: ${CONSTRAINTS_URL}"

if [ ! -d "$VENV_DIR" ]; then
  echo ">> Creando entorno virtual en $VENV_DIR"
  "$PYTHON_BIN" -m venv "$VENV_DIR"
fi
# shellcheck disable=SC1091
source "$VENV_DIR/bin/activate"

pip install --upgrade pip

# Núcleo de Airflow + proveedores usados en la demo:
#   postgres   -> PostgresHook / conexión a las bases origen y central
#   common-sql -> SQLExecuteQueryOperator y operadores de calidad de datos (SQLColumnCheck...)
#   standard   -> FileSensor, BashOperator, BranchPythonOperator, etc.
pip install "apache-airflow[postgres]==${AIRFLOW_VERSION}" \
            apache-airflow-providers-common-sql \
            apache-airflow-providers-standard \
            pandas \
            --constraint "${CONSTRAINTS_URL}"

# Herramienta de pruebas (tests/)
pip install pytest

echo
airflow version
echo ">> Instalación completa."
