#!/usr/bin/env bash
# =============================================================================
#  Instalación completa desde cero (pasos 1 a 4) y arranque de servicios.
#    bash scripts/instalar_todo.sh
# =============================================================================
set -euo pipefail
DIR="$(cd "$(dirname "$0")" && pwd)"

echo "================ 1/5 Instalar Apache Airflow ================"
bash "$DIR/01_instalar_airflow.sh"
echo "================ 2/5 PostgreSQL (metadatos, origen, central) ="
bash "$DIR/02_configurar_postgres.sh"
echo "================ 3/5 Inicializar Airflow ===================="
bash "$DIR/03_inicializar_airflow.sh"
echo "================ 4/5 Datos de las fuentes (7 días) =========="
source "$DIR/env.sh"
python "$DIR/generar_datos.py" --dias 7 | cut -c1-150
echo "================ 5/5 Iniciar servicios ======================"
bash "$DIR/iniciar.sh"
