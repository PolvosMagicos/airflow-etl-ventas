#!/usr/bin/env bash
# =============================================================================
#  Deja la demo en su estado inicial (para ensayar o antes de la clase):
#    - vacía el DW, el ERP y las carpetas data/*
#    - borra el historial de ejecuciones de los 3 DAGs (vuelven a aparecer pausados)
#    - genera de nuevo los últimos N días de datos fuente (por defecto 7)
#  Uso:  bash scripts/reiniciar_demo.sh [-y] [dias]
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"

if [ "${1:-}" != "-y" ]; then
  read -r -p "Se borrarán los datos del DW, del ERP y el historial de Airflow. ¿Continuar? [s/N] " r
  [[ "$r" =~ ^[sS]$ ]] || exit 0
else
  shift
fi
DIAS="${1:-7}"

echo ">> Vaciando dw_central y erp_origen"
PGPASSWORD="$DW_DB_PASS" psql -h localhost -p "$PGPORT" -U "$DW_DB_USER" -d "$DW_DB_NAME" -q -v ON_ERROR_STOP=1 <<'EOF'
TRUNCATE dw.fact_ventas, dw.agg_ventas_diarias, dw.dim_fecha, dw.dim_tienda, dw.dim_producto,
         dw.dim_cliente, staging.ventas_raw, staging.ventas_limpias, staging.clientes,
         staging.productos, staging.tiendas, calidad.rechazos, calidad.resultados,
         calidad.auditoria_cargas RESTART IDENTITY;
EOF
PGPASSWORD="$DW_DB_PASS" psql -h localhost -p "$PGPORT" -U "$DW_DB_USER" -d "$DW_DB_NAME" -q \
     -f "$LAB_DIR/sql/dw_central.sql"          # vuelve a crear el CLIENTE ANONIMO
PGPASSWORD="$ERP_DB_PASS" psql -h localhost -p "$PGPORT" -U "$ERP_DB_USER" -d "$ERP_DB_NAME" -q \
     -c "TRUNCATE clientes, productos RESTART IDENTITY"

echo ">> Limpiando carpetas de datos"
rm -rf "$DATA_DIR"/{landing,procesados,reportes,alertas}/*

echo ">> Borrando historial de ejecuciones"
for d in etl_ventas_dw mart_ventas_diarias simulador_fuentes; do
  airflow dags delete "$d" --yes >/dev/null 2>&1 && echo "   $d" || true
done

echo ">> Generando $DIAS día(s) de datos fuente"
python "$LAB_DIR/scripts/generar_datos.py" --dias "$DIAS" | cut -c1-150
echo ">> Listo. Los DAGs reaparecen (pausados) en unos segundos."
