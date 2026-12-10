"""
### Data mart de ventas diarias (programado POR DATOS)

No tiene horario: se ejecuta **automáticamente cada vez que `etl_ventas_dw`
actualiza el asset `dw_fact_ventas`** (data-aware scheduling).

1. Refresca `dw.agg_ventas_diarias` (ventas por día, tienda y categoría).
2. Verifica que el total del mart cuadre con la tabla de hechos.
3. Exporta un reporte CSV del día cargado a `data/reportes/`.
"""
from __future__ import annotations

from pathlib import Path

import pendulum
from airflow.providers.common.sql.operators.sql import SQLCheckOperator, SQLExecuteQueryOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Variable, dag, task

from comun.assets import AGG_VENTAS, FACT_VENTAS
from comun.notificaciones import notificar_falla

DW = "dw_central"


@dag(
    dag_id="mart_ventas_diarias",
    description="Agregados para reportes; se dispara cuando el ETL carga fact_ventas",
    schedule=[FACT_VENTAS],                      # <- programación por datos
    start_date=pendulum.datetime(2026, 12, 1, tz="America/Lima"),
    catchup=False,
    max_active_runs=1,                           # un refresco a la vez (ej. durante un backfill)
    default_args={"owner": "equipo_bi", "retries": 1, "on_failure_callback": notificar_falla},
    tags=["lab12", "mart", "reportes"],
    doc_md=__doc__,
)
def mart_ventas_diarias():

    refrescar = SQLExecuteQueryOperator(
        task_id="refrescar_agg_ventas", conn_id=DW, sql="sql/refrescar_agg_ventas.sql",
        split_statements=True, outlets=[AGG_VENTAS],
    )

    cuadre = SQLCheckOperator(
        task_id="verificar_cuadre_mart_vs_hechos", conn_id=DW,
        sql="""SELECT (SELECT COALESCE(SUM(monto_total), 0) FROM dw.agg_ventas_diarias)
                    = (SELECT COALESCE(SUM(monto_total), 0) FROM dw.fact_ventas) AS total_cuadra""",
    )

    @task
    def exportar_reporte(**context) -> list[str]:
        # Fechas que vienen en los eventos del asset (las publica registrar_auditoria)
        fechas = set()
        for eventos in (context.get("triggering_asset_events") or {}).values():
            for ev in eventos:
                if ev.extra and ev.extra.get("fecha"):
                    fechas.add(ev.extra["fecha"])
        dw = PostgresHook(DW)
        if not fechas:                            # ejecución manual: el último día cargado
            fechas = {str(dw.get_first("SELECT MAX(fecha) FROM dw.agg_ventas_diarias")[0])}

        salida = Path(Variable.get("etl_reportes_dir"))
        salida.mkdir(parents=True, exist_ok=True)
        generados = []
        for fecha in sorted(fechas):
            df = dw.get_df(
                "SELECT fecha, cod_tienda, tienda, categoria, tickets, unidades, monto_total, "
                "ticket_promedio FROM dw.agg_ventas_diarias WHERE fecha = %(f)s "
                "ORDER BY cod_tienda, monto_total DESC", parameters={"f": fecha})
            archivo = salida / f"reporte_ventas_{fecha}.csv"
            df.to_csv(archivo, index=False)
            generados.append(str(archivo))
            print(f"\n=== Ventas {fecha} por tienda (S/) ===")
            print(df.groupby("tienda")[["tickets", "unidades", "monto_total"]].sum().to_string())
            print(f"Reporte: {archivo}")
        return generados

    refrescar >> cuadre >> exportar_reporte()


mart_ventas_diarias()
