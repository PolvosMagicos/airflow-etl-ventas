"""
### Simulador de sistemas fuente

Genera la actividad de un día en las fuentes para poder demostrar el ETL en vivo:

* **ERP (PostgreSQL `erp_origen`)**: registra clientes nuevos y cambia el precio de un producto.
* **POS de cada tienda**: deja `ventas_<tienda>_<fecha>.csv` en `data/landing/`
  (T03 usa otro formato: `;`, coma decimal, fecha dd/mm/aaaa, otras columnas).
* **Maestro de tiendas**: `data/maestros/tiendas.json`.

Parámetro `pct_errores`: proporción de líneas con errores inyectados.
Con un valor alto (ej. `0.4`) el ETL rechaza el lote por **calidad insuficiente**.
"""
from __future__ import annotations

from contextlib import closing
from datetime import date, timedelta

import pendulum
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Param, Variable, dag, task

from comun.assets import LANDING_VENTAS
from comun.generador import sembrar_erp, simular_dia

TZ = "America/Lima"


@dag(
    dag_id="simulador_fuentes",
    description="Genera datos de prueba en el ERP y archivos CSV/JSON de las tiendas",
    schedule=None,                              # solo ejecución manual
    start_date=pendulum.datetime(2026, 12, 1, tz=TZ),
    catchup=False,
    params={
        "fecha": Param(None, type=["null", "string"], format="date", title="Fecha de las ventas",
                       description="Vacío = ayer"),
        "pct_errores": Param(0.06, type="number", minimum=0, maximum=0.9,
                             title="Proporción de líneas con errores"),
    },
    tags=["lab12", "simulador"],
    doc_md=__doc__,
)
def simulador_fuentes():

    @task
    def preparar_erp() -> dict:
        """Carga inicial del ERP (idempotente: solo inserta lo que falta)."""
        with closing(PostgresHook("erp_admin").get_conn()) as conn:
            return sembrar_erp(conn)

    @task(outlets=[LANDING_VENTAS])
    def generar_dia(**context) -> dict:
        p = context["params"]
        fecha = (date.fromisoformat(str(p["fecha"])[:10]) if p.get("fecha")
                 else pendulum.now(TZ).date() - timedelta(days=1))
        with closing(PostgresHook("erp_admin").get_conn()) as conn:
            resumen = simular_dia(conn, fecha,
                                  landing_dir=Variable.get("etl_landing_dir"),
                                  maestros_dir=Variable.get("etl_maestros_dir"),
                                  pct_errores=float(p["pct_errores"]))
        print("Fuentes generadas:", resumen)
        return resumen

    preparar_erp() >> generar_dia()


simulador_fuentes()
