"""
Assets (antes "Datasets"): representan datos producidos/consumidos por los DAGs.
Permiten la PROGRAMACIÓN POR DATOS: un DAG se ejecuta cuando otro actualiza un asset.

  simulador_fuentes  --(landing_ventas)-->  etl_ventas_dw
  etl_ventas_dw      --(dw_fact_ventas)-->  mart_ventas_diarias  --(dw_agg_ventas_diarias)
"""
from pathlib import Path

from airflow.sdk import Asset

_DATA_DIR = Path(__file__).resolve().parents[2] / "data"

LANDING_VENTAS = Asset(name="landing_ventas", uri=f"file://{_DATA_DIR / 'landing'}")
FACT_VENTAS = Asset(name="dw_fact_ventas",
                    uri="postgres://localhost:5433/dw_central/dw/fact_ventas")
AGG_VENTAS = Asset(name="dw_agg_ventas_diarias",
                   uri="postgres://localhost:5433/dw_central/dw/agg_ventas_diarias")
