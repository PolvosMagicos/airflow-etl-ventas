"""Utilidades para mover DataFrames hacia PostgreSQL dentro de una transacción."""
from __future__ import annotations

import math
from contextlib import closing
from datetime import datetime

import pandas as pd

try:                                    # PostgresHook usa psycopg 3 con SQLAlchemy 2
    from psycopg.types.json import Jsonb as _Json
except ImportError:                     # pragma: no cover - respaldo para psycopg2
    from psycopg2.extras import Json as _Json


def _nativo(valor):
    """Convierte tipos de numpy/pandas a tipos de Python que entiende el driver."""
    if valor is None:
        return None
    if isinstance(valor, (dict, list)):
        return _Json(valor)
    if isinstance(valor, pd.Timestamp):
        return None if pd.isna(valor) else valor.to_pydatetime()
    if isinstance(valor, float) and math.isnan(valor):
        return None
    if hasattr(valor, "item") and not isinstance(valor, (str, datetime)):
        return valor.item()             # numpy.int64 -> int, numpy.float64 -> float
    if valor is pd.NA or valor is pd.NaT:
        return None
    return valor


def insertar_df(hook, tabla: str, df: pd.DataFrame,
                borrar_sql: str | None = None, borrar_params=None) -> int:
    """Borra (opcional) e inserta el DataFrame en UNA sola transacción.
    Si algo falla no queda nada a medias (idempotencia de la tarea)."""
    columnas = list(df.columns)
    filas = [tuple(_nativo(v) for v in fila) for fila in df.itertuples(index=False, name=None)]
    sql = (f"INSERT INTO {tabla} ({', '.join(columnas)}) "
           f"VALUES ({', '.join(['%s'] * len(columnas))})")
    with closing(hook.get_conn()) as conn:
        with conn.cursor() as cur:
            if borrar_sql:
                cur.execute(borrar_sql, borrar_params)
            if filas:
                cur.executemany(sql, filas)
        conn.commit()
    return len(filas)
