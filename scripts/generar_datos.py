#!/usr/bin/env python
"""
Genera los datos de las FUENTES para la demo (sin pasar por Airflow).

  python scripts/generar_datos.py                 # siembra ERP + últimos 7 días
  python scripts/generar_datos.py --dias 3
  python scripts/generar_datos.py --fecha 2026-12-09 --pct-errores 0.30

Requiere: source scripts/env.sh  (usa PGHOST/PGPORT/ERP_DB_* y DATA_DIR)
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import date, timedelta
from pathlib import Path

import psycopg2

LAB_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(LAB_DIR / "dags"))
from comun.generador import sembrar_erp, simular_dia  # noqa: E402


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--dias", type=int, default=7, help="cantidad de días hacia atrás (desde ayer)")
    p.add_argument("--fecha", type=date.fromisoformat, help="generar solo esta fecha (AAAA-MM-DD)")
    p.add_argument("--pct-errores", type=float, default=0.06, help="proporción de líneas con errores")
    args = p.parse_args()

    data_dir = Path(os.environ.get("DATA_DIR", LAB_DIR / "data"))
    conn = psycopg2.connect(host=os.environ.get("PGHOST", "localhost"),
                            port=os.environ.get("PGPORT", "5433"),
                            dbname=os.environ.get("ERP_DB_NAME", "erp_origen"),
                            user=os.environ.get("ERP_DB_USER", "erp_user"),
                            password=os.environ.get("ERP_DB_PASS", "erp_pass"))
    try:
        print("ERP sembrado:", sembrar_erp(conn))
        ayer = date.today() - timedelta(days=1)
        fechas = [args.fecha] if args.fecha else [ayer - timedelta(days=i) for i in range(args.dias - 1, -1, -1)]
        for f in fechas:
            r = simular_dia(conn, f, data_dir / "landing", data_dir / "maestros", args.pct_errores)
            print(json.dumps(r, ensure_ascii=False))
    finally:
        conn.close()


if __name__ == "__main__":
    main()
