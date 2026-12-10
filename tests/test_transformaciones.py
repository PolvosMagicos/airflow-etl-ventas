"""Pruebas de las reglas de calidad y transformación (sin Airflow ni base de datos).

    source scripts/env.sh && pytest -q tests/
"""
from datetime import date, datetime

import pytest

from comun.transformaciones import DNI_ANONIMO, leer_archivo_ventas, validar_y_transformar

FECHA = date(2026, 12, 9)
TIENDAS = {"T01", "T03"}
PRODUCTOS = {"P001", "P006", "P010"}
CLIENTES = {"12345678"}

CSV_T01 = """nro_ticket,fecha_hora,cod_tienda,dni_cliente,cod_producto,cantidad,precio_unitario,medio_pago
T01-1,2026-12-09 10:00:00,T01,12345678,P001,1,2199.00,EFECTIVO
T01-1,2026-12-09 10:00:00,T01,12345678, p006 ,2,39.90,visa
T01-1,2026-12-09 10:00:00,T01,12345678, p006 ,2,39.90,visa
T01-2,2026-12-09 11:00:00,T01,,P010,3,29.90,yape
T01-3,2026-12-09 12:00:00,T01,99999999,P010,1,29.90,Plin
,2026-12-09 12:00:00,T01,12345678,P010,1,29.90,EFECTIVO
T01-4,2026-02-31 25:61:00,T01,12345678,P010,1,29.90,EFECTIVO
T01-5,2026-12-06 12:00:00,T01,12345678,P010,1,29.90,EFECTIVO
T01-6,2026-12-09 12:00:00,T01,12345678,P010,0,29.90,EFECTIVO
T01-7,2026-12-09 12:00:00,T01,12345678,P010,1,-29.90,EFECTIVO
T01-8,2026-12-09 12:00:00,T99,12345678,P010,1,29.90,EFECTIVO
T01-9,2026-12-09 12:00:00,T01,12345678,P999,1,29.90,EFECTIVO
"""

CSV_T03 = """TICKET;FECHA;TIENDA;DOC_CLIENTE;SKU;CANT;PRECIO;PAGO
T03-1;09/12/2026 15:22;T03;12345678;P010;2;26,91;Tarjeta
"""


@pytest.fixture
def raw(tmp_path):
    import pandas as pd
    (tmp_path / "ventas_T01_2026-12-09.csv").write_text(CSV_T01, encoding="utf-8")
    (tmp_path / "ventas_T03_2026-12-09.csv").write_text(CSV_T03, encoding="utf-8")
    return pd.concat([leer_archivo_ventas(p) for p in sorted(tmp_path.glob("*.csv"))], ignore_index=True)


def test_lectura_detecta_formato_t03(raw):
    t03 = raw[raw["archivo_origen"] == "ventas_T03_2026-12-09.csv"].iloc[0]
    assert t03["cod_producto"] == "P010"          # columna SKU mapeada
    assert t03["precio_unitario"] == "26,91"       # todavía texto
    assert raw["nro_linea"].min() == 2             # la línea 1 es la cabecera


def test_cada_regla_rechaza_lo_que_corresponde(raw):
    res = validar_y_transformar(raw, FECHA, TIENDAS, PRODUCTOS, CLIENTES)
    assert res.metricas["filas_leidas"] == 13
    assert res.metricas["rechazos_por_regla"] == {
        "R01": 1, "R02": 2, "R03": 1, "R04": 1, "R05": 1, "R06": 1, "R07": 1}
    assert res.metricas["filas_validas"] == 5
    assert res.metricas["filas_rechazadas"] + res.metricas["filas_validas"] == 13


def test_transformaciones(raw):
    res = validar_y_transformar(raw, FECHA, TIENDAS, PRODUCTOS, CLIENTES)
    df = res.limpias.set_index(["nro_ticket", "cod_producto"])
    # código " p006 " corregido y medio de pago homologado
    assert df.loc[("T01-1", "P006"), "medio_pago"] == "TARJETA"
    assert df.loc[("T01-2", "P010"), "medio_pago"] == "BILLETERA_DIGITAL"
    # cliente vacío o desconocido -> anónimo
    assert df.loc[("T01-2", "P010"), "dni_cliente"] == DNI_ANONIMO
    assert df.loc[("T01-3", "P010"), "dni_cliente"] == DNI_ANONIMO
    # formato latino: coma decimal y fecha dd/mm/aaaa
    t03 = df.loc[("T03-1", "P010")]
    assert t03["precio_unitario"] == pytest.approx(26.91)
    assert t03["monto_total"] == pytest.approx(53.82)
    assert t03["fecha_hora"] == datetime(2026, 12, 9, 15, 22)
    # número de línea dentro del ticket
    assert sorted(res.limpias[res.limpias.nro_ticket == "T01-1"]["linea"]) == [1, 2]


def test_resultados_de_calidad(raw):
    res = validar_y_transformar(raw, FECHA, TIENDAS, PRODUCTOS, CLIENTES)
    por_regla = {r["regla"]: r for r in res.resultados}
    assert set(por_regla) == {f"R0{i}" for i in range(1, 10)}
    assert por_regla["R08"]["fallidos"] == 2       # 2 clientes imputados como anónimos
    assert por_regla["R09"]["fallidos"] == 1       # 1 código corregido que sobrevivió
    assert por_regla["R01"]["evaluados"] == 13


def test_lote_vacio_no_falla():
    import pandas as pd
    from comun.transformaciones import COLUMNAS
    vacio = pd.DataFrame(columns=["archivo_origen", "nro_linea", *COLUMNAS])
    res = validar_y_transformar(vacio, FECHA, TIENDAS, PRODUCTOS, CLIENTES)
    assert res.metricas["filas_validas"] == 0 and res.metricas["pct_rechazo"] == 0.0
