"""
Lectura, validación (calidad de datos) y transformación de las ventas.

Son funciones puras de pandas: no dependen de Airflow, así se pueden probar
por separado (ver tests/test_transformaciones.py).

Reglas de calidad aplicadas (en orden):
  R01  Campos obligatorios completos ............................ RECHAZAR
  R02  Fecha/hora válida y perteneciente al día procesado ........ RECHAZAR
  R03  Cantidad entera mayor que 0 ............................... RECHAZAR
  R04  Precio unitario numérico mayor que 0 ...................... RECHAZAR
  R05  Tienda existe en el maestro de tiendas .................... RECHAZAR
  R06  Producto existe en el catálogo del ERP .................... RECHAZAR
  R07  Línea no duplicada (ticket + producto) .................... DEDUPLICAR
  R08  Cliente identificado en el ERP (si no -> CLIENTE ANONIMO) . CORREGIR
  R09  Formato estándar de códigos y medio de pago ............... CORREGIR
"""
from __future__ import annotations

import csv
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pandas as pd

COLUMNAS = ["nro_ticket", "fecha_hora", "cod_tienda", "dni_cliente",
            "cod_producto", "cantidad", "precio_unitario", "medio_pago"]

# Cada POS usa sus propios nombres de columna -> se mapean al estándar
MAPEO_COLUMNAS = {
    "ticket": "nro_ticket", "fecha": "fecha_hora", "tienda": "cod_tienda",
    "doc_cliente": "dni_cliente", "sku": "cod_producto", "cant": "cantidad",
    "precio": "precio_unitario", "pago": "medio_pago",
}

MEDIOS_PAGO = {
    "efectivo": "EFECTIVO",
    "tarjeta": "TARJETA", "visa": "TARJETA", "mastercard": "TARJETA",
    "yape": "BILLETERA_DIGITAL", "plin": "BILLETERA_DIGITAL",
}

DNI_ANONIMO = "00000000"

REGLAS = {
    "R01": ("Campos obligatorios completos (ticket, fecha, tienda, producto, cantidad, precio)", "RECHAZAR"),
    "R02": ("Fecha/hora valida y del dia procesado", "RECHAZAR"),
    "R03": ("Cantidad entera mayor que 0", "RECHAZAR"),
    "R04": ("Precio unitario numerico mayor que 0", "RECHAZAR"),
    "R05": ("Tienda existe en el maestro de tiendas", "RECHAZAR"),
    "R06": ("Producto existe en el catalogo del ERP (integridad referencial)", "RECHAZAR"),
    "R07": ("Linea no duplicada (ticket + producto)", "DEDUPLICAR"),
    "R08": ("Cliente identificado en el ERP (si no, se asigna CLIENTE ANONIMO)", "CORREGIR"),
    "R09": ("Codigos de ticket/tienda/producto en formato estandar (sin espacios, mayusculas)", "CORREGIR"),
}


@dataclass
class ResultadoCalidad:
    limpias: pd.DataFrame
    rechazos: pd.DataFrame
    resultados: list[dict] = field(default_factory=list)
    metricas: dict = field(default_factory=dict)


# --------------------------------------------------------------------- lectura ---
def leer_archivo_ventas(ruta: str | Path) -> pd.DataFrame:
    """Lee un CSV de ventas detectando el separador y normalizando las columnas.
    Todo se lee como texto: la conversión de tipos es parte de la validación."""
    ruta = Path(ruta)
    with ruta.open(encoding="utf-8") as f:
        dialecto = csv.Sniffer().sniff(f.readline(), delimiters=",;|")
    df = pd.read_csv(ruta, sep=dialecto.delimiter, dtype=str, keep_default_na=False)
    df.columns = [MAPEO_COLUMNAS.get(c.strip().lower(), c.strip().lower()) for c in df.columns]
    faltan = set(COLUMNAS) - set(df.columns)
    if faltan:
        raise ValueError(f"{ruta.name}: faltan columnas {sorted(faltan)}")
    df = df[COLUMNAS].copy()
    df.insert(0, "nro_linea", range(2, len(df) + 2))   # línea física en el archivo (1 = cabecera)
    df.insert(0, "archivo_origen", ruta.name)
    return df


# ---------------------------------------------------------------- conversiones ---
def _a_numero(serie: pd.Series) -> pd.Series:
    """'1.234,50' / '1234,50' / 'S/ 1234.50' -> 1234.5 ; inválido -> NaN"""
    s = serie.astype(str).str.strip().str.replace(r"^S/\s*", "", regex=True)
    coma_decimal = s.str.contains(",", regex=False) & ~s.str.contains(".", regex=False)
    s = s.where(~coma_decimal, s.str.replace(",", ".", regex=False))
    s = s.str.replace(",", "", regex=False)            # separador de miles
    return pd.to_numeric(s, errors="coerce")


def _a_fecha_hora(serie: pd.Series) -> pd.Series:
    s = serie.astype(str).str.strip()
    iso = pd.to_datetime(s, format="%Y-%m-%d %H:%M:%S", errors="coerce")
    latina = pd.to_datetime(s, format="%d/%m/%Y %H:%M", errors="coerce")
    return iso.fillna(latina)


def _normalizar_pago(valor: str) -> str:
    return MEDIOS_PAGO.get(str(valor).strip().lower(), "OTRO")


# ------------------------------------------------------------------ validación ---
def validar_y_transformar(raw: pd.DataFrame, fecha_proceso: date, tiendas: set[str],
                          productos: set[str], clientes: set[str]) -> ResultadoCalidad:
    """Aplica las reglas R01..R09. Devuelve filas limpias, rechazadas y métricas."""
    df = raw.copy()
    for c in COLUMNAS:
        df[c] = df[c].fillna("").astype(str)
    originales = df[COLUMNAS].copy()
    total = len(df)
    rechazos: list[pd.DataFrame] = []
    resultados: list[dict] = []

    def registrar(regla: str, evaluados: int, fallidos: int):
        desc, accion = REGLAS[regla]
        resultados.append({
            "regla": regla, "descripcion": desc, "evaluados": int(evaluados),
            "fallidos": int(fallidos),
            "pct_fallidos": round(100.0 * fallidos / evaluados, 2) if evaluados else 0.0,
            "accion": accion,
        })

    def rechazar(mascara: pd.Series, regla: str, motivo: pd.Series | str):
        nonlocal df
        evaluados = len(df)
        malas = df[mascara]
        if len(malas):
            r = malas[["archivo_origen", "nro_linea"]].copy()
            r["regla"] = regla
            r["motivo"] = motivo[mascara] if isinstance(motivo, pd.Series) else motivo
            r["registro"] = originales.loc[malas.index].to_dict(orient="records")
            rechazos.append(r)
        registrar(regla, evaluados, len(malas))
        df = df[~mascara]

    # --- R09 (primero se estandariza el formato, luego se valida) ---
    df["nro_ticket"] = df["nro_ticket"].str.strip().str.upper()
    df["cod_tienda"] = df["cod_tienda"].str.strip().str.upper()
    df["cod_producto"] = df["cod_producto"].str.strip().str.upper()
    df["dni_cliente"] = df["dni_cliente"].str.strip()
    df["medio_pago"] = df["medio_pago"].map(_normalizar_pago)
    # Se cuentan como "corregidos" los códigos con espacios/minúsculas.
    # (La homologación del medio de pago, ej. VISA -> TARJETA, es una transformación normal.)
    corregidos_formato = (
        (df["cod_producto"] != originales["cod_producto"])
        | (df["cod_tienda"] != originales["cod_tienda"])
        | (df["nro_ticket"] != originales["nro_ticket"])
    )

    # --- R01 obligatorios ---
    obligatorios = ["nro_ticket", "fecha_hora", "cod_tienda", "cod_producto", "cantidad", "precio_unitario"]
    vacios = df[obligatorios].apply(lambda col: col.str.strip() == "")
    motivo = vacios.apply(lambda fila: "Campo vacio: " + ", ".join(fila.index[fila]), axis=1) \
        if len(df) else pd.Series(dtype=str)
    rechazar(vacios.any(axis=1), "R01", motivo)

    # --- R02 fecha ---
    df["fecha_hora_dt"] = _a_fecha_hora(df["fecha_hora"])
    invalida = df["fecha_hora_dt"].isna()
    otro_dia = ~invalida & (df["fecha_hora_dt"].dt.date != fecha_proceso)
    motivo = pd.Series("Fecha/hora con formato invalido: " + df["fecha_hora"], index=df.index)
    motivo[otro_dia] = "Fecha " + df["fecha_hora"][otro_dia] + f" no corresponde al dia {fecha_proceso}"
    rechazar(invalida | otro_dia, "R02", motivo)

    # --- R03 cantidad ---
    df["cantidad_num"] = _a_numero(df["cantidad"])
    mala = df["cantidad_num"].isna() | (df["cantidad_num"] <= 0) | (df["cantidad_num"] % 1 != 0)
    rechazar(mala, "R03", "Cantidad invalida: " + df["cantidad"])

    # --- R04 precio ---
    df["precio_num"] = _a_numero(df["precio_unitario"])
    malo = df["precio_num"].isna() | (df["precio_num"] <= 0)
    rechazar(malo, "R04", "Precio invalido: " + df["precio_unitario"])

    # --- R05 tienda / R06 producto (integridad referencial contra maestros) ---
    rechazar(~df["cod_tienda"].isin(tiendas), "R05", "Tienda no existe: " + df["cod_tienda"])
    rechazar(~df["cod_producto"].isin(productos), "R06", "Producto no existe en ERP: " + df["cod_producto"])

    # --- R07 duplicados (se conserva la primera aparición) ---
    dup = df.duplicated(subset=["nro_ticket", "cod_producto"], keep="first")
    rechazar(dup, "R07", "Linea duplicada de ticket " + df["nro_ticket"] + " / " + df["cod_producto"])

    # --- R08 cliente ---
    sin_cliente = ~df["dni_cliente"].isin(clientes)
    registrar("R08", len(df), int(sin_cliente.sum()))
    df.loc[sin_cliente, "dni_cliente"] = DNI_ANONIMO

    # --- R09 (resultado, ahora sobre las filas que sobrevivieron) ---
    registrar("R09", len(df), int(corregidos_formato.loc[df.index].sum()))

    # --- Transformación final ---
    df = df.sort_values(["nro_ticket", "nro_linea"])
    limpias = pd.DataFrame({
        "fecha_proceso": fecha_proceso,
        "nro_ticket": df["nro_ticket"],
        "linea": df.groupby("nro_ticket").cumcount() + 1,
        "fecha_hora": df["fecha_hora_dt"],
        "cod_tienda": df["cod_tienda"],
        "dni_cliente": df["dni_cliente"],
        "cod_producto": df["cod_producto"],
        "cantidad": df["cantidad_num"].astype(int),
        "precio_unitario": df["precio_num"].round(2),
        "monto_total": (df["cantidad_num"] * df["precio_num"]).round(2),
        "medio_pago": df["medio_pago"],
        "archivo_origen": df["archivo_origen"],
    }).reset_index(drop=True)

    df_rech = (pd.concat(rechazos, ignore_index=True) if rechazos else
               pd.DataFrame(columns=["archivo_origen", "nro_linea", "regla", "motivo", "registro"]))

    corregidas = int((sin_cliente | corregidos_formato.loc[df.index]).sum())
    metricas = {
        "fecha_proceso": fecha_proceso.isoformat(),
        "filas_leidas": total,
        "filas_validas": len(limpias),
        "filas_rechazadas": len(df_rech),
        "filas_corregidas": corregidas,
        "pct_rechazo": round(100.0 * len(df_rech) / total, 2) if total else 0.0,
        "monto_valido": round(float(limpias["monto_total"].sum()), 2),
        "rechazos_por_regla": df_rech["regla"].value_counts().sort_index().to_dict(),
    }
    return ResultadoCalidad(limpias, df_rech, resultados, metricas)
