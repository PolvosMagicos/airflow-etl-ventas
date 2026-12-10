"""
### ETL de ventas → Data Warehouse central (`dw_central`)

Orquesta el flujo diario de datos de una cadena de 3 tiendas de tecnología:

| Fuente | Tipo | Contenido |
|---|---|---|
| `erp_origen` (PostgreSQL) | Base de datos | clientes, productos |
| `data/landing/ventas_<tienda>_<fecha>.csv` | Archivos planos | ventas del día de cada POS (formatos distintos) |
| `data/maestros/tiendas.json` | Archivo JSON | maestro de tiendas |

**Pasos**: esperar archivos (sensor) → extraer a *staging* → validar calidad y transformar
→ decidir (branch) según % de rechazo → cargar dimensiones y hechos (modelo estrella)
→ controles de calidad post-carga → auditoría → archivar archivos.

**Programación**: todos los días a las 06:00 (America/Lima) procesa las ventas del día anterior.
Para reprocesar un día: *Trigger DAG* con el parámetro `fecha_proceso`.
"""
from __future__ import annotations

import json
import shutil
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pendulum
from airflow.providers.common.sql.operators.sql import (
    SQLCheckOperator,
    SQLColumnCheckOperator,
    SQLExecuteQueryOperator,
    SQLTableCheckOperator,
)
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Param, PokeReturnValue, TaskGroup, Variable, dag, task
from airflow.sdk.exceptions import AirflowFailException

from comun.assets import FACT_VENTAS, LANDING_VENTAS
from comun.db import insertar_df
from comun.notificaciones import notificar_falla
from comun.transformaciones import leer_archivo_ventas, validar_y_transformar

DW = "dw_central"          # conexión a la base central
ERP = "erp_origen"         # conexión (solo lectura) a la base origen
TZ = "America/Lima"

# Fecha procesada, disponible para los operadores SQL vía XCom + Jinja
FECHA_ID = "{{ ti.xcom_pull(task_ids='determinar_fecha') | replace('-', '') }}"
FECHA_TXT = "'{{ ti.xcom_pull(task_ids='determinar_fecha') }}'"


@dag(
    dag_id="etl_ventas_dw",
    description="Fuentes (ERP + CSV + JSON) -> calidad -> transformación -> DW en estrella",
    schedule="0 6 * * *",                      # cron: 06:00 todos los días
    start_date=pendulum.datetime(2026, 12, 1, tz=TZ),
    catchup=False,
    max_active_runs=1,                         # staging compartido: un día a la vez
    default_args={
        "owner": "equipo_datos",
        "retries": 2,
        "retry_delay": timedelta(seconds=15),
        "execution_timeout": timedelta(minutes=10),
        "on_failure_callback": notificar_falla,
    },
    params={
        "fecha_proceso": Param(
            None, type=["null", "string"], format="date",
            title="Fecha a procesar",
            description="Vacío = día anterior a la fecha lógica. Úsalo para reprocesar un día.",
        ),
    },
    tags=["lab12", "etl", "calidad", "dw"],
    doc_md=__doc__,
)
def etl_ventas_dw():

    # ------------------------------------------------------------------ 0. fecha
    @task
    def determinar_fecha(**context) -> str:
        """Fecha de negocio a procesar: parámetro manual o 'ayer' respecto a la ejecución."""
        manual = context["params"].get("fecha_proceso")
        if manual:
            return str(manual)[:10]
        ref = context.get("logical_date") or context["dag_run"].run_after
        return (pendulum.instance(ref).in_timezone(TZ) - timedelta(days=1)).date().isoformat()

    fecha = determinar_fecha()

    # ------------------------------------------------------------------ 1. sensor
    @task.sensor(poke_interval=15, timeout=15 * 60, mode="reschedule", inlets=[LANDING_VENTAS])
    def esperar_archivos(fecha: str) -> PokeReturnValue:
        """Espera a que las tiendas dejen sus CSV del día en la zona landing.
        Si ya fueron archivados (reproceso) los toma de data/procesados/<fecha>/."""
        landing = Path(Variable.get("etl_landing_dir"))
        archivos = sorted(landing.glob(f"ventas_*_{fecha}.csv"))
        if not archivos:
            archivos = sorted((Path(Variable.get("etl_procesados_dir")) / fecha).glob(f"ventas_*_{fecha}.csv"))
        print(f"Buscando ventas_*_{fecha}.csv -> {len(archivos)} archivo(s): {[a.name for a in archivos]}")
        return PokeReturnValue(is_done=bool(archivos), xcom_value=[str(a) for a in archivos])

    archivos = esperar_archivos(fecha)

    # ------------------------------------------------------------- 2. extracción
    with TaskGroup("extraccion", tooltip="Fuentes -> esquema staging del DW") as extraccion:

        @task
        def extraer_clientes_erp() -> int:
            df = PostgresHook(ERP).get_df(
                "SELECT documento, nombres, email, distrito, fecha_registro, actualizado_en FROM clientes")
            return insertar_df(PostgresHook(DW), "staging.clientes", df, "TRUNCATE staging.clientes")

        @task
        def extraer_productos_erp() -> int:
            df = PostgresHook(ERP).get_df(
                "SELECT producto_id, nombre, categoria, precio_lista, activo, actualizado_en FROM productos")
            return insertar_df(PostgresHook(DW), "staging.productos", df, "TRUNCATE staging.productos")

        @task
        def extraer_tiendas_json() -> int:
            ruta = Path(Variable.get("etl_maestros_dir")) / "tiendas.json"
            df = pd.DataFrame(json.loads(ruta.read_text(encoding="utf-8"))["tiendas"])
            df = df[["cod_tienda", "nombre", "ciudad", "region", "formato", "apertura"]]
            return insertar_df(PostgresHook(DW), "staging.tiendas", df, "TRUNCATE staging.tiendas")

        @task
        def extraer_ventas_csv(fecha: str, archivos: list[str]) -> dict:
            df = pd.concat([leer_archivo_ventas(a) for a in archivos], ignore_index=True)
            df.insert(0, "fecha_proceso", date.fromisoformat(fecha))
            n = insertar_df(PostgresHook(DW), "staging.ventas_raw", df,
                            "DELETE FROM staging.ventas_raw WHERE fecha_proceso = %s", (fecha,))
            por_archivo = df.groupby("archivo_origen").size().to_dict()
            print("Filas por archivo:", por_archivo)
            return {"archivos": len(archivos), "filas": n, "por_archivo": por_archivo}

        extraer_clientes_erp()
        extraer_productos_erp()
        extraer_tiendas_json()
        extraer_ventas_csv(fecha, archivos)

    # ---------------------------------------------- 3. calidad + transformación
    @task
    def validar_y_transformar_ventas(fecha: str, **context) -> dict:
        dw = PostgresHook(DW)
        f = date.fromisoformat(fecha)
        raw = dw.get_df(
            "SELECT archivo_origen, nro_linea, nro_ticket, fecha_hora, cod_tienda, dni_cliente, "
            "cod_producto, cantidad, precio_unitario, medio_pago FROM staging.ventas_raw "
            "WHERE fecha_proceso = %(f)s ORDER BY archivo_origen, nro_linea", parameters={"f": fecha})
        tiendas = {r[0] for r in dw.get_records("SELECT cod_tienda FROM staging.tiendas")}
        productos = {r[0] for r in dw.get_records("SELECT producto_id FROM staging.productos")}
        clientes = {r[0] for r in dw.get_records("SELECT documento FROM staging.clientes")}

        res = validar_y_transformar(raw, f, tiendas, productos, clientes)
        run_id = context["run_id"]

        insertar_df(dw, "staging.ventas_limpias", res.limpias,
                    "DELETE FROM staging.ventas_limpias WHERE fecha_proceso = %s", (fecha,))
        rech = res.rechazos.assign(fecha_proceso=f, dag_run_id=run_id)
        insertar_df(dw, "calidad.rechazos", rech[["fecha_proceso", "archivo_origen", "nro_linea", "regla",
                                                  "motivo", "registro", "dag_run_id"]],
                    "DELETE FROM calidad.rechazos WHERE fecha_proceso = %s", (fecha,))
        resultados = pd.DataFrame(res.resultados).assign(fecha_proceso=f, dag_run_id=run_id)
        insertar_df(dw, "calidad.resultados", resultados,
                    "DELETE FROM calidad.resultados WHERE fecha_proceso = %s", (fecha,))

        print("\n=== REPORTE DE CALIDAD", fecha, "===")
        print(pd.DataFrame(res.resultados)[["regla", "evaluados", "fallidos", "pct_fallidos", "accion",
                                            "descripcion"]].to_string(index=False))
        print("\nMétricas:", json.dumps(res.metricas, indent=2, ensure_ascii=False))
        return res.metricas

    metricas = validar_y_transformar_ventas(fecha)

    # ----------------------------------------------------------- 4. decisión
    @task.branch
    def evaluar_calidad(metricas: dict) -> str:
        umbral = float(Variable.get("etl_umbral_rechazo_pct", default=15))
        print(f"% rechazo = {metricas['pct_rechazo']}  |  umbral = {umbral}")
        if metricas["filas_validas"] == 0 or metricas["pct_rechazo"] > umbral:
            return "calidad_rechazada"
        return "calidad_aprobada"

    @task(retries=0)
    def calidad_rechazada(metricas: dict, **context) -> None:
        """Lote en cuarentena: no se carga al DW. Los archivos quedan en landing."""
        PostgresHook(DW).run(
            "INSERT INTO calidad.auditoria_cargas (dag_run_id, fecha_proceso, archivos, filas_leidas, "
            "filas_validas, filas_rechazadas, filas_corregidas, filas_cargadas, pct_rechazo, "
            "monto_cargado, estado) VALUES (%s, %s, 0, %s, %s, %s, %s, 0, %s, 0, 'RECHAZADO')",
            parameters=(context["run_id"], metricas["fecha_proceso"], metricas["filas_leidas"],
                        metricas["filas_validas"], metricas["filas_rechazadas"],
                        metricas["filas_corregidas"], metricas["pct_rechazo"]))
        raise AirflowFailException(
            f"Calidad insuficiente para {metricas['fecha_proceso']}: {metricas['pct_rechazo']}% de filas "
            f"rechazadas (umbral {Variable.get('etl_umbral_rechazo_pct', default=15)}%). "
            f"Detalle en calidad.rechazos. Rechazos por regla: {metricas['rechazos_por_regla']}")

    aprobada = EmptyOperator(task_id="calidad_aprobada")
    decision = evaluar_calidad(metricas)
    decision >> [aprobada, calidad_rechazada(metricas)]

    # ---------------------------------------------------------------- 5. carga
    with TaskGroup("carga", tooltip="Modelo estrella en dw_central") as carga:
        dimensiones = [
            SQLExecuteQueryOperator(task_id=f"cargar_{dim}", conn_id=DW, sql=f"sql/cargar_{dim}.sql")
            for dim in ("dim_tienda", "dim_producto", "dim_cliente")
        ] + [
            SQLExecuteQueryOperator(task_id="cargar_dim_fecha", conn_id=DW, sql="sql/cargar_dim_fecha.sql",
                                    parameters={"fecha": fecha}),
        ]
        hechos = SQLExecuteQueryOperator(
            task_id="cargar_fact_ventas", conn_id=DW, sql="sql/cargar_fact_ventas.sql",
            parameters={"fecha": fecha, "run_id": "{{ run_id }}"},
            split_statements=True,             # DELETE + INSERT en la misma transacción
        )
        dimensiones >> hechos

    # --------------------------------------------- 6. calidad post-carga (SQL)
    with TaskGroup("calidad_post_carga", tooltip="Controles sobre el DW ya cargado",
                   default_args={"retries": 0}) as post:
        SQLColumnCheckOperator(
            task_id="validar_columnas",
            conn_id=DW, table="dw.fact_ventas", partition_clause=f"fecha_id = {FECHA_ID}",
            column_mapping={
                "cantidad": {"null_check": {"equal_to": 0}, "min": {"greater_than": 0}},
                "precio_unitario": {"null_check": {"equal_to": 0}, "min": {"greater_than": 0}},
                "monto_total": {"null_check": {"equal_to": 0}, "min": {"geq_to": 0}},
                "nro_ticket": {"null_check": {"equal_to": 0}},
            },
        )
        SQLTableCheckOperator(
            task_id="validar_reglas_tabla",
            conn_id=DW, table="dw.fact_ventas", partition_clause=f"fecha_id = {FECHA_ID}",
            checks={
                "hay_ventas": {"check_statement": "COUNT(*) > 0"},
                "monto_igual_cantidad_x_precio": {
                    "check_statement": "MAX(ABS(monto_total - cantidad * precio_unitario)) < 0.01"},
                "ticket_linea_unicos": {"check_statement": "COUNT(*) = COUNT(DISTINCT (nro_ticket, linea))"},
            },
        )
        SQLCheckOperator(
            task_id="conciliar_staging_vs_dw",
            conn_id=DW,
            sql=f"""
                SELECT
                  (SELECT COUNT(*) FROM dw.fact_ventas WHERE fecha_id = {FECHA_ID})
                    = (SELECT COUNT(*) FROM staging.ventas_limpias WHERE fecha_proceso = {FECHA_TXT})
                    AS mismas_filas,
                  (SELECT COALESCE(SUM(monto_total), 0) FROM dw.fact_ventas WHERE fecha_id = {FECHA_ID})
                    = (SELECT COALESCE(SUM(monto_total), 0) FROM staging.ventas_limpias
                        WHERE fecha_proceso = {FECHA_TXT})
                    AS mismo_monto
            """,
        )

    # -------------------------------------------------- 7. auditoría + archivo
    @task(outlets=[FACT_VENTAS])
    def registrar_auditoria(fecha: str, metricas: dict, archivos: list[str], **context) -> dict:
        dw = PostgresHook(DW)
        filas, monto = dw.get_first(
            "SELECT COUNT(*), COALESCE(SUM(monto_total), 0) FROM dw.fact_ventas "
            "WHERE fecha_id = to_char(%s::date, 'YYYYMMDD')::int", parameters=(fecha,))
        dw.run(
            "INSERT INTO calidad.auditoria_cargas (dag_run_id, fecha_proceso, archivos, filas_leidas, "
            "filas_validas, filas_rechazadas, filas_corregidas, filas_cargadas, pct_rechazo, "
            "monto_cargado, estado) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, 'CARGADO')",
            parameters=(context["run_id"], fecha, len(archivos), metricas["filas_leidas"],
                        metricas["filas_validas"], metricas["filas_rechazadas"],
                        metricas["filas_corregidas"], filas, metricas["pct_rechazo"], monto))
        # El evento del asset lleva la fecha: el DAG del data mart la usa
        context["outlet_events"][FACT_VENTAS].extra = {"fecha": fecha, "filas": int(filas)}
        resumen = {"fecha": fecha, "filas_cargadas": int(filas), "monto_cargado": float(monto)}
        print("Carga completada:", resumen)
        return resumen

    @task
    def archivar_archivos(fecha: str, archivos: list[str]) -> list[str]:
        destino = Path(Variable.get("etl_procesados_dir")) / fecha
        destino.mkdir(parents=True, exist_ok=True)
        movidos = []
        for a in map(Path, archivos):
            if a.exists() and a.parent != destino:
                shutil.move(a, destino / a.name)
                movidos.append(a.name)
        print(f"Archivados en {destino}: {movidos or 'ya estaban archivados (reproceso)'}")
        return movidos

    auditoria = registrar_auditoria(fecha, metricas, archivos)

    # ------------------------------------------------------------ dependencias
    archivos >> extraccion >> metricas
    aprobada >> carga >> post >> auditoria >> archivar_archivos(fecha, archivos)


etl_ventas_dw()
