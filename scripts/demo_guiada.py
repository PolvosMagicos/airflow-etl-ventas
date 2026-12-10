#!/usr/bin/env python3
"""
Demo guiada para la clase.

En cada paso muestra QUÉ DECIR, espera ENTER, ejecuta el paso contra el Airflow
real (API REST + CLI) y muestra el resultado. Sigue el guion del README (sección 4).

    bash scripts/iniciar.sh                       # servicios arriba
    python3 scripts/demo_guiada.py                # demo interactiva
    python3 scripts/demo_guiada.py --reiniciar    # deja todo en cero antes de empezar
    python3 scripts/demo_guiada.py --auto         # sin pausas (para ensayar)

Solo usa la biblioteca estándar de Python.
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import textwrap
import time
import urllib.error
import urllib.request
from datetime import date, timedelta
from pathlib import Path

LAB = Path(__file__).resolve().parent.parent
BASE = f"http://localhost:{os.environ.get('AIRFLOW_PORT', '8080')}"
HOY = date.today()
AYER, MANANA = HOY - timedelta(days=1), HOY + timedelta(days=1)
AUTO = False

COLOR = sys.stdout.isatty()
def _c(code: str, s: str) -> str:
    return f"\033[{code}m{s}\033[0m" if COLOR else s
NEGRITA, CIAN, VERDE, AMARILLO, ROJO, GRIS = (lambda s, c=c: _c(c, s) for c in
                                              ("1", "1;36", "32", "33", "31", "90"))
ICONO = {"success": VERDE("✔"), "failed": ROJO("✘"), "skipped": GRIS("○"),
         "up_for_reschedule": AMARILLO("⟳"), "running": AMARILLO("▶"), "queued": GRIS("…"),
         "up_for_retry": AMARILLO("↻"), None: GRIS("·")}


# ----------------------------------------------------------------- utilidades ---
def paso(n: int, titulo: str, decir: str, mostrar: str = "") -> None:
    print("\n" + CIAN("═" * 78))
    print(CIAN(f" PASO {n}. {titulo}"))
    print(CIAN("═" * 78))
    print(NEGRITA("🗣  Qué decir:"))
    for linea in textwrap.dedent(decir).strip().splitlines():
        print("   " + linea)
    if mostrar:
        print(NEGRITA("\n👀 Mostrar en la interfaz: ") + mostrar)
    pausa("ENTER para ejecutar el paso…")


def pausa(msg: str = "ENTER para continuar…") -> None:
    if AUTO:
        return
    try:
        input(GRIS(f"\n   [{msg}] "))
    except EOFError:
        pass


def sh(cmd: str, filtrar: bool = True) -> str:
    """Ejecuta un comando con el entorno del laboratorio cargado."""
    r = subprocess.run(["bash", "-c", f"source '{LAB}/scripts/env.sh' && {cmd}"],
                       cwd=LAB, capture_output=True, text=True)
    salida = r.stdout + r.stderr
    if filtrar:
        salida = "\n".join(l for l in salida.splitlines()
                           if "warning" not in l.lower() and "deprecat" not in l.lower()
                           and "graphviz" not in l.lower())
    return salida


def psql(sql: str) -> None:
    print(sh(f"PGPASSWORD=$DW_DB_PASS psql -h localhost -p $PGPORT -U $DW_DB_USER -d $DW_DB_NAME "
             f"-P border=2 -P footer=off -c \"{sql}\""))


class Api:
    def __init__(self) -> None:
        req = urllib.request.Request(f"{BASE}/auth/token", method="POST",
                                     data=json.dumps({"username": "admin", "password": "admin"}).encode(),
                                     headers={"Content-Type": "application/json"})
        self.token = json.load(urllib.request.urlopen(req, timeout=10))["access_token"]

    def __call__(self, ruta: str, metodo: str = "GET", cuerpo: dict | None = None):
        req = urllib.request.Request(f"{BASE}/api/v2{ruta}", method=metodo,
                                     data=json.dumps(cuerpo).encode() if cuerpo is not None else None,
                                     headers={"Authorization": f"Bearer {self.token}",
                                              "Content-Type": "application/json"})
        return json.load(urllib.request.urlopen(req, timeout=30))


def disparar(api: Api, dag: str, conf: dict) -> str:
    run = api(f"/dags/{dag}/dagRuns", "POST", {"logical_date": None, "conf": conf})["dag_run_id"]
    print(f"   ▶ Trigger {NEGRITA(dag)} {json.dumps(conf, ensure_ascii=False)}")
    return run


def tareas(api: Api, dag: str, run: str) -> dict[str, str | None]:
    tis = api(f"/dags/{dag}/dagRuns/{run}/taskInstances?limit=100")["task_instances"]
    return {t["task_id"]: t["state"] for t in tis}


def esperar(api: Api, dag: str, run: str, limite: int = 600, mostrar: bool = True) -> str:
    t0, estado = time.time(), None
    while time.time() - t0 < limite:
        estado = api(f"/dags/{dag}/dagRuns/{run}")["state"]
        if estado in ("success", "failed"):
            break
        time.sleep(3)
    if mostrar:
        print(f"   {ICONO.get(estado, '?')} {dag} → {NEGRITA(str(estado))}   ({run})")
    return estado


def mostrar_tareas(api: Api, dag: str, run: str) -> None:
    for tarea, estado in tareas(api, dag, run).items():
        print(f"      {ICONO.get(estado, '?')} {tarea:<45} {GRIS(str(estado))}")


# ---------------------------------------------------------------------- demo ---
def main() -> None:
    global AUTO
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--auto", action="store_true", help="sin pausas (ensayo)")
    ap.add_argument("--reiniciar", action="store_true", help="reiniciar la demo antes de empezar")
    args = ap.parse_args()
    AUTO = args.auto

    try:
        api = Api()
    except (urllib.error.URLError, OSError):
        sys.exit(ROJO(f"Airflow no responde en {BASE}. Primero: bash scripts/iniciar.sh"))

    print(NEGRITA("\nDEMO: Orquestación de flujos de datos con Apache Airflow 3"))
    print(GRIS(f"Fechas de la demo: ayer={AYER}  hoy={HOY}  mañana={MANANA}"))
    if args.reiniciar:
        print("Reiniciando la demo (DW vacío + 7 días de archivos en landing)…")
        print(sh("bash scripts/reiniciar_demo.sh -y 2>&1 | tail -3"))
        time.sleep(25)                      # el dag-processor vuelve a registrar los DAGs
        api = Api()

    # 1 ------------------------------------------------------------------------
    paso(1, "Arquitectura instalada", """
        Instalé Apache Airflow 3.4 en Linux de forma nativa: entorno virtual de Python
        más pip con el archivo oficial de constraints.
        La base de metadatos es PostgreSQL y el executor es LocalExecutor.
        Airflow 3 tiene 4 procesos: el api-server (interfaz web y API), el scheduler
        (decide qué ejecutar), el dag-processor (lee mis archivos .py) y el triggerer
        (tareas asíncronas). Aquí se ve que los 4 están corriendo y sanos.""",
        "http://localhost:8080 (admin / admin)")
    print(sh("bash scripts/estado.sh 2>/dev/null | sed -n '1,22p'"))

    # 2 ------------------------------------------------------------------------
    paso(2, "Configuración: conexiones y variables", """
        Las credenciales no están en el código: Airflow las guarda como CONEXIONES.
        erp_origen es la base fuente (solo lectura) y dw_central es la base central.
        Los parámetros del negocio, como el umbral de calidad del 15 %, son VARIABLES:
        se cambian desde la interfaz sin tocar el código.""",
        "Admin → Connections  y  Admin → Variables")
    for c in api("/connections")["connections"]:
        print(f"   🔌 {c['connection_id']:<12} {c['conn_type']:<10} {c.get('host')}:{c.get('port')}/{c.get('schema')}"
              f"   {GRIS(c.get('description') or '')}")
    for v in api("/variables")["variables"]:
        print(f"   ⚙  {v['key']:<24} = {v['value']}")

    # 3 ------------------------------------------------------------------------
    paso(3, "Los DAGs (flujos) del laboratorio", """
        Un DAG es un flujo de tareas con dependencias, escrito en Python.
        Tengo 3: el simulador de las fuentes, el ETL principal, que corre todos los días
        a las 6 am, y el data mart, que no tiene horario: se ejecuta cuando el ETL
        termina de cargar datos (programación por datos, con Assets).""",
        "Abrir etl_ventas_dw → pestaña Graph (grupos, sensor, branch) y pestaña Code")
    for d in api("/dags?order_by=dag_id")["dags"]:
        print(f"   📄 {d['dag_id']:<22} horario: {str(d.get('timetable_summary')):<12} "
              f"pausado: {d['is_paused']}   {GRIS(d.get('description') or '')}")
    print("\n   Tareas de etl_ventas_dw:")
    for t in api("/dags/etl_ventas_dw/tasks")["tasks"]:
        print(f"      • {t['task_id']:<45} {GRIS(t['operator_name'])}")

    # 4 ------------------------------------------------------------------------
    paso(4, "Programación con cron: activar los DAGs", """
        Al activar los DAGs, el scheduler revisa el horario "0 6 * * *". Como hoy ya pasaron
        las 6 am, crea la ejecución programada de hoy, que procesa las ventas de AYER.
        Fíjense en el orden: primero el sensor espera los archivos, después se extrae del ERP,
        del JSON y de los CSV, luego se valida, se decide, se carga y se controla.""",
        "Vista Grid de etl_ventas_dw mientras corre")
    for d in ("simulador_fuentes", "etl_ventas_dw", "mart_ventas_diarias"):
        api(f"/dags/{d}", "PATCH", {"is_paused": False})
    print("   DAGs activados. Esperando la ejecución programada…")
    programada = None
    for _ in range(15):
        runs = api("/dags/etl_ventas_dw/dagRuns?run_type=scheduled&order_by=-run_after")["dag_runs"]
        if runs:
            programada = runs[0]["dag_run_id"]
            break
        time.sleep(2)
    if programada is None:                    # p. ej. si la clase es antes de las 06:00
        print(AMARILLO("   No hay ejecución programada pendiente; se ejecuta manualmente para ayer."))
        programada = disparar(api, "etl_ventas_dw", {"fecha_proceso": AYER.isoformat()})
    esperar(api, "etl_ventas_dw", programada)
    mostrar_tareas(api, "etl_ventas_dw", programada)

    pausa()
    print(NEGRITA("\n   El data mart se disparó SOLO, porque el ETL actualizó el asset dw_fact_ventas:"))
    time.sleep(5)
    mart = api("/dags/mart_ventas_diarias/dagRuns?order_by=-run_after&limit=1")["dag_runs"]
    if mart:
        esperar(api, "mart_ventas_diarias", mart[0]["dag_run_id"])
        print(f"   tipo de ejecución: {NEGRITA(mart[0]['run_type'])}   → ver menú Assets en la interfaz")

    # 5 ------------------------------------------------------------------------
    paso(5, "Carga histórica con backfill", """
        Los días anteriores ya tienen sus archivos en landing. Con backfill, Airflow crea una
        ejecución por cada fecha del pasado, como si el horario hubiera corrido esos días.
        Van de una en una porque el DAG tiene max_active_runs = 1.""",
        "Grid: aparecen varias ejecuciones de tipo backfill")
    desde, hasta = HOY - timedelta(days=6), HOY - timedelta(days=1)
    cmd = (f"airflow backfill create --dag-id etl_ventas_dw --from-date {desde} "
           f"--to-date {hasta}T12:00:00")
    print(GRIS(f"   $ {cmd}"))
    sh(cmd)
    print("   Procesando", end="", flush=True)
    backfill: list = []
    for _ in range(120):
        backfill = api("/dags/etl_ventas_dw/dagRuns?run_type=backfill&limit=50")["dag_runs"]
        if backfill and all(r["state"] in ("success", "failed") for r in backfill):
            break
        print(".", end="", flush=True)
        time.sleep(5)
    print()
    for r in sorted(backfill, key=lambda r: r["logical_date"]):
        procesa = date.fromisoformat(r["logical_date"][:10]) - timedelta(days=1)
        print(f"   {ICONO.get(r['state'], '?')} ejecución del {r['logical_date'][:10]} → procesa ventas del {procesa}")

    # 6 ------------------------------------------------------------------------
    paso(6, "Sensor: el flujo espera a que lleguen los datos", """
        Ahora pido procesar las ventas de HOY, pero las tiendas todavía no enviaron sus archivos.
        El sensor no falla: queda esperando en modo reschedule, sin ocupar un worker,
        y vuelve a revisar cada 15 segundos.""",
        "Grid: la tarea esperar_archivos queda en color 'up_for_reschedule'")
    etl = disparar(api, "etl_ventas_dw", {"fecha_proceso": HOY.isoformat()})
    estado_sensor = None
    for _ in range(30):                       # esperar a que el sensor quede "esperando"
        estado_sensor = tareas(api, "etl_ventas_dw", etl).get("esperar_archivos")
        if estado_sensor == "up_for_reschedule":
            break
        time.sleep(2)
    print(f"   Estado del sensor: {ICONO.get(estado_sensor, '?')} {estado_sensor}")
    pausa("ENTER para que las tiendas envíen sus archivos…")
    sim = disparar(api, "simulador_fuentes", {"fecha": HOY.isoformat(), "pct_errores": 0.06})
    esperar(api, "simulador_fuentes", sim)
    print("   Archivos en landing:", sh(f"ls data/landing | grep {HOY} | tr '\\n' ' '"))
    print("   El sensor los detecta y el ETL continúa…")
    esperar(api, "etl_ventas_dw", etl)

    # 7 ------------------------------------------------------------------------
    paso(7, "Calidad de datos", """
        Los archivos traen errores a propósito. Se aplican 9 reglas: las que rechazan
        (campos vacíos, fechas inválidas, cantidades o precios imposibles, productos o tiendas
        inexistentes), una que elimina duplicados y dos que corrigen (cliente desconocido pasa a
        ANONIMO, códigos en minúscula). Cada rechazo se guarda con su motivo y el dato original.""",
        "Logs de la tarea validar_y_transformar_ventas (reporte por regla)")
    psql(f"SELECT regla, evaluados, fallidos, pct_fallidos AS pct, accion, descripcion "
         f"FROM calidad.resultados WHERE fecha_proceso = '{HOY}' ORDER BY regla")
    psql(f"SELECT archivo_origen, nro_linea AS linea, regla, motivo FROM calidad.rechazos "
         f"WHERE fecha_proceso = '{HOY}' ORDER BY regla LIMIT 8")

    # 8 ------------------------------------------------------------------------
    paso(8, "Lote con demasiados errores: cuarentena", """
        Simulo un día en que una tienda manda datos muy malos: 45 % de líneas con error.
        El branch compara el % de rechazo con el umbral (15 %): toma el camino
        calidad_rechazada, NO carga nada al DW, la ejecución queda en rojo y se envía
        una alerta. Los archivos se quedan en landing para corregirlos.""",
        "Graph de esa ejecución: calidad_rechazada en rojo y la carga en gris (skipped)")
    esperar(api, "simulador_fuentes",
            disparar(api, "simulador_fuentes", {"fecha": MANANA.isoformat(), "pct_errores": 0.45}), mostrar=False)
    etl = disparar(api, "etl_ventas_dw", {"fecha_proceso": MANANA.isoformat()})
    esperar(api, "etl_ventas_dw", etl)
    estados = tareas(api, "etl_ventas_dw", etl)
    for t in ("evaluar_calidad", "calidad_aprobada", "calidad_rechazada", "carga.cargar_fact_ventas"):
        print(f"      {ICONO.get(estados.get(t))} {t:<30} {estados.get(t)}")
    print(NEGRITA("\n   Alerta enviada (data/alertas/alertas.log):"))
    print("   " + sh("tail -1 data/alertas/alertas.log")[:400])

    # 9 ------------------------------------------------------------------------
    paso(9, "Reproceso idempotente", """
        La tienda reenvía sus archivos corregidos. Vuelvo a ejecutar el ETL para esa fecha:
        ahora sí carga. Lo ejecuto UNA VEZ MÁS y la cantidad de filas no cambia: la carga
        borra e inserta la fecha en una sola transacción, así que reprocesar nunca duplica.""")
    esperar(api, "simulador_fuentes",
            disparar(api, "simulador_fuentes", {"fecha": MANANA.isoformat(), "pct_errores": 0.06}), mostrar=False)
    fecha_id = MANANA.strftime("%Y%m%d")
    for i in (1, 2):
        esperar(api, "etl_ventas_dw", disparar(api, "etl_ventas_dw", {"fecha_proceso": MANANA.isoformat()}))
        filas = sh(f"PGPASSWORD=$DW_DB_PASS psql -h localhost -p $PGPORT -U $DW_DB_USER -d $DW_DB_NAME -tAc "
                   f"\"SELECT count(*) FROM dw.fact_ventas WHERE fecha_id = {fecha_id}\"").strip()
        print(f"   Ejecución #{i}: filas en fact_ventas para {MANANA} = {NEGRITA(filas)}")

    # 10 -----------------------------------------------------------------------
    paso(10, "Resultado en la base central", """
        Este es el resultado final en la base central: la auditoría de cada carga, las ventas
        por día (modelo estrella), por tienda y categoría (data mart), los productos más vendidos
        y los medios de pago homologados. El data mart además dejó un reporte CSV por día.""")
    time.sleep(8)
    print(sh("bash scripts/consultar_dw.sh"))
    print(NEGRITA("   Reportes generados por el data mart:"), sh("ls data/reportes | tr '\\n' ' '"))

    print("\n" + VERDE("═" * 78))
    print(VERDE(" Fin de la demo."))
    print(VERDE("═" * 78))


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nDemo interrumpida.")
