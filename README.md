# Laboratorio 12: Orquestación de flujos de datos con Apache Airflow

Implementación de **Apache Airflow 3.4.0** en Linux y demostración de un flujo de datos
completo. Se extraen datos de una **base de datos** (ERP en PostgreSQL), de **archivos planos**
(CSV de 3 tiendas con formatos distintos) y de un **JSON**. Luego se aplican **reglas de
calidad**, se **transforman** y se cargan en una **base de datos central** (Data Warehouse con
modelo estrella). Todo está **programado** con cron, sensores y programación por datos (*assets*).

| Actividad | Dónde está |
|---|---|
| **1. Implementar Airflow en Linux** (10 pts) | `scripts/01…03_*.sh`, `scripts/iniciar.sh`, sección [1](#1-arquitectura-implementada) y [2](#2-instalación-paso-a-paso) |
| **2. Demostración de orquestación** (10 pts) | `dags/`, `sql/`, sección [3](#3-caso-de-demostración) y [guion de clase](#4-guion-de-la-demostración-en-clase) |

---

## 1. Arquitectura implementada

Se eligió una instalación **nativa** (sin contenedores): `pip` + entorno virtual de Python,
**PostgreSQL** como base de metadatos y **LocalExecutor**. Cada componente de Airflow 3 corre
como un proceso independiente, igual que en un servidor de producción pequeño.

```
                         Navegador  http://localhost:8080  (admin / admin)
                                         │
 ┌───────────────────────────────────────┼──────────────────────────────────────────┐
 │  Servidor Linux                       ▼                                          │
 │                          ┌─────────────────────────┐                             │
 │   dags/*.py ──lee──►     │  airflow api-server     │  UI web + API REST          │
 │        │                 │  (FastAPI, puerto 8080) │  + Execution API (tareas)   │
 │        ▼                 └────────────┬────────────┘                             │
 │  ┌──────────────────┐                 │                                          │
 │  │ airflow          │  serializa      │        ┌──────────────────────────┐      │
 │  │ dag-processor    ├──los DAGs──┐    │        │ airflow scheduler        │      │
 │  └──────────────────┘            ▼    ▼        │  + LocalExecutor         │      │
 │                       ┌──────────────────────┐ │  (lanza las tareas como  │      │
 │  ┌──────────────────┐ │ PostgreSQL :5433     │◄┤   subprocesos locales)   │      │
 │  │ airflow triggerer│►│  airflow_meta  (metadatos: DAG runs, tareas, XCom)│      │
 │  │ (tareas async)   │ │  erp_origen    (FUENTE: clientes, productos)      │      │
 │  └──────────────────┘ │  dw_central    (DESTINO: staging, dw, calidad)    │      │
 │                       └──────────────────────┘ └──────────────────────────┘      │
 │   data/landing/*.csv  data/maestros/tiendas.json   (fuentes en archivos planos)  │
 └──────────────────────────────────────────────────────────────────────────────────┘
```

| Componente | Función |
|---|---|
| `api-server` | Interfaz web, API REST v2 y *Execution API* (las tareas reportan su estado por aquí) |
| `scheduler` | Evalúa horarios y dependencias, encola tareas y las ejecuta con **LocalExecutor** |
| `dag-processor` | Lee la carpeta `dags/`, valida y serializa los DAGs en la base de metadatos |
| `triggerer` | Ejecuta tareas *diferibles* (asíncronas) sin ocupar un slot de ejecución |
| PostgreSQL `airflow_meta` | Estado de todo: ejecuciones, tareas, XCom, conexiones, variables |

**¿Por qué esta arquitectura?**

- `airflow standalone` con SQLite sirve solo para probar. Con PostgreSQL, en cambio, se pueden
  ejecutar tareas en paralelo y la configuración es la que se usa en un servidor real.
- **LocalExecutor** es suficiente para un solo servidor. Para escalar a varias máquinas solo
  se cambia `AIRFLOW__CORE__EXECUTOR` a `CeleryExecutor` (con Redis o RabbitMQ) o a
  `KubernetesExecutor`. Los DAGs no cambian.
- Toda la configuración está en un solo archivo (`scripts/env.sh`) con variables
  `AIRFLOW__SECCION__CLAVE`, así que es fácil de revisar y explicar.

## 2. Instalación paso a paso

### Requisitos

- Linux de 64 bits (x86_64 o ARM64) con **Python 3.11 a 3.14** (con `venv`) y
  **PostgreSQL ≥ 13** (cliente y servidor)
  - Ubuntu/Debian: `sudo apt install python3-venv postgresql curl git`
  - Fedora: `sudo dnf install python3 postgresql-server postgresql curl git`
  - Arch: `sudo pacman -S python postgresql curl git`
  - NixOS: `python3` y `postgresql` en el perfil (`env.sh` ya ajusta las librerías)
- Ejecutar como **usuario normal, no como root**: PostgreSQL (`initdb`) no se ejecuta como root
- Conexión a Internet (para `pip`), unos 1.5 GB de disco y los puertos libres **8080** (Airflow)
  y **5433** (PostgreSQL del lab)

**Distribuciones probadas** (instalación completa, `pytest` y `demo_guiada.py --auto`, clonando
desde GitHub):

| Distribución | Python | PostgreSQL | Resultado |
|---|---|---|---|
| NixOS 26.05 | 3.14 | 17 | ✅ |
| Ubuntu 24.04 LTS | 3.12 | 16 | ✅ |
| Debian 12 | 3.11 | 15 | ✅ |

**Distribuciones con Python anterior a 3.11** (Ubuntu 22.04, Debian 11, RHEL/Rocky/Alma 8-9):
Airflow 3.4 no las soporta con el Python por defecto. Hay que instalar un Python más nuevo
(por ejemplo `sudo dnf install python3.12` en RHEL 9, o el PPA *deadsnakes* en Ubuntu 22.04)
e indicarlo así: `PYTHON_BIN=python3.12 bash scripts/instalar_todo.sh`.

> El laboratorio crea su **propia instancia** de PostgreSQL en `./.pgdata` (puerto 5433).
> No usa ni modifica el PostgreSQL del sistema y no necesita `sudo`.

### Instalación (todo en uno)

```bash
cd lab-12
bash scripts/instalar_todo.sh
```

Esto hace lo mismo que ejecutar estos pasos uno por uno:

| Paso | Script | Qué hace |
|---|---|---|
| 1 | `01_instalar_airflow.sh` | Crea `.venv` e instala `apache-airflow[postgres]==3.4.0` con el archivo oficial de *constraints* |
| 2 | `02_configurar_postgres.sh` | `initdb` y crea las bases `airflow_meta`, `erp_origen` y `dw_central` con sus usuarios y tablas |
| 3 | `03_inicializar_airflow.sh` | `airflow db migrate`, usuario web, **conexiones** y **variables** |
| 4 | `generar_datos.py --dias 7` | Llena el ERP y deja 7 días de archivos de ventas en `data/landing/` |
| 5 | `iniciar.sh` | Levanta PostgreSQL y los 4 procesos de Airflow |

### Uso diario

```bash
bash scripts/iniciar.sh        # arranca todo  -> http://localhost:8080  (admin / admin)
bash scripts/estado.sh         # procesos, salud de la API y lista de DAGs
bash scripts/detener.sh        # detiene Airflow   (--todo: también PostgreSQL)
source scripts/env.sh          # para usar la CLI `airflow ...` en la terminal
```

### Verificación de la instalación

```bash
source scripts/env.sh
airflow version                                   # 3.4.0
airflow config get-value core executor            # LocalExecutor
airflow connections list                          # erp_origen, erp_admin, dw_central
curl -s localhost:8080/api/v2/monitor/health      # metadatabase/scheduler/triggerer/dag_processor: healthy
pytest -q tests/                                  # 9 pruebas OK
```

## 3. Caso de demostración

**Escenario:** una cadena de 3 tiendas de tecnología (Lima Centro, Miraflores y Arequipa) quiere
consolidar sus ventas diarias en una base central para hacer reportes.

### Fuentes de datos

| Fuente | Tipo | Detalle |
|---|---|---|
| `erp_origen.clientes`, `erp_origen.productos` | **Base de datos** PostgreSQL | El ERP registra clientes nuevos y cambios de precio cada día |
| `data/landing/ventas_T01_<fecha>.csv`, `ventas_T02_…` | **Archivo plano** | Separador `,`, decimales con punto, fecha ISO |
| `data/landing/ventas_T03_<fecha>.csv` | **Archivo plano** | Otro sistema POS: separador `;`, coma decimal, fecha `dd/mm/aaaa` y **otros nombres de columna** |
| `data/maestros/tiendas.json` | **JSON** | Maestro de tiendas |

Los archivos traen **errores a propósito**: cantidades 0 o negativas, precios vacíos o negativos,
fechas imposibles o de otro día, productos y tiendas que no existen, líneas duplicadas, códigos
en minúscula o con espacios, y clientes vacíos o desconocidos.

### Base central `dw_central`

```
 staging.*  (copia cruda)  ──►  dw.*  (modelo estrella)                 calidad.*
 ventas_raw, ventas_limpias      dim_fecha ─┐                             rechazos   (registro original en JSONB + motivo)
 clientes, productos, tiendas    dim_tienda ├─► fact_ventas ─► agg_ventas_diarias   resultados (por regla y fecha)
                                 dim_producto┤                (data mart) auditoria_cargas (una fila por ejecución)
                                 dim_cliente ┘
```

### DAGs

| DAG | Programación | Qué hace |
|---|---|---|
| `simulador_fuentes` | Manual (con parámetros `fecha` y `pct_errores`) | Simula la actividad de un día en el ERP y en las tiendas |
| **`etl_ventas_dw`** | **Cron `0 6 * * *`** (06:00 hora de Lima), procesa el día anterior | El ETL principal (20 tareas) |
| `mart_ventas_diarias` | **Por datos**: cuando `etl_ventas_dw` actualiza el asset `dw_fact_ventas` | Refresca el data mart y exporta un reporte CSV |

### Flujo del DAG `etl_ventas_dw`

```
determinar_fecha ─► esperar_archivos ─► [extraccion] ─────────────────────► validar_y_transformar_ventas
                    (sensor, espera      extraer_clientes_erp    (ERP)        9 reglas de calidad, separa
                     los CSV del día)    extraer_productos_erp   (ERP)        filas válidas / rechazadas
                                         extraer_tiendas_json    (JSON)                 │
                                         extraer_ventas_csv      (CSV)                  ▼
                                                                              evaluar_calidad (branch)
                                                                    % rechazo > umbral │ % rechazo ≤ umbral
                                                       ┌───────────────────────────────┴───────────┐
                                                       ▼                                           ▼
                                             calidad_rechazada                            calidad_aprobada
                                          (lote en cuarentena, falla                              │
                                           y envía alerta; no carga)                              ▼
                     [carga] cargar_dim_tienda / _producto / _cliente / _fecha ─► cargar_fact_ventas
                                                                                          │
                     [calidad_post_carga] validar_columnas · validar_reglas_tabla · conciliar_staging_vs_dw
                                                                                          │
                     registrar_auditoria (publica el asset dw_fact_ventas) ─► archivar_archivos
```

### Reglas de calidad de datos

| Regla | Validación | Acción |
|---|---|---|
| R01 | Campos obligatorios completos | Rechazar |
| R02 | Fecha/hora válida y del día procesado | Rechazar |
| R03 | Cantidad entera mayor que 0 | Rechazar |
| R04 | Precio unitario numérico mayor que 0 | Rechazar |
| R05 | La tienda existe en el maestro | Rechazar |
| R06 | El producto existe en el ERP (integridad referencial) | Rechazar |
| R07 | Línea no duplicada (ticket + producto) | Deduplicar |
| R08 | Cliente identificado en el ERP; si no, se asigna `CLIENTE ANONIMO` | Corregir |
| R09 | Códigos en formato estándar (mayúsculas, sin espacios) | Corregir |
| Post-carga | `SQLColumnCheckOperator`, `SQLTableCheckOperator` (sin nulos, monto = cantidad × precio, ticket+línea único) y `SQLCheckOperator` (filas y montos de staging = DW) | Fallar la ejecución |

Si el **% de rechazo** supera la variable `etl_umbral_rechazo_pct` (15 %), el lote **no se carga**.

### Conceptos de Airflow que se demuestran

| Concepto | Dónde |
|---|---|
| DAG, tareas, dependencias, **TaskFlow API** (`@dag`, `@task`) | los 3 DAGs |
| Operadores de proveedores: `SQLExecuteQueryOperator`, `SQL*CheckOperator`, `EmptyOperator` | `etl_ventas_dw`, `mart_ventas_diarias` |
| **Hooks** (`PostgresHook`) y **Conexiones** | extracción y carga |
| **Variables** y **Params** (formulario de ejecución manual) | rutas, umbral, `fecha_proceso` |
| **XCom** (métricas y lista de archivos entre tareas) | `metricas`, `archivos` |
| **Sensor** en modo *reschedule* | `esperar_archivos` |
| **Branching** (`@task.branch`) | `evaluar_calidad` |
| **TaskGroups** | `extraccion`, `carga`, `calidad_post_carga` |
| **Programación cron**, **backfill** y programación por datos (**Assets**) | `schedule="0 6 * * *"`, `airflow backfill create`, `schedule=[FACT_VENTAS]` |
| **Reintentos**, `execution_timeout` y **callback de falla** (alertas) | `default_args`, `data/alertas/alertas.log` |
| **Idempotencia** (reprocesar un día no duplica nada) | `DELETE` + `INSERT` por fecha en una transacción, `max_active_runs=1` |
| Plantillas **Jinja** y SQL en archivos `.sql` | `dags/sql/*.sql`, `partition_clause` |

## 4. Guion de la demostración en clase

**Opción guiada (recomendada):** `python3 scripts/demo_guiada.py --reiniciar`. En cada paso
muestra qué decir, espera ENTER, lo ejecuta y muestra el resultado. Con `--auto` corre sin
pausas, para ensayar. La explicación completa, las decisiones técnicas y las preguntas
frecuentes están en [`docs/GUION_EXPOSICION.md`](docs/GUION_EXPOSICION.md).

**Opción manual:** para dejar todo limpio antes de la clase, `bash scripts/reiniciar_demo.sh -y`.
Esto vacía el DW y genera de nuevo 7 días de archivos en `landing/`. Luego:

1. **Instalación funcionando.** Ejecutar `bash scripts/iniciar.sh` y luego `bash scripts/estado.sh`.
   Se ven los 4 procesos y la salud de cada componente. Abrir <http://localhost:8080> (admin / admin).
2. **Configuración.** En *Admin → Connections* están `erp_origen` y `dw_central`. En
   *Admin → Variables*, el umbral de calidad y las rutas.
3. **El DAG.** Abrir `etl_ventas_dw` y mostrar la vista **Graph** (grupos, branch, sensor), la
   pestaña **Code** y la documentación del DAG.
4. **Activar los DAGs** con el interruptor de los 3. El scheduler crea enseguida la ejecución
   **programada** de hoy a las 06:00, que procesa el día anterior. Seguirla en la vista **Grid**.
   Al terminar, `mart_ventas_diarias` se ejecuta **solo**: es la programación por datos. Se puede
   ver en el menú **Assets**.
5. **Carga histórica (backfill)** de los días anteriores, que ya están en `landing/`:
   ```bash
   source scripts/env.sh
   airflow backfill create --dag-id etl_ventas_dw \
       --from-date $(date -d '-6 day' +%F) --to-date $(date -d '-1 day' +%F)T12:00:00
   ```
   También se puede hacer desde la interfaz: **Trigger → Backfill**. Las ejecuciones corren
   de una en una (`max_active_runs=1`).
6. **Sensor esperando datos.** Hacer *Trigger* de `etl_ventas_dw` con `fecha_proceso` = **hoy**.
   Todavía no hay archivos, así que `esperar_archivos` queda en *up_for_reschedule*. Luego hacer
   *Trigger* de `simulador_fuentes` con `fecha` = hoy. Los CSV aparecen, el sensor los detecta y
   el ETL continúa.
7. **Calidad de datos.** En los logs de `validar_y_transformar_ventas` se ve el reporte por regla.
8. **Lote rechazado.** Ejecutar `simulador_fuentes` con `fecha` = mañana y `pct_errores` = `0.45`.
   Después, `etl_ventas_dw` con `fecha_proceso` = mañana. El branch toma `calidad_rechazada`,
   la carga se omite (*skipped*) y la ejecución queda en rojo. Mostrar la alerta con
   `cat data/alertas/alertas.log`.
9. **Reproceso idempotente.** La tienda "reenvía" los archivos corregidos: ejecutar el simulador
   para la misma fecha con `pct_errores` = `0.06` y volver a ejecutar el ETL. Esta vez carga.
   Ejecutarlo una vez más: la cantidad de filas no cambia.
10. **Resultado en la base central:** `bash scripts/consultar_dw.sh` muestra la auditoría, ventas
    por día, tienda y categoría, top de productos, medios de pago y los rechazos con su motivo.
    Los reportes CSV del mart quedan en `data/reportes/`.

## 5. Estructura del proyecto

```
lab-12/
├── README.md
├── docs/GUION_EXPOSICION.md       # explicación, guion oral y preguntas frecuentes
├── scripts/
│   ├── env.sh                     # TODA la configuración (rutas, puertos, AIRFLOW__*)
│   ├── instalar_todo.sh           # pasos 1-5 en uno
│   ├── 01_instalar_airflow.sh     # venv + pip + constraints
│   ├── 02_configurar_postgres.sh  # instancia propia, 3 bases, usuarios, permisos
│   ├── 03_inicializar_airflow.sh  # db migrate, usuario, conexiones, variables
│   ├── iniciar.sh / detener.sh / estado.sh
│   ├── generar_datos.py           # datos fuente desde la terminal
│   ├── consultar_dw.sh            # consultas de resultado
│   ├── demo_guiada.py             # demo interactiva paso a paso (qué decir + ejecución)
│   ├── reiniciar_demo.sh          # deja la demo en cero
│   └── empaquetar.sh              # genera lab-12_G3.zip para la entrega (sin .venv ni datos)
├── dags/
│   ├── etl_ventas_dw.py           # ETL principal
│   ├── simulador_fuentes.py       # genera actividad en las fuentes
│   ├── mart_ventas_diarias.py     # data mart disparado por asset
│   ├── sql/                       # SQL de carga (dimensiones, hechos, mart)
│   └── comun/                     # código compartido (no son DAGs; ver .airflowignore)
│       ├── transformaciones.py    # reglas de calidad + transformación (pandas)
│       ├── generador.py           # simulador del ERP y de los POS
│       ├── db.py                  # inserción de DataFrames en una transacción
│       ├── assets.py              # definición de los Assets
│       └── notificaciones.py      # callback de alertas
├── sql/
│   ├── erp_origen.sql             # esquema de la base origen
│   ├── dw_central.sql             # esquema staging / dw / calidad
│   └── consultas_demo.sql
├── tests/                         # pytest: reglas de calidad e integridad de DAGs
├── data/                          # landing, procesados, maestros, reportes, alertas
├── airflow_home/                  # AIRFLOW_HOME: airflow.cfg, logs de tareas
└── run/                           # logs y PIDs de los servicios
```

## 6. Solución de problemas

| Síntoma | Causa / solución |
|---|---|
| `iniciar.sh` no responde en 8080 | Revisar `run/api-server.log`; el puerto puede estar ocupado (`AIRFLOW_PORT=8081 bash scripts/iniciar.sh`) |
| Un DAG no aparece | `airflow dags list-import-errors`; el dag-processor revisa la carpeta cada 20 s |
| `could not connect to server` | PostgreSQL detenido: `bash scripts/iniciar.sh` lo levanta |
| `esperar_archivos` no termina | No hay CSV de esa fecha en `data/landing/`: ejecutar `simulador_fuentes` para esa fecha |
| Ver el log de una tarea | Interfaz → la tarea → **Logs**, o `airflow_home/logs/dag_id=…/run_id=…/task_id=…/` |
| Error de librerías `libstdc++` en NixOS | `env.sh` exporta `LD_LIBRARY_PATH` desde `NIX_LD_LIBRARY_PATH` (requiere `programs.nix-ld.enable`) |

## 7. Evidencia de la ejecución de prueba

Ejecución real de `python3 scripts/demo_guiada.py --auto --reiniciar` en este equipo
(NixOS, Python 3.14, Airflow 3.4.0, PostgreSQL 17), el 10/12/2026. Tabla `calidad.auditoria_cargas`:

```
 fecha_proceso | leidas | validas | rechazadas | %rech | cargadas | monto_cargado |  estado   | tipo
---------------+--------+---------+------------+-------+----------+---------------+-----------+-----------
 2026-12-09    |    379 |     343 |         36 |  9.50 |      343 |     153647.22 | CARGADO   | scheduled  <- paso 4: cron 06:00
 2026-12-03    |    417 |     376 |         41 |  9.83 |      376 |     164835.16 | CARGADO   | backfill   <- paso 5
 2026-12-05    |    468 |     426 |         42 |  8.97 |      426 |     182119.15 | CARGADO   | backfill
 2026-12-06    |    420 |     386 |         34 |  8.10 |      386 |     154104.01 | CARGADO   | backfill
 2026-12-04    |    427 |     395 |         32 |  7.49 |      395 |     186407.62 | CARGADO   | backfill
 2026-12-07    |    469 |     426 |         43 |  9.17 |      426 |     209540.40 | CARGADO   | backfill
 2026-12-08    |    482 |     441 |         41 |  8.51 |      441 |     203315.89 | CARGADO   | backfill
 2026-12-10    |    430 |     392 |         38 |  8.84 |      392 |     187480.94 | CARGADO   | manual     <- paso 6: el sensor esperó
 2026-12-11    |    485 |     216 |        269 | 55.46 |        0 |          0.00 | RECHAZADO | manual     <- paso 8: cuarentena
 2026-12-11    |    456 |     411 |         45 |  9.87 |      411 |     175390.00 | CARGADO   | manual     <- paso 9: archivos corregidos
 2026-12-11    |    456 |     411 |         45 |  9.87 |      411 |     175390.00 | CARGADO   | manual     <- paso 9: reproceso, mismas 411 filas
```
