# Guion de exposición y explicación técnica

Este documento explica **cómo se construyó** el laboratorio y **por qué** se tomó cada decisión.
Incluye un **guion oral** para la demostración y las **preguntas** más probables con su respuesta.

> Para la demo en vivo: `bash scripts/iniciar.sh` y luego `python3 scripts/demo_guiada.py --reiniciar`.
> El script muestra en cada paso lo que hay que decir y lo ejecuta.

---

## 1. Resumen en 30 segundos

> "Instalé **Apache Airflow 3.4** en Linux de forma nativa, con **PostgreSQL** como base de
> metadatos y **LocalExecutor**. Construí un flujo diario que toma datos de **tres tipos de
> fuente**: una base de datos ERP, archivos CSV de tres tiendas con formatos distintos y un JSON.
> Les aplica **9 reglas de calidad**, los **transforma** y los carga en una **base central**
> con modelo estrella. Está **programado** a las 6 am. Además usa un **sensor** que espera los
> archivos, un **branch** que bloquea los lotes con demasiados errores, **reintentos y
> alertas**, **backfill** para cargar el histórico y un **data mart** que se ejecuta solo cuando
> llegan datos nuevos."

---

## 2. Cómo se construyó (orden de trabajo)

### Paso 1: Elegir la arquitectura

Había tres opciones:

| Opción | Ventaja | Por qué no / por qué sí |
|---|---|---|
| `airflow standalone` + SQLite | Un solo comando | Solo para pruebas: SQLite no permite tareas en paralelo de forma fiable |
| Docker Compose oficial (CeleryExecutor + Redis) | Es la configuración "de libro" | Docker no estaba instalado y oculta los componentes dentro de contenedores |
| **Nativa: venv + pip + PostgreSQL + LocalExecutor** ✅ | Cada componente es un proceso visible que se puede explicar | Es lo que se usa en un servidor pequeño real y escala cambiando solo el executor |

### Paso 2: Instalar Airflow (`scripts/01_instalar_airflow.sh`)

- Se crea un **entorno virtual** (`.venv`) para no mezclar librerías con las del sistema.
- Se instala con `pip install "apache-airflow[postgres]==3.4.0" --constraint <url>`.
  El archivo de **constraints** es la lista oficial de versiones probadas juntas. Sin él, pip
  puede instalar versiones incompatibles de las ~150 dependencias de Airflow.
- Los **proveedores** (*providers*) son paquetes que agregan conectores: `postgres` (hook y
  conexiones), `common-sql` (operadores SQL y de calidad) y `standard` (sensores, operadores
  básicos).

### Paso 3: Las bases de datos (`scripts/02_configurar_postgres.sh`)

Se creó una instancia **propia** de PostgreSQL (carpeta `.pgdata`, puerto 5433) con tres bases:

| Base | Rol | Usuario |
|---|---|---|
| `airflow_meta` | Metadatos de Airflow (ejecuciones, estados, XCom, conexiones) | `airflow` |
| `erp_origen` | **Fuente**: el sistema transaccional (clientes, productos) | `erp_user` |
| `dw_central` | **Destino**: el Data Warehouse | `etl_user` |

El usuario del ETL (`etl_user`) solo tiene permiso de **lectura** sobre el ERP. Es el
principio de **mínimo privilegio**: el proceso de carga no puede dañar la fuente.

### Paso 4: Inicializar Airflow (`scripts/03_inicializar_airflow.sh`)

- `airflow db migrate` crea las tablas de metadatos en `airflow_meta`.
- Se crean las **conexiones** (`erp_origen`, `erp_admin`, `dw_central`). Así las contraseñas no
  están en el código: se guardan **cifradas con Fernet** en la base de metadatos.
- Se crean las **variables**: el umbral de calidad (15 %) y las rutas de las carpetas.
- Toda la configuración está en `scripts/env.sh` con variables `AIRFLOW__SECCION__CLAVE`, que
  tienen prioridad sobre `airflow.cfg`.

### Paso 5: Los 4 procesos de Airflow 3 (`scripts/iniciar.sh`)

| Proceso | Qué hace |
|---|---|
| `airflow api-server` | Interfaz web, API REST y **Execution API**: las tareas reportan su estado a través de ella |
| `airflow scheduler` | Revisa horarios y dependencias, decide qué tarea toca y la lanza con el **LocalExecutor** (subprocesos) |
| `airflow dag-processor` | Lee los `.py` de `dags/`, los valida y guarda el DAG serializado en la base |
| `airflow triggerer` | Ejecuta tareas *diferibles* (asíncronas) sin ocupar un *slot* |

### Paso 6: Las fuentes de datos (`dags/comun/generador.py`)

Para no depender de datos reales se construyó un **simulador**:

- En el **ERP** registra clientes nuevos y cambia un precio cada día.
- Cada **tienda** genera un CSV de ventas. La tienda T03 usa **otro formato**: separador `;`,
  coma decimal, fecha `dd/mm/aaaa` y otros nombres de columna. Esto obliga a estandarizar.
- Hay un **JSON** con el maestro de tiendas.
- Inyecta **errores a propósito** (6 % por defecto): cantidades 0 o negativas, precios vacíos o
  negativos, fechas imposibles o de otro día, productos y tiendas inexistentes, duplicados,
  códigos en minúscula y clientes vacíos o desconocidos.
- Es **determinista**: la misma fecha genera siempre los mismos datos, así la demo es repetible.

### Paso 7: Calidad y transformación (`dags/comun/transformaciones.py`)

Son funciones puras de pandas, **sin Airflow**, para poder probarlas aparte. Primero estandarizan
los datos (mayúsculas, sin espacios, medios de pago homologados) y luego aplican las reglas en
orden. Una fila rechazada sale con **la regla y el motivo**:

| Regla | Qué valida | Acción |
|---|---|---|
| R01 | Campos obligatorios | Rechazar |
| R02 | Fecha válida y del día procesado | Rechazar |
| R03 | Cantidad entera > 0 | Rechazar |
| R04 | Precio > 0 | Rechazar |
| R05 | La tienda existe | Rechazar |
| R06 | El producto existe en el ERP (integridad referencial) | Rechazar |
| R07 | Sin duplicados (ticket + producto) | Deduplicar |
| R08 | Cliente conocido; si no, `CLIENTE ANONIMO` | Corregir |
| R09 | Códigos en formato estándar | Corregir |

### Paso 8: El DAG principal (`dags/etl_ventas_dw.py`)

1. `determinar_fecha`: toma el parámetro manual o usa "ayer" respecto a la ejecución.
2. `esperar_archivos`: **sensor** que espera los CSV del día (revisa cada 15 s, máximo 15 min).
3. Grupo `extraccion`: 4 tareas **en paralelo** (ERP clientes, ERP productos, JSON, CSV) que copian
   los datos crudos al esquema `staging`.
4. `validar_y_transformar_ventas`: aplica las 9 reglas y guarda las filas limpias, los rechazos
   y los resultados por regla.
5. `evaluar_calidad`: **branch**. Si el % de rechazo supera el umbral, va a `calidad_rechazada`
   (falla, alerta, no se carga nada). Si no, va a `calidad_aprobada`.
6. Grupo `carga`: actualiza las dimensiones (upsert, **SCD tipo 1**) y luego la tabla de hechos
   (borra e inserta la fecha **en una sola transacción**).
7. Grupo `calidad_post_carga`: controles SQL sobre el DW ya cargado (nulos, monto = cantidad ×
   precio, unicidad y **conciliación** staging = DW).
8. `registrar_auditoria`: guarda una fila de auditoría y **publica el asset** `dw_fact_ventas`.
9. `archivar_archivos`: mueve los CSV a `procesados/<fecha>/`.

Lo demás está en `default_args`: **2 reintentos** cada 15 s, timeout de 10 min y
`on_failure_callback` (la alerta).

### Paso 9: El data mart (`dags/mart_ventas_diarias.py`)

`schedule=[FACT_VENTAS]`: **no tiene horario**. Airflow lo ejecuta cada vez que el ETL actualiza
el asset. Refresca la tabla agregada, verifica que su total cuadre con la tabla de hechos y
exporta un CSV del día. La fecha la recibe en el evento del asset.

### Paso 10: Pruebas y ensayo

- `tests/`: 9 pruebas con pytest. Prueban cada regla con un CSV hecho a mano y verifican que los
  DAGs importen sin errores y tengan la forma esperada.
- `airflow dags test etl_ventas_dw`: ejecuta el DAG completo en un solo proceso, sin scheduler.
- `scripts/demo_guiada.py --auto`: ensaya toda la demo de punta a punta.

---

## 3. Problemas encontrados y cómo se resolvieron

Contar esto muestra que el trabajo fue real: rara vez algo funciona a la primera.

| Problema | Causa | Solución |
|---|---|---|
| `initdb` falló: *postgres.bki does not exist* | En NixOS los binarios son enlaces simbólicos y `initdb` buscaba sus archivos en la ruta del enlace | `env.sh` resuelve la ruta real del binario (`readlink -f`). Sirve también para Debian/Ubuntu (`/usr/lib/postgresql/<v>/bin`) |
| pandas/numpy no cargaban en NixOS | Las ruedas *manylinux* necesitan `libstdc++`, que NixOS no tiene en la ruta estándar | `env.sh` agrega `NIX_LD_LIBRARY_PATH` a `LD_LIBRARY_PATH` (solo en NixOS) |
| `ModuleNotFoundError: comun` | La carpeta `dags/` no estaba en el `sys.path` de todos los procesos | `PYTHONPATH` en `env.sh` y `.airflowignore` para que `comun/` no se lea como DAG |
| El SQL de carga de hechos (DELETE + INSERT) fallaba | `PostgresHook` usa **psycopg 3**, que con parámetros no acepta varias sentencias en un mismo `execute` | `split_statements=True`: se ejecutan una por una **en la misma transacción** |
| El data mart falló con *duplicate key* durante el backfill | 4 cargas terminaron en el mismo segundo y lanzaron 4 refrescos del mart **simultáneos**. Con `DELETE` + `INSERT`, dos transacciones insertaban lo mismo | `TRUNCATE`, que toma un **bloqueo exclusivo** (la segunda espera a la primera), y `max_active_runs=1` en el DAG del mart |
| La regla R09 marcaba 75 % de filas "corregidas" | Contaba como corrección la homologación normal del medio de pago (VISA → TARJETA) | R09 cuenta solo los códigos mal escritos; la homologación es una transformación |

---

## 4. Guion oral (10 a 12 minutos)

Cada fila coincide con un paso de `scripts/demo_guiada.py`.

| Min | Paso | Qué mostrar | Qué decir (idea central) |
|---|---|---|---|
| 0:00 | Intro | README | "El objetivo es orquestar un flujo de datos: fuentes, calidad, transformación, carga y programación." |
| 0:30 | 1. Arquitectura | `estado.sh`, http://localhost:8080 | "Instalación nativa. Hay 4 procesos y PostgreSQL de metadatos; todos están sanos." |
| 1:30 | 2. Configuración | Admin → Connections / Variables | "Las credenciales son conexiones cifradas y los parámetros son variables: nada está escrito en el código." |
| 2:30 | 3. DAGs | Graph y Code de `etl_ventas_dw` | "Un DAG es un flujo escrito en Python. Aquí se ven el sensor, los grupos y el branch." |
| 3:30 | 4. Cron | Activar DAGs, vista Grid | "El horario es `0 6 * * *`. Al activarlo corre la ejecución de hoy, que procesa ayer. Al terminar, el data mart se ejecuta solo, por el asset." |
| 5:00 | 5. Backfill | Ejecuciones *backfill* en Grid | "Para el histórico, backfill crea una ejecución por día pasado. Van de una en una." |
| 6:00 | 6. Sensor | `esperar_archivos` en amarillo | "No hay archivos de hoy, así que el sensor espera sin ocupar recursos. Llegan los archivos y continúa." |
| 7:00 | 7. Calidad | Log de `validar_y_transformar_ventas` | "Hay 9 reglas. Cada rechazo queda guardado con su motivo y el dato original." |
| 8:00 | 8. Cuarentena | Ejecución en rojo, alerta | "Con 45 % de errores no se carga nada: el branch lo detiene y avisa." |
| 9:00 | 9. Idempotencia | Mismo número de filas dos veces | "Reprocesar no duplica, porque se borra e inserta la fecha en una sola transacción." |
| 10:00 | 10. Resultado | `consultar_dw.sh`, `data/reportes/` | "Este es el resultado en la base central: modelo estrella, auditoría y data mart." |
| 11:00 | Cierre | | "Para escalar se cambia el executor a Celery o Kubernetes. Para HDFS se usa el proveedor de HDFS; el resto del flujo no cambia." |

---

## 5. Conceptos clave en palabras simples

| Concepto | Explicación corta | En el proyecto |
|---|---|---|
| **DAG** | Grafo dirigido acíclico: tareas con dependencias y sin ciclos, escrito en Python | Los 3 archivos de `dags/` |
| **Tarea / Operador** | Una unidad de trabajo. El operador es la plantilla (SQL, Python, sensor…) | `SQLExecuteQueryOperator`, `@task` |
| **TaskFlow API** | Decoradores `@dag` y `@task`: funciones de Python que se convierten en tareas | Casi todas las tareas Python |
| **Hook** | Cliente reutilizable para hablar con un sistema externo | `PostgresHook("dw_central")` |
| **Conexión** | Credenciales con nombre, guardadas cifradas | `erp_origen`, `dw_central` |
| **Variable** | Parámetro global editable desde la interfaz | `etl_umbral_rechazo_pct` |
| **Param** | Parámetro de una ejecución manual (formulario en *Trigger*) | `fecha_proceso`, `pct_errores` |
| **XCom** | Paso de datos **pequeños** entre tareas, guardado en la base de metadatos | Métricas de calidad, lista de archivos |
| **Sensor** | Tarea que espera una condición. En modo *reschedule* libera el *slot* entre revisiones | `esperar_archivos` |
| **Branch** | Elige qué camino seguir; las demás ramas quedan *skipped* | `evaluar_calidad` |
| **TaskGroup** | Agrupa tareas en el gráfico | `extraccion`, `carga`, `calidad_post_carga` |
| **Asset** (antes *Dataset*) | Representa un dato. Un DAG lo produce y otro se ejecuta cuando cambia | `dw_fact_ventas` |
| **Logical date** | La fecha "lógica" de la ejecución (no siempre la de hoy) | Define qué día se procesa |
| **Catchup / Backfill** | Ejecutar fechas pasadas del horario | `airflow backfill create` |
| **Executor** | Cómo y dónde corren las tareas | `LocalExecutor` (subprocesos) |
| **Idempotencia** | Ejecutar dos veces da el mismo resultado que una | DELETE + INSERT por fecha en una transacción |
| **Staging** | Zona intermedia con los datos crudos antes de transformarlos | Esquema `staging` |
| **Modelo estrella** | Una tabla de hechos (ventas) rodeada de dimensiones (fecha, tienda, producto, cliente) | Esquema `dw` |
| **SCD tipo 1** | Si cambia un atributo de una dimensión, se sobrescribe (sin historial) | Cambio de precio del producto |

---

## 6. Preguntas probables y respuestas

**¿Airflow es una herramienta ETL?**
No exactamente. Airflow es un **orquestador**: no transforma los datos por sí mismo, sino que
**coordina** las tareas que lo hacen (Python, SQL, Spark…) y controla cuándo corren, en qué
orden, qué pasa si fallan y qué quedó registrado. Frente a un ETL tradicional (Pentaho, SSIS,
Talend), los flujos son **código**: se versionan en git, se revisan y se prueban. El trabajo
pesado se delega a la base de datos o a otro motor.

**¿Por qué PostgreSQL y no SQLite para los metadatos?**
SQLite no maneja bien la escritura concurrente. Con PostgreSQL se pueden correr tareas en
paralelo (las 4 extracciones lo hacen) y es la base recomendada para producción.

**¿Por qué LocalExecutor?**
Ejecuta tareas en paralelo como subprocesos de una sola máquina, que es suficiente aquí. El
SequentialExecutor (una tarea a la vez) ya no existe en Airflow 3. Para varias máquinas se usa
CeleryExecutor o KubernetesExecutor, y **los DAGs no cambian**.

**¿Qué cambió de Airflow 2 a Airflow 3?**
- El *webserver* se reemplazó por el **api-server** (FastAPI) con una interfaz nueva en React.
- Las tareas ya no se conectan a la base de metadatos: hablan con la **Execution API** a través del **Task SDK** (`airflow.sdk`).
- El **dag-processor** es un proceso separado y obligatorio.
- Los *Datasets* ahora se llaman **Assets**.
- El backfill lo gestiona el scheduler.
- Desaparecieron SequentialExecutor, SubDAGs y `execution_date` (ahora `logical_date`).

**¿Qué pasa si falla una tarea?**
Se reintenta 2 veces, con 15 s de espera. Si sigue fallando, se ejecuta el callback, que escribe
la alerta en `data/alertas/alertas.log` (en producción sería correo o Slack). Las tareas que
dependen de ella no corren, y se puede relanzar solo esa tarea con *Clear*.

**¿Y si se cae el servidor a la mitad?**
El estado de cada tarea está en la base de metadatos. Al volver, el scheduler retoma y las tareas
interrumpidas se reintentan. Como las cargas son **idempotentes**, reintentar no duplica datos.

**¿Cómo garantizas que no se dupliquen datos?**
- Hechos: `DELETE` de la fecha + `INSERT` en **una transacción**.
- Dimensiones: `INSERT … ON CONFLICT DO UPDATE` (upsert).
- Staging: se borra por fecha antes de insertar.
- `max_active_runs=1`, para que dos días no pisen el mismo staging.

Se demostró ejecutando la misma fecha dos veces: 411 filas en ambos casos.

**¿Por qué no pasas los datos entre tareas con XCom?**
XCom se guarda en la base de metadatos y es para datos pequeños: métricas, nombres de archivo.
Los datos de verdad viajan por las tablas de `staging` en la base central, que es la práctica
recomendada.

**¿Cómo está programado?**
Con la expresión cron `0 6 * * *` en zona `America/Lima` (todos los días a las 06:00), y procesa
el día anterior. `catchup=False` evita que al activarlo se lancen todas las fechas desde
`start_date`; para el histórico se usa **backfill**. El data mart está programado **por datos**
(asset), no por horario.

**¿Para qué sirve el sensor? ¿Por qué modo reschedule?**
Para no procesar antes de que lleguen los archivos. En modo *poke* la tarea ocupa un *slot* todo
el tiempo que espera. En *reschedule* lo libera entre revisiones (cada 15 s) y vuelve a
programarse. Si en 15 minutos no llegan los archivos, falla y avisa.

**¿Dónde está la calidad de datos?**
En **dos niveles**:
1. **Antes de cargar**: 9 reglas en pandas. Rechazan, deduplican o corrigen, y cada rechazo queda en `calidad.rechazos` con el motivo y el registro original en JSON.
2. **Después de cargar**: operadores SQL de Airflow (`SQLColumnCheckOperator`, `SQLTableCheckOperator`, `SQLCheckOperator`) verifican el DW y concilian staging contra DW.

Además, si el % de rechazo supera el 15 %, el **branch** no deja cargar el lote.

**¿Por qué un modelo estrella?**
Separa los hechos medibles (cantidad, monto) de su contexto (cuándo, dónde, qué, quién). Así las
consultas analíticas son simples y rápidas, y es el diseño estándar de un Data Warehouse.

**¿Cómo agregarías HDFS como fuente?**
Instalando el proveedor `apache-airflow-providers-apache-hdfs`:
- el sensor pasa a ser `WebHdfsSensor`;
- la extracción lee con `WebHDFSHook` en lugar de la carpeta local.

El resto del flujo no cambia. Esa es la ventaja de orquestar: se reemplaza una pieza sin tocar
las demás.

**¿Es seguro?**
- Las contraseñas de las conexiones están **cifradas con Fernet** en la base de metadatos.
- El usuario del ETL solo puede **leer** el ERP.
- La interfaz pide usuario y contraseña, y la API usa tokens JWT.

Las claves `admin/admin` son solo para el laboratorio. En producción se usaría un *secrets
backend* (por ejemplo Vault) y HTTPS.

**¿Cómo lo probaste?**
- Con **pytest** (9 pruebas): las reglas con un CSV de prueba y la integridad de los DAGs.
- Con `airflow dags test`, que ejecuta el DAG completo sin el scheduler.
- Con la demo completa en modo automático (`demo_guiada.py --auto`).

**¿Cuánto demora?**
Un día de datos (unas 450 líneas, 20 tareas) se procesa en unos 5 a 10 segundos. Casi todo ese
tiempo es la coordinación entre tareas, no el procesamiento.

**¿Para qué está el triggerer si no lo usas?**
Es parte de la arquitectura estándar de Airflow 3 y lo necesitan los operadores *diferibles*
(asíncronos), que esperan sin ocupar un *slot*. En esta demo el sensor usa *reschedule*, pero
con el triggerer activo se podría cambiar a modo diferible.

---

## 7. "Muéstrame dónde está…"

| Si piden ver… | Abrir |
|---|---|
| La instalación | `scripts/01_instalar_airflow.sh`, `scripts/env.sh` |
| La configuración de Airflow | `scripts/env.sh` (sección "Configuración de Airflow") |
| El flujo / las dependencias | `dags/etl_ventas_dw.py` (al final: "dependencias") o la vista Graph |
| Las reglas de calidad | `dags/comun/transformaciones.py` |
| El SQL de carga | `dags/sql/cargar_fact_ventas.sql` (idempotencia), `cargar_dim_*.sql` (upsert) |
| La programación | `schedule="0 6 * * *"` en `etl_ventas_dw.py`; `schedule=[FACT_VENTAS]` en `mart_ventas_diarias.py` |
| El modelo de la base central | `sql/dw_central.sql` |
| Los reintentos y alertas | `default_args` en `etl_ventas_dw.py`, `dags/comun/notificaciones.py` |
| Las pruebas | `tests/` → `pytest -q tests/` |
| Los logs de una tarea | Interfaz → tarea → Logs, o `airflow_home/logs/` |
