-- =============================================================================
--  Base CENTRAL: dw_central  (Data Warehouse con modelo estrella)
--    staging  -> datos crudos tal como llegan de las fuentes (zona de aterrizaje)
--    dw       -> dimensiones + tabla de hechos + data mart agregado
--    calidad  -> registros rechazados y resultados de reglas de calidad
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dw;
CREATE SCHEMA IF NOT EXISTS calidad;

-- ----------------------------------------------------------------- STAGING ---
-- Todas las columnas de staging son de texto: se guarda lo que llegó, sin perder nada.
CREATE TABLE IF NOT EXISTS staging.ventas_raw (
    fecha_proceso    DATE NOT NULL,
    archivo_origen   TEXT NOT NULL,
    nro_linea        INT  NOT NULL,
    nro_ticket       TEXT,
    fecha_hora       TEXT,
    cod_tienda       TEXT,
    dni_cliente      TEXT,
    cod_producto     TEXT,
    cantidad         TEXT,
    precio_unitario  TEXT,
    medio_pago       TEXT,
    cargado_en       TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS staging.ventas_limpias (
    fecha_proceso    DATE          NOT NULL,
    nro_ticket       VARCHAR(20)   NOT NULL,
    linea            INT           NOT NULL,
    fecha_hora       TIMESTAMP     NOT NULL,
    cod_tienda       VARCHAR(5)    NOT NULL,
    dni_cliente      VARCHAR(12)   NOT NULL,
    cod_producto     VARCHAR(10)   NOT NULL,
    cantidad         INT           NOT NULL,
    precio_unitario  NUMERIC(10,2) NOT NULL,
    monto_total      NUMERIC(12,2) NOT NULL,
    medio_pago       VARCHAR(20)   NOT NULL,
    archivo_origen   TEXT          NOT NULL
);

CREATE TABLE IF NOT EXISTS staging.clientes (
    documento VARCHAR(12), nombres VARCHAR(120), email VARCHAR(120),
    distrito VARCHAR(60), fecha_registro DATE, actualizado_en TIMESTAMP
);
CREATE TABLE IF NOT EXISTS staging.productos (
    producto_id VARCHAR(10), nombre VARCHAR(120), categoria VARCHAR(60),
    precio_lista NUMERIC(10,2), activo BOOLEAN, actualizado_en TIMESTAMP
);
CREATE TABLE IF NOT EXISTS staging.tiendas (
    cod_tienda VARCHAR(5), nombre VARCHAR(80), ciudad VARCHAR(60),
    region VARCHAR(60), formato VARCHAR(30), apertura DATE
);

-- --------------------------------------------------------------- DIMENSIONES ---
CREATE TABLE IF NOT EXISTS dw.dim_fecha (
    fecha_id      INT PRIMARY KEY,          -- AAAAMMDD
    fecha         DATE NOT NULL UNIQUE,
    anio          SMALLINT NOT NULL,
    trimestre     SMALLINT NOT NULL,
    mes           SMALLINT NOT NULL,
    nombre_mes    VARCHAR(12) NOT NULL,
    dia           SMALLINT NOT NULL,
    dia_semana    SMALLINT NOT NULL,        -- 1 = lunes ... 7 = domingo
    nombre_dia    VARCHAR(12) NOT NULL,
    es_fin_semana BOOLEAN NOT NULL
);

CREATE TABLE IF NOT EXISTS dw.dim_tienda (
    tienda_key   SERIAL PRIMARY KEY,
    cod_tienda   VARCHAR(5) NOT NULL UNIQUE,
    nombre       VARCHAR(80) NOT NULL,
    ciudad       VARCHAR(60),
    region       VARCHAR(60),
    formato      VARCHAR(30),
    apertura     DATE,
    actualizado_en TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_producto (
    producto_key  SERIAL PRIMARY KEY,
    producto_id   VARCHAR(10) NOT NULL UNIQUE,
    nombre        VARCHAR(120) NOT NULL,
    categoria     VARCHAR(60) NOT NULL,
    precio_lista  NUMERIC(10,2) NOT NULL,
    activo        BOOLEAN NOT NULL,
    actualizado_en TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dw.dim_cliente (
    cliente_key    SERIAL PRIMARY KEY,
    documento      VARCHAR(12) NOT NULL UNIQUE,
    nombres        VARCHAR(120) NOT NULL,
    email          VARCHAR(120),
    distrito       VARCHAR(60),
    fecha_registro DATE,
    actualizado_en TIMESTAMP NOT NULL DEFAULT now()
);
-- Miembro especial para ventas sin cliente identificado
INSERT INTO dw.dim_cliente (cliente_key, documento, nombres, distrito)
VALUES (0, '00000000', 'CLIENTE ANONIMO', 'N/D')
ON CONFLICT DO NOTHING;

-- ---------------------------------------------------------------- HECHOS ---
CREATE TABLE IF NOT EXISTS dw.fact_ventas (
    venta_id        BIGSERIAL PRIMARY KEY,
    fecha_id        INT NOT NULL REFERENCES dw.dim_fecha (fecha_id),
    tienda_key      INT NOT NULL REFERENCES dw.dim_tienda (tienda_key),
    producto_key    INT NOT NULL REFERENCES dw.dim_producto (producto_key),
    cliente_key     INT NOT NULL REFERENCES dw.dim_cliente (cliente_key),
    nro_ticket      VARCHAR(20) NOT NULL,
    linea           INT NOT NULL,
    fecha_hora      TIMESTAMP NOT NULL,
    medio_pago      VARCHAR(20) NOT NULL,
    cantidad        INT NOT NULL,
    precio_unitario NUMERIC(10,2) NOT NULL,
    monto_total     NUMERIC(12,2) NOT NULL,
    archivo_origen  TEXT NOT NULL,
    dag_run_id      TEXT,
    cargado_en      TIMESTAMP NOT NULL DEFAULT now(),
    UNIQUE (nro_ticket, linea)
);
CREATE INDEX IF NOT EXISTS ix_fact_ventas_fecha ON dw.fact_ventas (fecha_id);

-- --------------------------------------------------------------- DATA MART ---
CREATE TABLE IF NOT EXISTS dw.agg_ventas_diarias (
    fecha          DATE NOT NULL,
    cod_tienda     VARCHAR(5) NOT NULL,
    tienda         VARCHAR(80) NOT NULL,
    categoria      VARCHAR(60) NOT NULL,
    tickets        INT NOT NULL,
    unidades       INT NOT NULL,
    monto_total    NUMERIC(14,2) NOT NULL,
    ticket_promedio NUMERIC(12,2) NOT NULL,
    actualizado_en TIMESTAMP NOT NULL DEFAULT now(),
    PRIMARY KEY (fecha, cod_tienda, categoria)
);

-- ------------------------------------------------------- CALIDAD Y AUDITORÍA ---
CREATE TABLE IF NOT EXISTS calidad.rechazos (
    rechazo_id     BIGSERIAL PRIMARY KEY,
    fecha_proceso  DATE NOT NULL,
    archivo_origen TEXT,
    nro_linea      INT,
    regla          VARCHAR(10) NOT NULL,
    motivo         TEXT NOT NULL,
    registro       JSONB NOT NULL,
    dag_run_id     TEXT,
    registrado_en  TIMESTAMP NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_rechazos_fecha ON calidad.rechazos (fecha_proceso);

CREATE TABLE IF NOT EXISTS calidad.resultados (
    resultado_id   BIGSERIAL PRIMARY KEY,
    fecha_proceso  DATE NOT NULL,
    regla          VARCHAR(10) NOT NULL,
    descripcion    TEXT NOT NULL,
    evaluados      INT NOT NULL,
    fallidos       INT NOT NULL,
    pct_fallidos   NUMERIC(6,2) NOT NULL,
    accion         VARCHAR(20) NOT NULL,       -- RECHAZAR / CORREGIR / DEDUPLICAR
    dag_run_id     TEXT,
    registrado_en  TIMESTAMP NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS calidad.auditoria_cargas (
    auditoria_id     BIGSERIAL PRIMARY KEY,
    dag_run_id       TEXT NOT NULL,
    fecha_proceso    DATE NOT NULL,
    archivos         INT NOT NULL,
    filas_leidas     INT NOT NULL,
    filas_validas    INT NOT NULL,
    filas_rechazadas INT NOT NULL,
    filas_corregidas INT NOT NULL,
    filas_cargadas   INT NOT NULL,
    pct_rechazo      NUMERIC(6,2) NOT NULL,
    monto_cargado    NUMERIC(14,2) NOT NULL,
    estado           VARCHAR(20) NOT NULL,
    registrado_en    TIMESTAMP NOT NULL DEFAULT now()
);
