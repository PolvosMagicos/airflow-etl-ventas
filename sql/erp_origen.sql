-- =============================================================================
--  Base ORIGEN: erp_origen  (simula el sistema transaccional / ERP de la empresa)
--  Contiene los maestros de clientes y productos. Las ventas NO están aquí:
--  cada tienda exporta sus ventas del día como archivo plano (CSV).
-- =============================================================================

CREATE TABLE IF NOT EXISTS clientes (
    cliente_id      SERIAL PRIMARY KEY,
    documento       VARCHAR(12)  NOT NULL UNIQUE,   -- DNI
    nombres         VARCHAR(120) NOT NULL,
    email           VARCHAR(120),
    distrito        VARCHAR(60),
    fecha_registro  DATE         NOT NULL DEFAULT CURRENT_DATE,
    actualizado_en  TIMESTAMP    NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS productos (
    producto_id     VARCHAR(10)  PRIMARY KEY,        -- ej. P001
    nombre          VARCHAR(120) NOT NULL,
    categoria       VARCHAR(60)  NOT NULL,
    precio_lista    NUMERIC(10,2) NOT NULL CHECK (precio_lista > 0),
    activo          BOOLEAN      NOT NULL DEFAULT TRUE,
    actualizado_en  TIMESTAMP    NOT NULL DEFAULT now()
);
