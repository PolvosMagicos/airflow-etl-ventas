-- Dimensión cliente (SCD tipo 1). El cliente 0 = CLIENTE ANONIMO ya existe.
INSERT INTO dw.dim_cliente (documento, nombres, email, distrito, fecha_registro, actualizado_en)
SELECT documento, initcap(nombres), lower(email), distrito, fecha_registro, now()
FROM staging.clientes
ON CONFLICT (documento) DO UPDATE
   SET nombres = EXCLUDED.nombres, email = EXCLUDED.email, distrito = EXCLUDED.distrito,
       fecha_registro = EXCLUDED.fecha_registro, actualizado_en = now()
 WHERE (dw.dim_cliente.nombres, dw.dim_cliente.email, dw.dim_cliente.distrito)
       IS DISTINCT FROM (EXCLUDED.nombres, EXCLUDED.email, EXCLUDED.distrito);
