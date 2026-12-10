-- Dimensión tienda (SCD tipo 1: se sobrescriben los cambios)
INSERT INTO dw.dim_tienda (cod_tienda, nombre, ciudad, region, formato, apertura, actualizado_en)
SELECT cod_tienda, nombre, ciudad, region, formato, apertura, now()
FROM staging.tiendas
ON CONFLICT (cod_tienda) DO UPDATE
   SET nombre = EXCLUDED.nombre, ciudad = EXCLUDED.ciudad, region = EXCLUDED.region,
       formato = EXCLUDED.formato, apertura = EXCLUDED.apertura, actualizado_en = now()
 WHERE (dw.dim_tienda.nombre, dw.dim_tienda.ciudad, dw.dim_tienda.region, dw.dim_tienda.formato, dw.dim_tienda.apertura)
       IS DISTINCT FROM (EXCLUDED.nombre, EXCLUDED.ciudad, EXCLUDED.region, EXCLUDED.formato, EXCLUDED.apertura);
