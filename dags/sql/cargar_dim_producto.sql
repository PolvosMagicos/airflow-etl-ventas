-- Dimensión producto (SCD tipo 1). Solo se actualizan filas que realmente cambiaron.
INSERT INTO dw.dim_producto (producto_id, nombre, categoria, precio_lista, activo, actualizado_en)
SELECT producto_id, nombre, categoria, precio_lista, activo, now()
FROM staging.productos
ON CONFLICT (producto_id) DO UPDATE
   SET nombre = EXCLUDED.nombre, categoria = EXCLUDED.categoria,
       precio_lista = EXCLUDED.precio_lista, activo = EXCLUDED.activo, actualizado_en = now()
 WHERE (dw.dim_producto.nombre, dw.dim_producto.categoria, dw.dim_producto.precio_lista, dw.dim_producto.activo)
       IS DISTINCT FROM (EXCLUDED.nombre, EXCLUDED.categoria, EXCLUDED.precio_lista, EXCLUDED.activo);
