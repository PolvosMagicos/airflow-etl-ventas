-- Data mart: ventas diarias por tienda y categoría (refresco completo en una transacción)
-- TRUNCATE toma un bloqueo exclusivo: si dos refrescos coinciden, el segundo espera
-- a que el primero termine (con DELETE ambos insertarían a la vez -> llave duplicada).
TRUNCATE dw.agg_ventas_diarias;

INSERT INTO dw.agg_ventas_diarias (fecha, cod_tienda, tienda, categoria, tickets,
                                   unidades, monto_total, ticket_promedio)
SELECT d.fecha, t.cod_tienda, t.nombre, p.categoria,
       COUNT(DISTINCT f.nro_ticket), SUM(f.cantidad), SUM(f.monto_total),
       ROUND(SUM(f.monto_total) / COUNT(DISTINCT f.nro_ticket), 2)
FROM dw.fact_ventas f
JOIN dw.dim_fecha    d ON d.fecha_id     = f.fecha_id
JOIN dw.dim_tienda   t ON t.tienda_key   = f.tienda_key
JOIN dw.dim_producto p ON p.producto_key = f.producto_key
GROUP BY d.fecha, t.cod_tienda, t.nombre, p.categoria;
