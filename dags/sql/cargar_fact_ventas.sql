-- Tabla de hechos. Carga IDEMPOTENTE por partición de fecha:
-- se borra el día y se vuelve a insertar en la MISMA transacción,
-- así reprocesar un día nunca duplica ventas.
DELETE FROM dw.fact_ventas
 WHERE fecha_id = to_char(%(fecha)s::date, 'YYYYMMDD')::int;

INSERT INTO dw.fact_ventas (fecha_id, tienda_key, producto_key, cliente_key, nro_ticket, linea,
                            fecha_hora, medio_pago, cantidad, precio_unitario, monto_total,
                            archivo_origen, dag_run_id)
SELECT to_char(v.fecha_hora, 'YYYYMMDD')::int,
       t.tienda_key, p.producto_key, COALESCE(c.cliente_key, 0),
       v.nro_ticket, v.linea, v.fecha_hora, v.medio_pago, v.cantidad,
       v.precio_unitario, v.monto_total, v.archivo_origen, %(run_id)s
FROM staging.ventas_limpias v
JOIN dw.dim_tienda   t ON t.cod_tienda  = v.cod_tienda
JOIN dw.dim_producto p ON p.producto_id = v.cod_producto
LEFT JOIN dw.dim_cliente c ON c.documento = v.dni_cliente
WHERE v.fecha_proceso = %(fecha)s::date;
