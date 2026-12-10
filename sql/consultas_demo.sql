-- =============================================================================
--  Consultas para mostrar el resultado en clase
--    bash scripts/consultar_dw.sh            (o psql ... -f sql/consultas_demo.sql)
-- =============================================================================
\set QUIET 1
\pset border 2
\pset footer off

\echo '\n=== 1. Auditoría de cargas (una fila por ejecución del ETL) ==='
SELECT fecha_proceso, filas_leidas AS leidas, filas_validas AS validas,
       filas_rechazadas AS rechazadas, pct_rechazo AS "%rech", filas_cargadas AS cargadas,
       monto_cargado, estado, to_char(registrado_en, 'DD/MM HH24:MI') AS cuando
FROM calidad.auditoria_cargas ORDER BY auditoria_id;

\echo '\n=== 2. Ventas por día (modelo estrella: hechos + dimensión fecha) ==='
SELECT d.fecha, d.nombre_dia, COUNT(DISTINCT f.nro_ticket) AS tickets,
       SUM(f.cantidad) AS unidades, SUM(f.monto_total) AS monto_soles
FROM dw.fact_ventas f JOIN dw.dim_fecha d USING (fecha_id)
GROUP BY d.fecha, d.nombre_dia ORDER BY d.fecha;

\echo '\n=== 3. Ventas por tienda y categoría (data mart) ==='
SELECT tienda, categoria, SUM(tickets) AS tickets, SUM(unidades) AS unidades,
       SUM(monto_total) AS monto_soles
FROM dw.agg_ventas_diarias GROUP BY tienda, categoria ORDER BY tienda, monto_soles DESC;

\echo '\n=== 4. Top 5 productos por monto ==='
SELECT p.producto_id, p.nombre, p.categoria, SUM(f.cantidad) AS unidades,
       SUM(f.monto_total) AS monto_soles
FROM dw.fact_ventas f JOIN dw.dim_producto p USING (producto_key)
GROUP BY p.producto_id, p.nombre, p.categoria ORDER BY monto_soles DESC LIMIT 5;

\echo '\n=== 5. Medio de pago (homologado en la transformación) ==='
SELECT medio_pago, COUNT(*) AS lineas, SUM(monto_total) AS monto_soles,
       ROUND(100.0 * SUM(monto_total) / SUM(SUM(monto_total)) OVER (), 1) AS pct
FROM dw.fact_ventas GROUP BY medio_pago ORDER BY monto_soles DESC;

\echo '\n=== 6. Calidad: fallas por regla (todas las fechas) ==='
SELECT regla, descripcion, SUM(fallidos) AS fallidos, accion
FROM calidad.resultados GROUP BY regla, descripcion, accion ORDER BY regla;

\echo '\n=== 7. Ejemplos de registros rechazados (con el dato original) ==='
SELECT fecha_proceso, archivo_origen, nro_linea, regla, motivo
FROM calidad.rechazos ORDER BY rechazo_id DESC LIMIT 10;
