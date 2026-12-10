-- Dimensión fecha: se agrega el día procesado (si aún no existe)
INSERT INTO dw.dim_fecha (fecha_id, fecha, anio, trimestre, mes, nombre_mes, dia,
                          dia_semana, nombre_dia, es_fin_semana)
SELECT to_char(d, 'YYYYMMDD')::int, d,
       extract(year FROM d), extract(quarter FROM d), extract(month FROM d),
       (ARRAY['Enero','Febrero','Marzo','Abril','Mayo','Junio','Julio','Agosto',
              'Setiembre','Octubre','Noviembre','Diciembre'])[extract(month FROM d)::int],
       extract(day FROM d), extract(isodow FROM d),
       (ARRAY['Lunes','Martes','Miercoles','Jueves','Viernes','Sabado','Domingo'])[extract(isodow FROM d)::int],
       extract(isodow FROM d) IN (6, 7)
FROM (SELECT %(fecha)s::date AS d) x
ON CONFLICT (fecha_id) DO NOTHING;
