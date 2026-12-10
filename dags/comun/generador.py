"""
Simulador de los SISTEMAS FUENTE de una cadena de tiendas de tecnología.

Fuentes que se generan:
  1. Base de datos ERP (PostgreSQL erp_origen): clientes y productos.
  2. Archivos planos CSV: cada tienda exporta sus ventas del día desde su POS.
       - T01 y T02: separador ',' / decimales con punto / fecha ISO
       - T03 (otro proveedor de POS): separador ';' / decimales con coma /
         fecha dd/mm/aaaa / otros nombres de columna
  3. Archivo JSON: maestro de tiendas.

Para que la demo de CALIDAD DE DATOS tenga sentido se inyectan errores
controlados (cantidad 0 o negativa, producto inexistente, precio vacío,
fecha inválida, duplicados, códigos en minúscula, DNI vacío o desconocido...).

Los datos son deterministas: la misma fecha genera siempre los mismos archivos.
"""
from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta
from pathlib import Path

TIENDAS = [
    {"cod_tienda": "T01", "nombre": "Tienda Lima Centro", "ciudad": "Lima",
     "region": "Lima", "formato": "Galeria", "apertura": "2015-03-01"},
    {"cod_tienda": "T02", "nombre": "Tienda Miraflores", "ciudad": "Lima",
     "region": "Lima", "formato": "Centro comercial", "apertura": "2018-07-15"},
    {"cod_tienda": "T03", "nombre": "Tienda Arequipa", "ciudad": "Arequipa",
     "region": "Sur", "formato": "Calle", "apertura": "2021-11-20"},
]

# (id, nombre, categoría, precio de lista en soles)
PRODUCTOS = [
    ("P001", "Laptop Lenovo IdeaPad 3 15\"", "Computadoras", 2199.00),
    ("P002", "Laptop HP 240 G9", "Computadoras", 1899.00),
    ("P003", "PC de escritorio Ryzen 5", "Computadoras", 2599.00),
    ("P004", "Monitor LG 24\" IPS", "Monitores", 549.00),
    ("P005", "Monitor Samsung 27\" Curvo", "Monitores", 899.00),
    ("P006", "Mouse Logitech M170", "Accesorios", 39.90),
    ("P007", "Teclado Redragon Kumara", "Accesorios", 159.00),
    ("P008", "Audifonos HyperX Cloud II", "Accesorios", 329.00),
    ("P009", "Webcam Logitech C920", "Accesorios", 289.00),
    ("P010", "Memoria USB Kingston 64GB", "Almacenamiento", 29.90),
    ("P011", "Disco SSD Kingston 1TB", "Almacenamiento", 259.00),
    ("P012", "Disco externo Seagate 2TB", "Almacenamiento", 319.00),
    ("P013", "Router TP-Link Archer C6", "Redes", 169.00),
    ("P014", "Switch TP-Link 8 puertos", "Redes", 89.90),
    ("P015", "Repetidor WiFi Mercusys", "Redes", 59.90),
    ("P016", "Smartphone Xiaomi Redmi 13", "Telefonia", 799.00),
    ("P017", "Smartphone Samsung Galaxy A35", "Telefonia", 1399.00),
    ("P018", "Cargador rapido 65W USB-C", "Telefonia", 89.00),
    ("P019", "Impresora Epson EcoTank L3250", "Impresion", 799.00),
    ("P020", "Tinta Epson 544 (pack x4)", "Impresion", 129.00),
]
# Productos con mayor rotación pesan más
PESOS_PRODUCTOS = [3, 3, 1, 3, 2, 10, 6, 4, 3, 12, 6, 4, 4, 3, 5, 4, 3, 6, 2, 7]

NOMBRES = ["Juan", "Maria", "Carlos", "Rosa", "Luis", "Ana", "Jorge", "Lucia",
           "Pedro", "Carmen", "Miguel", "Elena", "Jose", "Patricia", "Diego",
           "Sofia", "Ricardo", "Valeria", "Fernando", "Gabriela", "Raul", "Milagros"]
APELLIDOS = ["Quispe", "Flores", "Rodriguez", "Huaman", "Garcia", "Mamani",
             "Torres", "Chavez", "Ramos", "Vargas", "Castillo", "Mendoza",
             "Rojas", "Sanchez", "Diaz", "Gutierrez", "Ccori", "Paredes"]
DISTRITOS = ["Cercado de Lima", "Miraflores", "San Isidro", "Surco", "Los Olivos",
             "San Juan de Lurigancho", "Comas", "La Victoria", "Jesus Maria",
             "Cayma", "Yanahuara", "Cerro Colorado"]

# El POS de cada tienda escribe el medio de pago "a su manera"
MEDIOS_PAGO = ["EFECTIVO", "efectivo", "Efectivo ", "TARJETA", "Tarjeta", "VISA",
               "Mastercard", "YAPE", "yape", "Plin"]

CABECERA_ESTANDAR = ["nro_ticket", "fecha_hora", "cod_tienda", "dni_cliente",
                     "cod_producto", "cantidad", "precio_unitario", "medio_pago"]
CABECERA_T03 = ["TICKET", "FECHA", "TIENDA", "DOC_CLIENTE", "SKU", "CANT",
                "PRECIO", "PAGO"]

TIPOS_ERROR = ["cantidad_cero", "cantidad_negativa", "producto_inexistente",
               "precio_vacio", "precio_negativo", "fecha_invalida", "fecha_otro_dia",
               "ticket_vacio", "tienda_inexistente"]


def _nuevo_cliente(rnd: random.Random, fecha_registro: date) -> tuple:
    nombre = rnd.choice(NOMBRES)
    ap1, ap2 = rnd.sample(APELLIDOS, 2)
    dni = f"{rnd.randint(10_000_000, 79_999_999)}"
    email = f"{nombre.lower()}.{ap1.lower()}{rnd.randint(1, 99)}@correo.pe"
    return (dni, f"{nombre} {ap1} {ap2}", email, rnd.choice(DISTRITOS), fecha_registro)


def sembrar_erp(conn, n_clientes: int = 150) -> dict:
    """Carga inicial del ERP (idempotente): catálogo de productos y clientes."""
    rnd = random.Random(2026)
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO productos (producto_id, nombre, categoria, precio_lista) "
            "VALUES (%s, %s, %s, %s) ON CONFLICT (producto_id) DO NOTHING",
            PRODUCTOS,
        )
        cur.execute("SELECT count(*) FROM clientes")
        existentes = cur.fetchone()[0]
        nuevos = [_nuevo_cliente(rnd, date(2024, 1, 1) + timedelta(days=rnd.randint(0, 600)))
                  for _ in range(max(0, n_clientes - existentes))]
        cur.executemany(
            "INSERT INTO clientes (documento, nombres, email, distrito, fecha_registro) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (documento) DO NOTHING",
            nuevos,
        )
        cur.execute("SELECT count(*) FROM productos")
        n_prod = cur.fetchone()[0]
        cur.execute("SELECT count(*) FROM clientes")
        n_cli = cur.fetchone()[0]
    conn.commit()
    return {"productos": n_prod, "clientes": n_cli}


def escribir_maestro_tiendas(maestros_dir: str | Path) -> Path:
    destino = Path(maestros_dir) / "tiendas.json"
    destino.parent.mkdir(parents=True, exist_ok=True)
    destino.write_text(json.dumps({"generado": datetime.now().isoformat(timespec="seconds"),
                                   "tiendas": TIENDAS}, indent=2, ensure_ascii=False))
    return destino


def _actualizar_erp_del_dia(conn, rnd: random.Random, fecha: date) -> dict:
    """Movimiento del ERP en el día: clientes nuevos y un cambio de precio."""
    nuevos = [_nuevo_cliente(rnd, fecha) for _ in range(rnd.randint(3, 6))]
    prod_id, _, _, precio_base = rnd.choice(PRODUCTOS)
    nuevo_precio = round(precio_base * rnd.choice([0.90, 0.95, 1.05]), 1)
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO clientes (documento, nombres, email, distrito, fecha_registro) "
            "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (documento) DO NOTHING",
            nuevos,
        )
        cur.execute(
            "UPDATE productos SET precio_lista = %s, actualizado_en = now() WHERE producto_id = %s",
            (nuevo_precio, prod_id),
        )
        cur.execute("SELECT documento FROM clientes")
        documentos = [r[0] for r in cur.fetchall()]
        cur.execute("SELECT producto_id, precio_lista FROM productos")
        precios = {r[0]: float(r[1]) for r in cur.fetchall()}
    conn.commit()
    return {"clientes_nuevos": len(nuevos), "cambio_precio": f"{prod_id} -> {nuevo_precio}",
            "documentos": documentos, "precios": precios}


def _formatear(valor_fecha: datetime, precio: float, t03: bool) -> tuple[str, str]:
    if t03:
        return valor_fecha.strftime("%d/%m/%Y %H:%M"), f"{precio:.2f}".replace(".", ",")
    return valor_fecha.strftime("%Y-%m-%d %H:%M:%S"), f"{precio:.2f}"


def simular_dia(conn, fecha: date, landing_dir: str | Path, maestros_dir: str | Path,
                pct_errores: float = 0.06, tickets_por_tienda: tuple[int, int] = (60, 90)) -> dict:
    """Genera la actividad de un día en todas las fuentes y deja los CSV en landing."""
    rnd = random.Random(int(fecha.strftime("%Y%m%d")))
    landing = Path(landing_dir)
    landing.mkdir(parents=True, exist_ok=True)
    escribir_maestro_tiendas(maestros_dir)

    erp = _actualizar_erp_del_dia(conn, rnd, fecha)
    documentos, precios = erp["documentos"], erp["precios"]
    ids_productos = [p[0] for p in PRODUCTOS]

    resumen = {"fecha": fecha.isoformat(), "clientes_nuevos_erp": erp["clientes_nuevos"],
               "cambio_precio_erp": erp["cambio_precio"], "archivos": [], "lineas": 0,
               "errores_inyectados": {}}

    for tienda in TIENDAS:
        cod = tienda["cod_tienda"]
        t03 = cod == "T03"
        filas: list[list[str]] = []
        for n in range(1, rnd.randint(*tickets_por_tienda) + 1):
            ticket = f"{cod}-{fecha:%Y%m%d}-{n:04d}"
            momento = datetime.combine(fecha, datetime.min.time()) + timedelta(
                hours=rnd.randint(9, 21), minutes=rnd.randint(0, 59), seconds=rnd.randint(0, 59))
            r = rnd.random()
            dni = rnd.choice(documentos) if r < 0.70 else ("" if r < 0.90 else str(rnd.randint(80_000_000, 99_999_999)))
            pago = rnd.choice(MEDIOS_PAGO)
            # productos distintos del ticket, elegidos según su rotación
            productos_ticket: list[str] = []
            for _ in range(rnd.choice([1, 1, 1, 2, 2, 3, 4])):
                prod = rnd.choices(ids_productos, weights=PESOS_PRODUCTOS)[0]
                if prod not in productos_ticket:
                    productos_ticket.append(prod)
            for prod in productos_ticket:
                cantidad = rnd.choice([1, 1, 1, 1, 2, 2, 3]) if precios[prod] < 400 else 1
                descuento = rnd.choice([1, 1, 1, 0.95, 0.90])
                fecha_txt, precio_txt = _formatear(momento, precios[prod] * descuento, t03)
                filas.append([ticket, fecha_txt, cod, dni, prod, str(cantidad), precio_txt, pago])

        # ---- Inyección de errores de calidad ---------------------------------
        for fila in filas:
            if rnd.random() < 0.04:          # códigos mal escritos (se corrigen, no se rechazan)
                fila[4] = f" {fila[4].lower()} "
            if rnd.random() >= pct_errores:
                continue
            tipo = rnd.choice(TIPOS_ERROR)
            resumen["errores_inyectados"][tipo] = resumen["errores_inyectados"].get(tipo, 0) + 1
            if tipo == "cantidad_cero":
                fila[5] = "0"
            elif tipo == "cantidad_negativa":
                fila[5] = "-1"
            elif tipo == "producto_inexistente":
                fila[4] = f"P{rnd.randint(900, 999)}"
            elif tipo == "precio_vacio":
                fila[6] = ""
            elif tipo == "precio_negativo":
                fila[6] = "-" + fila[6]
            elif tipo == "fecha_invalida":
                fila[1] = "31/02/2026 25:61" if t03 else "2026-02-31 25:61:00"
            elif tipo == "fecha_otro_dia":
                fila[1], _ = _formatear(datetime.combine(fecha - timedelta(days=3),
                                                         datetime.min.time()) + timedelta(hours=12), 1.0, t03)
            elif tipo == "ticket_vacio":
                fila[0] = ""
            elif tipo == "tienda_inexistente":
                fila[2] = "T99"
        n_dup = int(len(filas) * pct_errores / 2)
        for fila in rnd.sample(filas, k=n_dup):          # duplicados exactos
            filas.insert(rnd.randint(0, len(filas)), list(fila))
        if n_dup:
            resumen["errores_inyectados"]["duplicado"] = resumen["errores_inyectados"].get("duplicado", 0) + n_dup

        archivo = landing / f"ventas_{cod}_{fecha.isoformat()}.csv"
        tmp = archivo.with_suffix(".tmp")         # escritura atómica: el sensor no ve archivos a medias
        with tmp.open("w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, delimiter=";" if t03 else ",")
            w.writerow(CABECERA_T03 if t03 else CABECERA_ESTANDAR)
            w.writerows(filas)
        tmp.replace(archivo)
        resumen["archivos"].append(archivo.name)
        resumen["lineas"] += len(filas)
    return resumen
