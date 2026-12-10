#!/usr/bin/env bash
# =============================================================================
#  Paso 2: PostgreSQL local para el laboratorio (puerto 5433)
#    - airflow_meta : base de METADATOS de Airflow (DAG runs, task instances, XCom...)
#    - erp_origen   : base ORIGEN (clientes y productos del ERP)
#    - dw_central   : base CENTRAL / Data Warehouse (destino del ETL)
#  La instancia vive en ./.pgdata y no interfiere con otro PostgreSQL del sistema.
# =============================================================================
set -euo pipefail
source "$(dirname "$0")/env.sh"
mkdir -p "$RUN_DIR"

# 1) Crear el clúster (solo la primera vez)
if [ ! -f "$PGDATA/PG_VERSION" ]; then
  echo ">> initdb en $PGDATA"
  PWFILE="$(mktemp)"; echo "$PG_SUPERPASS" > "$PWFILE"
  initdb -D "$PGDATA" -U "$PG_SUPERUSER" --pwfile="$PWFILE" \
         --auth-local=trust --auth-host=scram-sha-256 -E UTF8 --locale=C
  rm -f "$PWFILE"
  cat >> "$PGDATA/postgresql.conf" <<EOF

# --- Laboratorio Airflow ---
port = ${PGPORT}
listen_addresses = 'localhost'
unix_socket_directories = '${PGDATA}'
max_connections = 200
timezone = 'America/Lima'
EOF
fi

# 2) Arrancar el servidor si no está corriendo
if ! pg_ctl -D "$PGDATA" status >/dev/null 2>&1; then
  echo ">> Iniciando PostgreSQL en puerto $PGPORT"
  pg_ctl -D "$PGDATA" -l "$RUN_DIR/postgres.log" -w start
fi

PSQL_SU=(psql -h "$PGDATA" -p "$PGPORT" -U "$PG_SUPERUSER" -v ON_ERROR_STOP=1 -q)

crear_rol_y_bd () {   # $1=usuario $2=clave $3=base
  "${PSQL_SU[@]}" -d postgres <<EOF
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$1') THEN
    CREATE ROLE $1 LOGIN PASSWORD '$2';
  END IF;
END \$\$;
EOF
  if ! "${PSQL_SU[@]}" -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='$3'" | grep -q 1; then
    "${PSQL_SU[@]}" -d postgres -c "CREATE DATABASE $3 OWNER $1"
    echo "   base $3 creada (dueño $1)"
  fi
}

# 3) Roles y bases de datos
crear_rol_y_bd "$AF_DB_USER"  "$AF_DB_PASS"  "$AF_DB_NAME"
crear_rol_y_bd "$ERP_DB_USER" "$ERP_DB_PASS" "$ERP_DB_NAME"
crear_rol_y_bd "$DW_DB_USER"  "$DW_DB_PASS"  "$DW_DB_NAME"

# 4) Esquemas de las bases origen y central
echo ">> Creando tablas de $ERP_DB_NAME y $DW_DB_NAME"
PGPASSWORD="$ERP_DB_PASS" psql -h localhost -p "$PGPORT" -U "$ERP_DB_USER" -d "$ERP_DB_NAME" \
     -v ON_ERROR_STOP=1 -q -f "$LAB_DIR/sql/erp_origen.sql"
PGPASSWORD="$DW_DB_PASS"  psql -h localhost -p "$PGPORT" -U "$DW_DB_USER"  -d "$DW_DB_NAME" \
     -v ON_ERROR_STOP=1 -q -f "$LAB_DIR/sql/dw_central.sql"

# 5) El usuario del ETL solo puede LEER la base origen (principio de mínimo privilegio)
"${PSQL_SU[@]}" -d "$ERP_DB_NAME" <<EOF
GRANT CONNECT ON DATABASE $ERP_DB_NAME TO $DW_DB_USER;
GRANT USAGE ON SCHEMA public TO $DW_DB_USER;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO $DW_DB_USER;
ALTER DEFAULT PRIVILEGES FOR ROLE $ERP_DB_USER IN SCHEMA public GRANT SELECT ON TABLES TO $DW_DB_USER;
EOF

echo ">> PostgreSQL listo:"
"${PSQL_SU[@]}" -d postgres -c "SELECT datname AS base, pg_get_userbyid(datdba) AS dueno FROM pg_database WHERE datname IN ('$AF_DB_NAME','$ERP_DB_NAME','$DW_DB_NAME') ORDER BY 1"
