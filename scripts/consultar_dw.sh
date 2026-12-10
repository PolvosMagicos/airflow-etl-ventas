#!/usr/bin/env bash
# Muestra el contenido del Data Warehouse central (consultas de sql/consultas_demo.sql)
set -euo pipefail
source "$(dirname "$0")/env.sh"
PGPASSWORD="$DW_DB_PASS" psql -h localhost -p "$PGPORT" -U "$DW_DB_USER" -d "$DW_DB_NAME" \
     -f "$LAB_DIR/sql/consultas_demo.sql"
