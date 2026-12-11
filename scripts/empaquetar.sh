#!/usr/bin/env bash
# =============================================================================
#  Crea lab-12_G3.zip para la entrega (grupo G3): solo código, SQL, pruebas y documentación.
#  Excluye lo que se regenera: .venv, .pgdata, airflow_home, run, data/*, cachés,
#  y el informe de evidencias (docs/evidencias/, escudo.png), que se entrega aparte.
# =============================================================================
set -euo pipefail
LAB_DIR="$(cd "$(dirname "$0")/.." && pwd)"
python3 - "$LAB_DIR" <<'EOF'
import sys, zipfile
from pathlib import Path
lab = Path(sys.argv[1])
excluir = {".git", ".venv", ".pgdata", "airflow_home", "run", "data", "__pycache__", ".pytest_cache",
           "evidencias", "escudo.png"}   # el informe PDF y su carátula se entregan aparte
destino = lab / "lab-12_G3.zip"
with zipfile.ZipFile(destino, "w", zipfile.ZIP_DEFLATED) as z:
    for p in sorted(lab.rglob("*")):
        rel = p.relative_to(lab)
        if p.is_file() and not set(rel.parts) & excluir and p.suffix != ".zip":
            z.write(p, Path("lab-12") / rel)
    for sub in ("landing", "procesados", "maestros", "reportes", "alertas"):
        z.writestr(f"lab-12/data/{sub}/", "")          # carpetas vacías
print(f"{destino}  ({destino.stat().st_size // 1024} KB)")
for n in sorted(zipfile.ZipFile(destino).namelist()): print("  ", n)
EOF
