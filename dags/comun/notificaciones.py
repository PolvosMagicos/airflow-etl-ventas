"""
Callback de fallas. En producción aquí se enviaría un correo, Slack o Teams
(Airflow trae "notifiers" para eso). En el laboratorio se escribe una alerta
en data/alertas/alertas.log y en el log de la tarea.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime
from pathlib import Path

ALERTAS = Path(__file__).resolve().parents[2] / "data" / "alertas" / "alertas.log"
log = logging.getLogger(__name__)


def notificar_falla(context) -> None:
    ti = context.get("ti") or context.get("task_instance")
    alerta = {
        "momento": datetime.now().isoformat(timespec="seconds"),
        "dag_id": getattr(ti, "dag_id", None),
        "tarea": getattr(ti, "task_id", None),
        "run_id": context.get("run_id"),
        "intento": getattr(ti, "try_number", None),
        "error": str(context.get("exception"))[:500],
    }
    ALERTAS.parent.mkdir(parents=True, exist_ok=True)
    with ALERTAS.open("a", encoding="utf-8") as f:
        f.write(json.dumps(alerta, ensure_ascii=False) + "\n")
    log.error("ALERTA enviada al equipo de datos: %s", alerta)
