"""Pruebas de integridad de los DAGs: se importan sin errores y tienen la forma esperada."""
import pytest
from airflow.dag_processing.dagbag import DagBag


@pytest.fixture(scope="module")
def dagbag():
    return DagBag()


def test_sin_errores_de_importacion(dagbag):
    assert dagbag.import_errors == {}
    assert set(dagbag.dag_ids) == {"etl_ventas_dw", "simulador_fuentes", "mart_ventas_diarias"}


def test_etl_programacion_y_reintentos(dagbag):
    dag = dagbag.get_dag("etl_ventas_dw")
    assert dag.timetable.__class__.__name__ == "CronTriggerTimetable"
    assert dag.max_active_runs == 1
    for t in dag.tasks:
        assert t.on_failure_callback, f"{t.task_id} sin callback de falla"


def test_etl_flujo(dagbag):
    dag = dagbag.get_dag("etl_ventas_dw")
    t = dag.task_dict
    assert t["evaluar_calidad"].downstream_task_ids == {"calidad_aprobada", "calidad_rechazada"}
    assert "extraccion.extraer_ventas_csv" in t["esperar_archivos"].downstream_task_ids
    assert "carga.cargar_fact_ventas" in t["carga.cargar_dim_producto"].downstream_task_ids
    assert t["calidad_rechazada"].retries == 0


def test_mart_programado_por_asset(dagbag):
    dag = dagbag.get_dag("mart_ventas_diarias")
    assert dag.timetable.__class__.__name__ == "AssetTriggeredTimetable"
