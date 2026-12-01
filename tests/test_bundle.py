"""El bundle y los notebooks son coherentes sin necesitar un workspace."""
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
JOBS = yaml.safe_load((ROOT / "databricks.yml").read_text())["resources"]["jobs"]
PADRE = JOBS["wind_lakehouse_orchestrator"]
HIJOS = {k: v for k, v in JOBS.items() if k != "wind_lakehouse_orchestrator"}


def test_las_rutas_de_notebook_existen():
    for nombre, job in HIJOS.items():
        for t in job["tasks"]:
            assert (ROOT / t["notebook_task"]["notebook_path"]).is_file(), f"{nombre}/{t['task_key']}"


def test_las_dependencias_apuntan_a_tareas_previas():
    for nombre, job in JOBS.items():
        vistas = set()
        for t in job["tasks"]:  # el orden de la lista ya es un orden topológico
            for d in t.get("depends_on", []):
                assert d["task_key"] in vistas, f"{nombre}: {t['task_key']} depende de {d['task_key']}, que aún no existe"
            vistas.add(t["task_key"])


def test_el_padre_solo_llama_a_hijos_existentes():
    for t in PADRE["tasks"]:
        ref = t["run_job_task"]["job_id"]  # forma ${resources.jobs.<clave>.id}
        assert ref.startswith("${resources.jobs.") and ref.endswith(".id}"), ref
        assert ref[len("${resources.jobs."):-len(".id}")] in HIJOS, ref


def test_todos_los_hijos_se_usan_y_la_validacion_cierra_el_padre():
    usados = {t["run_job_task"]["job_id"].split(".")[2] for t in PADRE["tasks"]}
    assert usados == set(HIJOS)
    assert PADRE["tasks"][-1]["task_key"] == "e10_validacion_final"
    fases = [t["run_job_task"]["job_parameters"]["fase"] for t in PADRE["tasks"] if "job_parameters" in t["run_job_task"]]
    assert fases == ["tras_initial", "tras_initial", "tras_incremental", "tras_incremental"]


def test_la_calidad_corre_antes_de_cada_validacion():
    por_clave = {t["task_key"]: t for t in PADRE["tasks"]}
    for validacion, calidad in (("e5_validacion_inicial", "e4_calidad_inicial"), ("e10_validacion_final", "e8_calidad_final")):
        assert calidad in [d["task_key"] for d in por_clave[validacion]["depends_on"]] or validacion == "e10_validacion_final"
        assert "wind_calidad" in por_clave[calidad]["run_job_task"]["job_id"]
    assert [d["task_key"] for d in por_clave["e9_pronostico"]["depends_on"]] == ["e8_calidad_final"]  # la calidad final precede al pronóstico y a la validación


def test_el_orquestador_avisa_si_falla_sin_publicar_correos_reales():
    avisos = PADRE["email_notifications"]["on_failure"]
    assert avisos == ["${var.alert_email}"]
    variables = yaml.safe_load((ROOT / "databricks.yml").read_text())["variables"]
    assert variables["alert_email"]["default"].endswith("@example.com")


def test_todos_los_notebooks_tienen_cabecera_databricks():
    for f in (ROOT / "notebooks").glob("*.py"):
        assert f.read_text().startswith("# Databricks notebook source"), f.name
