"""Reúne la evidencia de una ejecución del orquestador en qa/evidencia/.

Uso:  python tools/extraer_evidencia.py <run_id_orquestador> [--adf-run-id ID --adf-rg RG --adf-factory NOMBRE]
Requiere la CLI de Databricks (perfil en DATABRICKS_PROFILE, por defecto `pf`) y, para ADF, la CLI de az con sesión iniciada.
Varias tareas del orquestador llaman al mismo job hijo (gold, calidad y validación corren dos veces): el run de cada tarea
se identifica por su hora de inicio, no por «el último run del job».
"""
import argparse, glob, hashlib, json, os, subprocess
from pathlib import Path

P = os.environ.get("DATABRICKS_PROFILE", "pf")
OUT = Path(__file__).resolve().parent.parent / "qa" / "evidencia"


def dbx(*a):
    return json.loads(subprocess.check_output(["databricks", "-p", P, *a, "-o", "json"]))


def tarea(x):
    return dict(tarea=x["task_key"], resultado=x["state"]["result_state"], segundos=round((x["end_time"] - x["start_time"]) / 1000, 1))


ap = argparse.ArgumentParser()
ap.add_argument("run_id")
ap.add_argument("--adf-run-id"); ap.add_argument("--adf-rg"); ap.add_argument("--adf-factory")
a = ap.parse_args()

orq = dbx("jobs", "get-run", a.run_id)
etapas, hijos = [], {}
for t in sorted(orq["tasks"], key=lambda t: t["start_time"]):
    jid = str(t["run_job_task"]["job_id"])
    runs = dbx("jobs", "list-runs", "--job-id", jid, "--limit", "10")
    hijo = min(runs, key=lambda r: abs(r["start_time"] - t["start_time"]))  # el run lanzado por esta tarea
    det = dbx("jobs", "get-run", str(hijo["run_id"]))
    hijos[t["task_key"]] = det
    etapas.append(dict(etapa=t["task_key"], job_hijo=det.get("run_name", jid), resultado=t["state"]["result_state"],
                       segundos=round((t["end_time"] - t["start_time"]) / 1000, 1), run_id_hijo=hijo["run_id"],
                       tareas=[tarea(x) for x in sorted(det["tasks"], key=lambda x: x["start_time"])]))
doc = dict(orquestador="wind-lakehouse-orchestrator", run_id=orq["run_id"], disparado_por="Azure Data Factory (pipeline pl_wind_ingest)",
           resultado=orq["state"]["result_state"], duracion_total_s=round((orq["end_time"] - orq["start_time"]) / 1000, 1), etapas=etapas,
           sha256_notebooks={Path(f).name: hashlib.sha256(Path(f).read_bytes()).hexdigest()[:16] for f in sorted(glob.glob(str(OUT.parent.parent / "notebooks" / "*.py")))})
(OUT / "ejecucion_job.json").write_text(json.dumps(doc, indent=2, ensure_ascii=False))

lineas = []
for clave, fase, titulo in (("e5_validacion_inicial", "tras_initial", "TRAS LA CARGA INICIAL"), ("e10_validacion_final", "tras_incremental", "TRAS LA CARGA INCREMENTAL")):
    t98 = hijos[clave]["tasks"][0]
    d = json.loads(dbx("jobs", "get-run-output", str(t98["run_id"]))["notebook_output"]["result"])
    (OUT / f"salida_98_{fase}.json").write_text(json.dumps(d, indent=2, ensure_ascii=False))
    lineas.append(f"== {titulo}: {d['comprobaciones']} comprobaciones, {d['fallos']} fallos ==")
    lineas += [f"{'OK ' if x['ok'] else 'FALLO'} {x['nombre']}: esperado={x['esperado']} obtenido={x['obtenido']}" for x in d["detalle"]]
    lineas.append("")
    print(fase, d["comprobaciones"], "comprobaciones,", d["fallos"], "fallos")
for clave, fase in (("e4_calidad_inicial", "tras_initial"), ("e8_calidad_final", "tras_incremental")):
    o = dbx("jobs", "get-run-output", str(hijos[clave]["tasks"][0]["run_id"]))["notebook_output"]["result"]
    (OUT / f"salida_08_calidad_{fase}.json").write_text(json.dumps(json.loads(o), indent=2, ensure_ascii=False))
(OUT / "comparacion.txt").write_text("\n".join(lineas))

if a.adf_run_id:
    r = json.loads(subprocess.check_output(["az", "datafactory", "pipeline-run", "show", "-g", a.adf_rg, "--factory-name", a.adf_factory, "--run-id", a.adf_run_id, "-o", "json"]))
    adf = json.loads((OUT / "adf_ejecucion.json").read_text())
    adf.update(estado=r["status"], inicio=r["runStart"], fin=r["runEnd"], duracion_s=round(r["durationInMs"] / 1000, 1), job_orquestador_run_id=orq["run_id"])
    (OUT / "adf_ejecucion.json").write_text(json.dumps(adf, indent=2, ensure_ascii=False))
print("orquestador:", doc["resultado"], doc["duracion_total_s"], "s |", len(etapas), "etapas")
