"""Genera notebooks/esperado.py (cifras del oráculo + verdad de los informes) desde qa/esperado.json y data/verdad/.
Así el notebook de validación nunca tiene cifras escritas a mano. CI comprueba que el archivo está sincronizado."""
import csv, json, pprint
from pathlib import Path

root = Path(__file__).resolve().parent.parent
esperado = json.loads((root / "qa/esperado.json").read_text())
truth = list(csv.DictReader((root / "data/verdad/events_truth.csv").open()))
for r in truth:
    r["hora_inicio"], r["horas_parada"] = int(r["hora_inicio"]), int(r["horas_parada"])
    r["requiere_repuesto"] = r["requiere_repuesto"] == "True"
src = ("# Databricks notebook source\n"
       "# MAGIC %md\n# MAGIC ## esperado — cifras del oráculo (qa/oraculo.py) y verdad de los informes\n# MAGIC GENERADO por `tools/sincronizar_validacion.py`; no editar a mano.\n\n# COMMAND ----------\n"
       f"ESPERADO = {pprint.pformat(esperado, sort_dicts=False, width=110)}\n\nTRUTH_EVENTS = {pprint.pformat(truth, sort_dicts=False, width=110)}\n")
(root / "notebooks/esperado.py").write_text(src)
print("notebooks/esperado.py escrito")
