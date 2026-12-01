"""Lector y evaluador de contratos de datos, en pandas (para el CI, sin Spark).

Las mismas reglas las aplica `notebooks/08_calidad.py` sobre las tablas reales con SQL; aquí se aplican sobre los datos
que produce el oráculo (`qa/oraculo.py`). Si el contrato y el código divergen, `tests/test_contratos.py` falla antes
de desplegar nada.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parent.parent
TIPOS = {"string", "double", "int", "timestamp", "date", "boolean"}


def cargar(directorio: Path = ROOT / "contracts") -> list[dict]:
    return [yaml.safe_load(f.read_text()) for f in sorted(directorio.glob("*.yaml"))]


def errores_de_estructura(c: dict) -> list[str]:
    e = []
    for k in ("apiVersion", "kind", "id", "version", "status", "owner", "table", "primary_key", "columns"):
        if k not in c:
            e.append(f"{c.get('id', '?')}: falta '{k}'")
    nombres = [col["name"] for col in c.get("columns", [])]
    if len(nombres) != len(set(nombres)):
        e.append(f"{c['id']}: columnas repetidas")
    for k in c.get("primary_key", []):
        if k not in nombres:
            e.append(f"{c['id']}: la llave {k} no es una columna")
    for col in c.get("columns", []):
        if col.get("type") not in TIPOS:
            e.append(f"{c['id']}.{col['name']}: tipo '{col.get('type')}' no válido")
        if "min" in col and "max" in col and col["min"] > col["max"]:
            e.append(f"{c['id']}.{col['name']}: min > max")
    return e


def evaluar(c: dict, df: pd.DataFrame, referencias: dict[str, pd.Series]) -> list[dict]:
    """Devuelve una fila por regla: {regla, violan}. `referencias` mapea 'tabla.columna' -> valores válidos."""
    out = []
    falta = [col["name"] for col in c["columns"] if col["name"] not in df.columns]
    out.append({"regla": "esquema:columnas_presentes", "violan": len(falta)})
    for col in c["columns"]:
        n = col["name"]
        if n in falta:
            continue
        s = df[n]
        if col.get("required"):
            out.append({"regla": f"{n}:no_nulo", "violan": int(s.isna().sum())})
        if "min" in col:
            out.append({"regla": f"{n}:min_{col['min']}", "violan": int((s < col["min"]).sum())})
        if "max" in col:
            out.append({"regla": f"{n}:max_{col['max']}", "violan": int((s > col["max"]).sum())})
        if "allowed" in col:
            out.append({"regla": f"{n}:valores_permitidos", "violan": int((s.notna() & ~s.isin(col["allowed"])).sum())})
        if "references" in col:
            ref = referencias[col["references"]]
            out.append({"regla": f"{n}:referencia_{col['references']}", "violan": int((s.notna() & ~s.isin(ref)).sum())})
    out.append({"regla": "llave_primaria_unica", "violan": int(len(df) - len(df.drop_duplicates(c["primary_key"])))})
    for r in c.get("rules", []):
        ok = eval(r["pandas"], {"np": np, "pd": pd}, {k: df[k] for k in df.columns})  # contrato propio del repositorio, no entrada externa
        out.append({"regla": r["name"], "violan": int((~ok.fillna(True).astype(bool)).sum())})
    return out
