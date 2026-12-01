"""Genera infra/adf/*.json (linked services, datasets, pipeline) para Azure Data Factory.
Parámetros por variables de entorno (con valores por defecto del despliegue de referencia):
  GITHUB_RAW_BASE, STORAGE_ACCOUNT, DATABRICKS_HOST, DATABRICKS_WORKSPACE_RESOURCE_ID, DATABRICKS_JOB_ID
Uso:  python tools/generar_adf.py        y luego  infra/desplegar_adf.sh
"""
import json
import os
from pathlib import Path

root = Path(__file__).resolve().parent.parent
out = Path(os.environ.get("ADF_OUT", root / "infra" / "adf"))
out.mkdir(parents=True, exist_ok=True)
raw = os.environ.get("GITHUB_RAW_BASE", "https://raw.githubusercontent.com/manuel-arguelles-ai/wind-farm-lakehouse-databricks/main/data/landing/")
acct = os.environ.get("STORAGE_ACCOUNT", "<cuenta-adls>")
host = os.environ.get("DATABRICKS_HOST", "https://adb-<id>.<n>.azuredatabricks.net")
wsid = os.environ.get("DATABRICKS_WORKSPACE_RESOURCE_ID", "/subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.Databricks/workspaces/<workspace>")
job = os.environ.get("DATABRICKS_JOB_ID", "0")

files = sorted(str(p.relative_to(root / "data/landing")) for p in (root / "data/landing").rglob("*") if p.is_file())
w = lambda n, o: (out / n).write_text(json.dumps(o["properties"], indent=2, ensure_ascii=False) + "\n")  # `az datafactory ... --properties/--pipeline` esperan el contenido sin el envoltorio

w("ls_http_github.json", {"properties": {"type": "HttpServer", "typeProperties": {"url": raw, "authenticationType": "Anonymous", "enableServerCertificateValidation": True}}})
w("ls_adls.json", {"properties": {"type": "AzureBlobFS", "typeProperties": {"url": f"https://{acct}.dfs.core.windows.net"}}})  # sin credencial = identidad administrada de ADF
w("ls_databricks.json", {"properties": {"type": "AzureDatabricks", "typeProperties": {"domain": host, "authentication": "MSI", "workspaceResourceId": wsid}}})
w("ds_http_binary.json", {"properties": {"type": "Binary", "linkedServiceName": {"referenceName": "ls_http_github", "type": "LinkedServiceReference"},
    "parameters": {"rel": {"type": "string"}},
    "typeProperties": {"location": {"type": "HttpServerLocation", "relativeUrl": {"value": "@dataset().rel", "type": "Expression"}}}}})
w("ds_adls_binary.json", {"properties": {"type": "Binary", "linkedServiceName": {"referenceName": "ls_adls", "type": "LinkedServiceReference"},
    "parameters": {"rel": {"type": "string"}},
    "typeProperties": {"location": {"type": "AzureBlobFSLocation", "fileSystem": "windlh",
        "folderPath": {"value": "@concat('landing/', substring(dataset().rel, 0, lastindexof(dataset().rel, '/')))", "type": "Expression"},
        "fileName": {"value": "@last(split(dataset().rel, '/'))", "type": "Expression"}}}}})
w("pl_wind_ingest.json", {"properties": {
    "description": "Copia los archivos del sistema fuente (HTTP) al landing en ADLS Gen2 y dispara el job de Databricks (medallion + IA + pronóstico).",
    "parameters": {"archivos": {"type": "array", "defaultValue": files}, "job_id": {"type": "string", "defaultValue": job}},
    "activities": [
        {"name": "copiar_archivos", "type": "ForEach",
         "typeProperties": {"items": {"value": "@pipeline().parameters.archivos", "type": "Expression"}, "isSequential": False, "batchCount": 8,
            "activities": [{"name": "copiar", "type": "Copy",
                "inputs": [{"referenceName": "ds_http_binary", "type": "DatasetReference", "parameters": {"rel": "@item()"}}],
                "outputs": [{"referenceName": "ds_adls_binary", "type": "DatasetReference", "parameters": {"rel": "@item()"}}],
                "typeProperties": {"source": {"type": "BinarySource", "storeSettings": {"type": "HttpReadSettings", "requestMethod": "GET"}},
                                   "sink": {"type": "BinarySink", "storeSettings": {"type": "AzureBlobFSWriteSettings"}}},
                "policy": {"retry": 2, "retryIntervalInSeconds": 15, "timeout": "0.00:10:00"}}]}},
        {"name": "ejecutar_job_databricks", "type": "DatabricksJob", "dependsOn": [{"activity": "copiar_archivos", "dependencyConditions": ["Succeeded"]}],
         "linkedServiceName": {"referenceName": "ls_databricks", "type": "LinkedServiceReference"},
         "typeProperties": {"jobId": {"value": "@pipeline().parameters.job_id", "type": "Expression"}},
         "policy": {"timeout": "0.02:00:00"}}]}})
print(f"{len(files)} archivos en el pipeline; JSON escritos en {out}")
