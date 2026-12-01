#!/usr/bin/env bash
# Despliega las definiciones de ADF (infra/adf/*.json) en una factory existente, con identidad administrada.
# Requiere: az login, extensión datafactory, y que la identidad tenga "Storage Blob Data Contributor" sobre el contenedor
# y esté registrada como service principal del workspace con CAN_MANAGE_RUN sobre el job (ver docs/DISENO.md, D12).
# Uso: STORAGE_ACCOUNT=... DATABRICKS_HOST=https://adb-....azuredatabricks.net RG=... FACTORY=... SUB=... DATABRICKS_JOB_ID=... infra/desplegar_adf.sh
set -euo pipefail
: "${RG:?}" "${FACTORY:?}" "${SUB:?}" "${DATABRICKS_JOB_ID:?}"
cd "$(dirname "$0")/.."
DATABRICKS_WORKSPACE_RESOURCE_ID="/subscriptions/$SUB/resourceGroups/${WS_RG:-$RG}/providers/Microsoft.Databricks/workspaces/${WORKSPACE:?}" \
  ADF_OUT="${ADF_OUT:-infra/adf}" python3 tools/generar_adf.py
for ls in ls_http_github ls_adls ls_databricks; do
  az datafactory linked-service create -g "$RG" --factory-name "$FACTORY" --name "$ls" --properties "@${ADF_OUT:-infra/adf}/$ls.json" -o none
done
for ds in ds_http_binary ds_adls_binary; do
  az datafactory dataset create -g "$RG" --factory-name "$FACTORY" --name "$ds" --properties "@${ADF_OUT:-infra/adf}/$ds.json" -o none
done
# El pipeline se despliega por la API REST: la CLI de az (SDK antiguo) no conoce la actividad DatabricksJob y la guarda sin `type`.
BODY=$(python3 -c "import json,sys; print(json.dumps({'properties': json.load(open(sys.argv[1]))}))" "${ADF_OUT:-infra/adf}/pl_wind_ingest.json")
az rest --method put -o none --body "$BODY" \
  --url "https://management.azure.com/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.DataFactory/factories/$FACTORY/pipelines/pl_wind_ingest?api-version=2018-06-01"
echo "pipeline pl_wind_ingest desplegado en $FACTORY"
