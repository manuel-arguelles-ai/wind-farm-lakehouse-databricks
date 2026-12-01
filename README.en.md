# Wind Farm Lakehouse on Azure Databricks

[![CI](https://github.com/manuel-arguelles-ai/wind-farm-lakehouse-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/manuel-arguelles-ai/wind-farm-lakehouse-databricks/actions/workflows/ci.yml)

🇪🇸 [Español](README.md) · 🇺🇸 **English**

An end-to-end data project for a wind farm: it ingests SCADA telemetry with real-world capture errors, cleans it with explicit rules, **extracts maintenance stops from PDF reports with generative AI**, reconciles them against SCADA, computes KPIs with a geospatial dimension and **forecasts power 24 hours ahead** with a model benchmarked against a baseline. Everything runs as one job, deploys as code, and every figure is checked against an independent calculation.

| | |
|---|---|
| **Result** | 58,484 raw readings → 56,773 in Silver · 828 quarantined with a reason · 89,054 MWh · 45.5 % capacity factor · 26 of 26 stops reconciled between report and SCADA · **83 of 83 in-job checks pass** |
| **Generative AI** | 26 PDF reports → 7 fields each: **26/26 correct on all 7 fields** against the generator's ground truth ([evidence](qa/evidencia/extraccion_ia.txt)) |
| **24 h forecast** | MAE 336 kW vs 725 kW for persistence (**54 % better**) and 399 kW for a physical model (NWP through the theoretical power curve, **16 % better**), over 4 rolling-origin windows the model never saw, with 95 % confidence intervals; normalized error (nMAE) of 9.7 % of installed capacity |
| **Stack** | Azure Databricks · Unity Catalog · Delta Lake · Auto Loader · PySpark · Spark SQL · `ai_parse_document` · `ai_query` · H3 / ST geospatial · scikit-learn · MLflow · Lakeflow Jobs · Asset Bundles · ADLS Gen2 · Azure Data Factory · GitHub Actions · Azure DevOps |
| **Runtime** | About 12 minutes end to end on serverless, triggered by Azure Data Factory: one orchestrator job plus seven stage jobs ([714 s in the recorded run](qa/evidencia/ejecucion_job.json)) |
| **Data** | **Synthetic and reproducible** (fixed seed): 20 turbines, 58,484 hourly readings, 26 PDFs. The "Pampa Alta" farm is fictional |

![Daily energy and availability](docs/img/energia-diaria.png)

**See it without running anything:** the [83 checks](qa/evidencia/comparacion.txt), the [run log](qa/evidencia/ejecucion_job.json) with per-task duration, and the [AI extraction](qa/evidencia/extraccion_ia.txt).

## Architecture

```mermaid
flowchart LR
    SRC["Source system<br/>(HTTP)"] --> ADF["Azure Data Factory<br/>Copy + Databricks Job"]
    ADF --> L[("ADLS Gen2<br/>external landing Volume")]
    L -- "Auto Loader" --> B[("Bronze")]
    L -- "PDF" --> AI["ai_parse_document<br/>+ ai_query"]
    B -- "rules + MERGE" --> S[("Silver")]
    AI --> S
    S --> G[("Gold<br/>facts, KPIs, geo")]
    G --> ML["24 h forecast<br/>MLflow + UC"]
    G --> V{"98 · validation<br/>vs. oracle"}
```

**Deployed components** (editable draw.io diagram: [`docs/arquitectura/arquitectura.drawio`](docs/arquitectura/arquitectura.drawio)):

![Component architecture](docs/img/arquitectura.png)

## What it demonstrates

- **Explicit rules for bad data** (duplicates, three timestamp formats, `-9999` sentinels, null/impossible power, unknown turbines, a frozen sensor): each row is fixed, flagged or sent to a quarantine table with its reason. See the Spanish README for the full table.
- **Incremental load that never duplicates:** the April batch lands via conditional `MERGE` (7,104 inserted, 19 updated); a second pass of the same batch inserts 0 and updates 0, and the job asserts it.
- **Documents → structured data:** `ai_parse_document` + `ai_query` with a strict JSON schema; accuracy is *measured* against ground truth, and each stop is reconciled against SCADA hours (26/26 within ±2 h). The reports are synthetic and templated, so 26/26 proves the method and its verification, not a guarantee on noisy real-world scans.
- **Geospatial:** H3 cells, nearest-neighbour distance and centroid distance with native `ST_`/`h3_` functions, plus a GeoJSON export.
- **Validated forecasting:** rolling-origin validation (4 consecutive 7-day windows, retraining before each), two baselines compared on the same 12,909 turbine-hours (persistence and a physical model: NWP through the theoretical power curve), 95 % confidence intervals by day-block bootstrap, MLflow tracking and a Unity Catalog model. Regression metrics, not classification ones: MAE, RMSE, bias and capacity-normalized nMAE/nRMSE, plus MAE by hour of day. The validation job fails if the model improves less than 25 % over persistence, does not beat the physical model in every window, if the gain over either baseline is not distinguishable from zero (95 % CI), if nMAE exceeds 15 %, or if the metrics are incoherent. Missing lags are handled natively (the model accepts nulls) instead of dropping hours.
- **Data quality in layers:** explicit cleaning rules with a quarantine table; YAML **data contracts** (ODCS v3 subset) that drive Delta `NOT NULL`/`CHECK` constraints, a 78-rule evaluation in Silver and Gold, and the offline CI tests; **profiling** of the raw batch with **drift** detection between batches (it finds the −9999 sentinel, nine spellings of three `status` values, and the new `STOP` value in the incremental batch). The validation also inserts an invalid row and requires Delta to reject it. Tool comparison, including Great Expectations: [`docs/CALIDAD.md`](docs/CALIDAD.md) (Spanish). ![Quality summary](docs/img/calidad-resumen.png)
- **Idempotent:** the conditional `MERGE` inserts 0 and updates 0 when a batch is replayed (proved on a second pass); Auto Loader remembers loaded files and every quality result replaces its own phase.
- **Independent verification:** `qa/oraculo.py` recomputes the control figures with pandas only, sharing no code with the notebooks; CI checks reproducibility and that the expected-values notebook is in sync.
- **Delivery as code:** Databricks Asset Bundle with one job per stage (ingestion, AI documents, gold, data quality, incremental ingestion, forecast, validation) and an orchestrator job that chains them with *Run Job* tasks (`dev`/`prod`, all serverless), GitHub Actions, an Azure DevOps pipeline, and ADF definitions in `infra/adf` with a least-privilege managed identity ([run evidence](qa/evidencia/adf_ejecucion.json): 31 files copied and the full orchestrator in 11 min 51 s, from an empty catalog).

![Capacity factor per turbine](docs/img/mapa-turbinas.png)
![Forecast vs actual](docs/img/pronostico.png)
![MAE by hour of day](docs/img/mae-por-hora.png)

## Provisioned infrastructure

Besides the code, the project needs its own infrastructure. These Azure portal captures show what exists in the subscription (this project's resources are highlighted; the rest of the resource group belongs to other exercises of the same course).

- **Resource group:** the Azure Databricks workspace, the ADLS Gen2 storage account, Azure Data Factory and the Databricks access connector (the identity Unity Catalog uses to read and write storage). ![Resource group](docs/img/infra-01-grupo-recursos.png)
- **Databricks workspace:** Premium tier (required by Unity Catalog) in `Central US`, serverless compute only: no virtual network and no NAT gateway. ![Workspace](docs/img/infra-06-workspace-databricks.png)
- **ADLS Gen2:** a dedicated `windlh` container with `landing` (incoming files and Auto Loader checkpoints) and `managed` (Unity Catalog Delta tables). ![Container](docs/img/infra-02-adls-contenedor.png) ![Landing folder](docs/img/infra-03-adls-landing.png)
- **Least privilege:** only two managed identities can touch the data, only on this container, with *Storage Blob Data Contributor*: the Databricks access connector and the ADF identity. ![Container IAM](docs/img/infra-04-iam-contenedor.png)
- **Unity Catalog external location:** `ext_windlh` points at the container through a storage credential backed by the access connector, so the `windlh` catalog governs the data with no access keys. ![External location](docs/img/infra-05-ubicacion-externa.png)

## Evidence from the real deployment

Screenshots of the actual Azure deployment, cropped to omit accounts and unrelated projects. The pipeline is one **orchestrator job** that runs seven **stage jobs**.

![Orchestrator](docs/img/ui-00-orquestador.png)
![Stage 1 · initial ingestion](docs/img/ui-01-ingesta-inicial.png)
![Stage 2 · AI documents](docs/img/ui-02-documentos-ia.png)
![Stage 3 · gold](docs/img/ui-03-gold.png)
![Stage 4 · data quality](docs/img/ui-04-calidad.png)
![Stage 5 · incremental ingestion](docs/img/ui-05-ingesta-incremental.png)
![Stage 6 · forecast](docs/img/ui-06-pronostico.png)
![Stage 7 · validation](docs/img/ui-07-validacion.png)
![Data Factory pipeline](docs/img/ui-adf-pipeline.png)
![ADF run history: first attempts that failed during setup, then the full runs](docs/img/ui-adf-corridas.png)
![Gold table in Unity Catalog](docs/img/ui-catalogo.png)
![Registered model](docs/img/ui-modelo.png)

The run history includes the failed first attempts, with two configuration causes that are now resolved: the `az` CLI drops the `DatabricksJob` activity type (so the pipeline is deployed via REST) and the ADF service principal needs the `workspace-access` entitlement.

## Run it

```bash
python data/gen_data.py            # optional: regenerate identical data
databricks bundle validate -t dev
databricks bundle deploy   -t dev
databricks bundle run      -t dev wind_lakehouse_orchestrator
```

Details, ADLS variables and design decisions: [docs/EJECUCION.md](docs/EJECUCION.md) · [docs/DISENO.md](docs/DISENO.md) (Spanish).

## Limitations

Synthetic data and a generated NWP (truth plus error); the Gold fact is rebuilt in full each run; hours of a frozen sensor or missing wind are excluded from training and evaluation instead of being imputed. Data quality: Delta constraints cover Silver only (Gold is rebuilt and checked with rules); rules run in custom code, not Great Expectations or Lakeflow expectations (comparison in `docs/CALIDAD.md`); profiling reports data drift, not model drift; the failure e-mail alert is configured but has not been triggered, so it is untested end to end. Infrastructure was provisioned with the Azure CLI and the portal; there is no Bicep or Terraform template to reproduce it. Next steps: a forecast API, drift monitoring, Synapse as an ADF alternative.

MIT licence. Design and code by Manuel Argüelles.
