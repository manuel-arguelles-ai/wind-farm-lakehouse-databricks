# Cómo ejecutarlo

## 1. Datos
`data/landing/` ya contiene los archivos. Para regenerarlos (idénticos, semilla fija): `python data/gen_data.py` (los PDF requieren `reportlab`).

## 2. Workspace sin ADLS propio (Free Edition o dev)
```bash
databricks bundle deploy -t dev
databricks bundle run    -t dev wind_lakehouse_orchestrator   # encadena las 10 etapas (requiere los archivos ya depositados, ver abajo)
```
Los archivos deben estar depositados antes de lanzar el orquestador. Primero se ejecuta el notebook `00_setup_catalog` (crea catálogo, esquemas y Volume `windlh_dev.landing.raw`), luego se suben `data/landing/*` (UI o `databricks fs cp -r`) y por último se lanza el orquestador.

## 3. Con ADLS Gen2 (despliegue de referencia)
1. Un contenedor `windlh` en la cuenta de almacenamiento y una *external location* de Unity Catalog sobre él.
2. Variables del bundle:
   ```bash
   databricks bundle deploy -t prod \
     --var="managed_location=abfss://windlh@<cuenta>.dfs.core.windows.net/managed" \
     --var="landing_url=abfss://windlh@<cuenta>.dfs.core.windows.net/landing" \
     --var="alert_email=<correo que recibe el aviso si el orquestador falla>"
   ```
3. Depositar los archivos en `landing/` (con ADF: `infra/desplegar_adf.sh`) y ejecutar `databricks bundle run -t prod wind_lakehouse_orchestrator`.

## 4. Verificar
- Las 83 comprobaciones están en `qa/evidencia/comparacion.txt`; si cambian los datos o las reglas, se regeneran con `python qa/oraculo.py > qa/esperado.json` y `python tools/sincronizar_validacion.py`.
- `99_reset_demo` deja las tablas en blanco para repetir.

## 5. Ejecutar una sola etapa
Cada etapa es un job: `wind_ingesta_inicial`, `wind_documentos_ia`, `wind_gold`, `wind_calidad` y `wind_validacion` (ambos con parámetro `fase`: `tras_initial` o `tras_incremental`), `wind_ingesta_incremental` y `wind_pronostico`. Por ejemplo, reentrenar solo el modelo: `databricks bundle run -t prod wind_pronostico`.

## 6. Pruebas locales
```bash
pip install numpy pandas reportlab pytest pyyaml
pytest -q
```
