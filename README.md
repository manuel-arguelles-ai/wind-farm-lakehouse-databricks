# Wind Farm Lakehouse en Azure Databricks

[![CI](https://github.com/manuel-arguelles-ai/wind-farm-lakehouse-databricks/actions/workflows/ci.yml/badge.svg)](https://github.com/manuel-arguelles-ai/wind-farm-lakehouse-databricks/actions/workflows/ci.yml)

🇪🇸 **Español** · 🇺🇸 [English](README.en.md)

Un proyecto de datos de punta a punta para un parque eólico: ingiere telemetría SCADA con errores reales de captura, la limpia con reglas explícitas, **extrae con IA generativa las paradas de informes PDF de mantenimiento**, las concilia contra el SCADA, calcula KPIs con una dimensión geoespacial y **pronostica la potencia a 24 horas** con un modelo que se compara contra una línea base. Todo corre en un job, se despliega como código y cada cifra se verifica contra un cálculo independiente.

| | |
|---|---|
| **Resultado** | 58.484 lecturas crudas → 56.773 en Silver · 828 a cuarentena con motivo · 89.054 MWh · factor de capacidad 45,5 % · 26 de 26 paradas conciliadas entre informe y SCADA · **83 de 83 comprobaciones dentro del job** |
| **IA generativa** | 26 informes PDF → 7 campos cada uno: **26/26 aciertos en los 7 campos** contra la verdad del generador ([evidencia](qa/evidencia/extraccion_ia.txt)) |
| **Pronóstico 24 h** | MAE 336 kW contra 725 kW de la persistencia (**54 % mejor**) y 399 kW de un modelo físico NWP + curva teórica (**16 % mejor**), con intervalos de confianza del 95 % y 4 ventanas de origen móvil que el modelo nunca vio; error normalizado (nMAE) de 9,7 % de la capacidad instalada |
| **Stack** | Azure Databricks · Unity Catalog · Delta Lake · Auto Loader · PySpark · Spark SQL · `ai_parse_document` · `ai_query` · H3 / ST geoespacial · scikit-learn · MLflow · Lakeflow Jobs · Asset Bundles · ADLS Gen2 · Azure Data Factory · GitHub Actions · Azure DevOps |
| **Ejecución** | Unos 12 minutos de principio a fin en serverless, disparado por Azure Data Factory: un job orquestador y siete jobs por etapa ([714 s en la última ejecución](qa/evidencia/ejecucion_job.json)) |
| **Datos** | **Sintéticos y reproducibles** (semilla fija): 20 aerogeneradores, 58.484 lecturas horarias, 26 PDF. El parque «Pampa Alta» es ficticio |

![Energía y disponibilidad diarias](docs/img/energia-diaria.png)

**Para verlo sin ejecutar nada:** las [83 comprobaciones](qa/evidencia/comparacion.txt), el [registro de la ejecución](qa/evidencia/ejecucion_job.json) con la duración de cada tarea, la [corrida de ADF](qa/evidencia/adf_ejecucion.json), la [extracción con IA](qa/evidencia/extraccion_ia.txt) y la tabla de [qué pasa con cada dato malo](#qué-pasa-con-cada-dato-malo).

## Contenido

[El problema](#el-problema) · [Arquitectura](#arquitectura) · [El pipeline](#el-pipeline-capa-por-capa) · [IA generativa sobre documentos](#ia-generativa-sobre-documentos) · [Geoespacial](#geoespacial) · [Pronóstico](#pronóstico-de-potencia-a-24-horas) · [Calidad de datos](#calidad-de-datos) · [Verificación](#verificación) · [Infraestructura](#infraestructura-aprovisionada) · [Evidencia en la interfaz](#evidencia-en-la-interfaz) · [Orquestación y CI/CD](#orquestación-y-cicd) · [Cómo ejecutarlo](#cómo-ejecutarlo) · [Limitaciones](#limitaciones-y-siguientes-pasos)

## El problema

Un parque de 20 turbinas (GW-3450, 3,45 MW cada una) entrega cada hora una lectura por turbina desde su SCADA, un pronóstico numérico del viento (NWP) del sitio y, cuando algo se detiene, un **informe de mantenimiento en PDF** escrito a mano. El negocio quiere saber cuánta energía se generó, qué tan disponible estuvo el parque, qué se rompió y cuánto producirá mañana. Los archivos llegan así:

| Fuente | Filas | Qué trae mal |
|---|---:|---|
| `scada_initial` (1-ene → 15-abr) | 51.156 | 756 filas duplicadas, la fecha en **3 formatos** (`2026-01-01 05:00:00`, `01/02/2026 05:00`, `202601010500`), viento `-9999` como centinela, potencia vacía o imposible (< −50 kW), turbina inexistente (`WTG-99`), estado con espacios y minúsculas, un sensor que repite la misma potencia 14 horas |
| `scada_incremental` (16 → 30-abr) | 7.328 | Lo mismo, más **20 correcciones** de potencia sobre lecturas ya cargadas |
| `turbines` | 20 | Maestro con coordenadas, altura de buje y fila respecto a la costa |
| `nwp` | 2.880 | Pronóstico horario del viento del sitio (con error propio) |
| `reports/*.pdf` | 26 | Texto libre en español: fecha en 2 estilos, el componente con sinónimos («la caja de engranajes» = «el multiplicador») |

## Arquitectura

```mermaid
flowchart LR
    SRC["Sistema fuente<br/>(HTTP)"] --> ADF["Azure Data Factory<br/>Copy + Databricks Job"]
    ADF --> L[("ADLS Gen2<br/>Volume externo landing")]
    L -- "Auto Loader" --> B[("Bronze<br/>lo que llegó")]
    L -- "PDF" --> AI["ai_parse_document<br/>+ ai_query"]
    B -- "reglas + MERGE" --> S[("Silver<br/>lo confiable")]
    AI --> S
    S --> G[("Gold<br/>hechos, KPIs, geo")]
    G --> ML["Pronóstico 24 h<br/>MLflow + UC"]
    G --> V{"98 · validación<br/>vs. oráculo"}
```

**Componentes desplegados** (diagrama editable en draw.io: [`docs/arquitectura/arquitectura.drawio`](docs/arquitectura/arquitectura.drawio)):

![Arquitectura de componentes](docs/img/arquitectura.png)

Una sola jerarquía en Unity Catalog (`windlh`): `landing` (Volume externo sobre ADLS), `bronze`, `silver`, `gold` y `ml` (modelo registrado `windlh.ml.power_forecast_24h`).

## El pipeline, capa por capa

| # | Notebook | Qué hace |
|---|---|---|
| 00 | `00_setup_catalog` | Catálogo, esquemas y Volumes (externo si se informa `landing_url`) |
| 01 | `01_bronze_load` | Auto Loader por fuente y modo; todo como texto, con archivo de origen y marca de lectura |
| 02 | `02_silver_scada` | 7 reglas, cuarentena con motivo y `MERGE` por `(turbine_id, ts_utc)` |
| 03 | `03_silver_turbines_nwp` | Maestro tipado y NWP con `MERGE` por hora |
| 04 | `04_docs_ai_extraction` | PDF → texto → 7 campos estructurados con esquema JSON obligatorio |
| 05 | `05_gold_geo` | Celda H3, vecino más cercano, distancia al centroide, GeoJSON |
| 06 | `06_gold_fact_power` | Hechos horarios, sensor congelado, KPIs diarios y conciliación informe ↔ SCADA |
| 07 | `07_ml_forecast` | Modelo de potencia a 24 h, backtest y registro en MLflow / Unity Catalog |
| 98 | `98_validacion` | Compara todo con el oráculo y mide la IA y el pronóstico; el job falla si algo no cuadra |
| 99 | `99_reset_demo` | Borra tablas y *checkpoints* para repetir el demo |

### Qué pasa con cada dato malo

| Regla | Qué se hace | Filas (inicial + incremental) |
|---|---|---:|
| Duplicado exacto de la fila cruda | Se elimina | 756 + 108 |
| `turbine_id` fuera del maestro | Cuarentena `turbina_desconocida` | 272 + 34 |
| Fecha ilegible en los 3 formatos | Cuarentena `fecha_invalida` | 0 |
| Potencia vacía | Cuarentena `potencia_nula` | 209 + 33 |
| Potencia < −50 kW | Cuarentena `potencia_imposible` | 250 + 30 |
| −50 ≤ potencia < 0 | Se corrige a 0 (autoconsumo en parada) | — |
| Viento = −9999 | `NULL` y marca `viento_faltante`; la fila se conserva | 456 |
| ≥ 6 horas con la misma potencia (0 < P < 99 % nominal) | Marca `sensor_congelado`; se excluye de la energía | 14 |

El 99 % de la potencia nominal se excluye a propósito: una turbina a plena carga repite 3.450 kW muchas horas seguidas y eso es normal.

### Carga incremental que no duplica

El lote de abril entra con `MERGE`: **7.104 insertadas y 19 actualizadas** (de las 20 correcciones, una cayó en cuarentena por su propio defecto). La condición `WHEN MATCHED AND <algo cambió>` hace que una segunda pasada del mismo lote registre **0 insertadas y 0 actualizadas**; el job ejecuta esa segunda pasada y el [registro de cargas](notebooks/utilities.py) lo comprueba.

## IA generativa sobre documentos

Los informes son PDF de texto libre. Dos pasos en SQL sobre el Volume:

1. `ai_parse_document` convierte cada PDF en texto.
2. `ai_query` con un modelo de código abierto servido por Databricks (`databricks-meta-llama-3-3-70b-instruct`) extrae `turbine_id`, fecha, hora, componente, severidad, horas de parada y si requirió repuesto, con **esquema JSON estricto** y la instrucción de devolver `null` antes que inventar.

La calidad se mide, no se asume: el generador conoce la verdad de cada parada y el notebook 98 exige ≥ 90 % de acierto por campo. En la ejecución registrada fueron **26/26 en los siete campos**. Después se **concilia** cada parada contra el SCADA: las horas que el informe dice que la turbina estuvo detenida deben coincidir (±2 h) con las horas `MAINT` del SCADA. Concilian 26 de 26.

> Qué demuestra y qué no: los informes son sintéticos y plantillados, con variación de redacción pero más limpios que un escaneo real. 26/26 prueba que el método y la verificación funcionan; no promete esa cifra sobre PDF reales con ruido de OCR.

## Geoespacial

`05_gold_geo` usa las funciones nativas de Databricks SQL: `h3_longlatash3string` (celda H3 resolución 8), `st_distancesphere` (vecino más cercano y distancia al centroide) y exporta un GeoJSON a `gold.exports` que se dibuja en cualquier visor GIS. El mapa muestra el efecto de estela que el generador introduce: las filas del norte reciben menos viento y rinden menos.

![Factor de capacidad por turbina](docs/img/mapa-turbinas.png)

## Pronóstico de potencia a 24 horas

Predice la potencia de cada turbina 24 h adelante con `HistGradientBoostingRegressor` a partir de lo que se sabe al pronosticar: el NWP de la hora objetivo (con su cuadrado y cubo, porque la curva de potencia es cúbica), la hora del día, la potencia 24 y 48 h antes, el promedio del día anterior y la fila de la turbina.

- **Validación de origen móvil (*rolling-origin*):** 4 ventanas consecutivas de 7 días (2 al 30 de abril). Para cada ventana se reentrena con todo lo anterior y se evalúa en esos 7 días, sin mezclar pasado y futuro. Así se ve si el resultado depende de una semana favorable.
- **Tres métodos, mismas horas:** el modelo se compara con **persistencia** (la potencia de ayer a la misma hora; no usa el pronóstico de viento, por lo que es una referencia débil) y con un **modelo físico** (el NWP pasado por la curva de potencia teórica del aerogenerador; es la referencia que un modelo de ML debe superar para justificarse). Las tres se evalúan sobre las mismas 12.909 horas-turbina (las que tienen la potencia de ayer); el modelo además pronostica otras 198 en las que la persistencia no puede.
- **Incertidumbre:** las horas de un mismo día no son independientes, así que los intervalos de confianza del 95 % se calculan con *bootstrap por bloques de días* (2.000 remuestreos de los 28 días), no con horas sueltas.
- **Datos faltantes:** una lectura en cuarentena deja un hueco en los rezagos. El modelo admite valores nulos de forma nativa y el promedio del día anterior exige solo 12 de 24 horas, así que esas horas se pronostican igual. Solo se excluyen las de sensor congelado o viento faltante.
- Métricas, parámetros y el modelo quedan en MLflow y en Unity Catalog (`windlh.ml.power_forecast_24h`). El job de validación falla si alguna de las condiciones de la tabla siguiente deja de cumplirse.

### Métricas

En una serie de tiempo con objetivo continuo no aplican accuracy ni recall (son de clasificación). Se usan métricas de regresión, acumuladas en las 4 ventanas:

| Métrica | Qué mide | Modelo ML | Físico | Persistencia |
|---|---|---:|---:|---:|
| **MAE** (kW) | Error absoluto medio, en las unidades del problema | **335,8** | 399,1 | 724,7 |
| IC 95 % del MAE | Incertidumbre por *bootstrap* de días | 310,7 – 364,1 | 369,5 – 431,1 | 629,5 – 829,3 |
| **RMSE** (kW) | Raíz del error cuadrático medio; castiga más los errores grandes | **457,3** | 556,8 | 942,6 |
| **nMAE** (% de la capacidad) | MAE ÷ 3.450 kW; comparable entre parques de distinto tamaño | **9,73 %** | 11,57 % | 21,01 % |
| **nRMSE** (% de la capacidad) | RMSE ÷ 3.450 kW | **13,25 %** | 16,14 % | 27,32 % |
| **Sesgo** (kW) | Error medio con signo; positivo = sobrestima | +14,9 | +214,3 | +16,1 |

**Mejora del modelo (MAE, diferencia con su IC 95 %):**

| Frente a | Diferencia de MAE | IC 95 % | Mejora relativa (MAE / RMSE) |
|---|---:|---:|---:|
| Persistencia | −388,9 kW | −480,3 a −306,0 | 53,7 % / 51,5 % |
| Modelo físico | −63,3 kW | −88,5 a −36,3 | 15,9 % / 17,9 % |

Ambos intervalos quedan enteramente por debajo de 0: la ventaja es estadísticamente distinguible. Por ventana, el modelo gana al físico en las cuatro (mejora de MAE: 18,0 %, 24,9 %, 8,8 % y 10,7 %), de modo que el resultado no depende de una sola semana.

**Cómo interpretar los resultados:**
- El modelo físico no está calibrado: ignora la estela entre filas de turbinas y sobrestima en promedio 214 kW. Parte de la ventaja del ML proviene de haber aprendido ese sesgo. Una línea base física corregida por turbina sería una comparación más exigente.
- Los datos son sintéticos y el NWP es el viento real más ruido aleatorio. Los errores de un NWP real están correlacionados y sesgados, así que el 9,7 % no se traslada a un parque real.
- Con 28 días de prueba, el intervalo de confianza es amplio frente a la diferencia entre ML y físico; es un resultado sólido para una demostración, no una garantía operativa.

No se usa MAPE: con potencia cercana a 0 se vuelve inestable. Los resultados quedan en las tablas `gold.forecast_metrics`, `gold.forecast_comparacion`, `gold.forecast_metrics_ventanas`, `gold.forecast_metrics_por_hora` y `gold.forecast_backtest` (real y los tres pronósticos por hora y turbina).

![Pronóstico contra real](docs/img/pronostico.png)

![MAE con intervalo de confianza y por ventana](docs/img/metricas-ic-ventanas.png)

![MAE por hora del día](docs/img/mae-por-hora.png)

## Infraestructura aprovisionada

Además del código, el proyecto necesita infraestructura propia. Estas capturas del portal de Azure muestran lo que existe en la suscripción (los recursos de este proyecto están resaltados; el resto del grupo pertenece a otros ejercicios del mismo curso).

**Grupo de recursos.** Cuatro piezas sostienen la solución: el workspace de Azure Databricks, la cuenta de almacenamiento ADLS Gen2, Azure Data Factory y el conector de acceso de Databricks, que es la identidad con la que Unity Catalog lee y escribe en el almacenamiento.

![Grupo de recursos](docs/img/infra-01-grupo-recursos.png)

**Workspace de Databricks.** Plan Premium (requerido por Unity Catalog), en `Central US`. Se usa cómputo *serverless*: no hay red virtual propia ni NAT gateway.

![Workspace de Databricks](docs/img/infra-06-workspace-databricks.png)

**ADLS Gen2.** Un contenedor propio, `windlh`, con dos carpetas: `landing` (archivos que llegan, más los *checkpoints* de Auto Loader) y `managed` (tablas Delta de Unity Catalog).

![Contenedor ADLS](docs/img/infra-02-adls-contenedor.png)

![Carpeta landing](docs/img/infra-03-adls-landing.png)

**Permisos (mínimo privilegio).** Solo dos identidades administradas tienen acceso a los datos, y solo sobre este contenedor, con el rol *Storage Blob Data Contributor*: el conector de Databricks (heredado de la cuenta) y la identidad de ADF, asignada directamente al contenedor.

![Control de acceso del contenedor](docs/img/infra-04-iam-contenedor.png)

**Ubicación externa en Unity Catalog.** `ext_windlh` apunta al contenedor `windlh` mediante una credencial de almacenamiento respaldada por el conector de acceso. Así el catálogo `windlh` gobierna los datos sin claves de acceso.

![Ubicación externa](docs/img/infra-05-ubicacion-externa.png)

## Evidencia en la interfaz

Capturas del despliegue real en Azure, recortadas para no mostrar cuentas ni proyectos ajenos. El pipeline es un **job orquestador** que ejecuta siete **jobs por etapa**.

**Orquestador:** las 10 etapas en orden, cada una ejecutando un job hijo.

![Orquestador](docs/img/ui-00-orquestador.png)

**Etapa 1 · ingesta inicial:** catálogo, Bronze con Auto Loader y Silver con reglas y MERGE.

![Ingesta inicial](docs/img/ui-01-ingesta-inicial.png)

**Etapa 2 · documentos con IA:** PDF a texto y a campos estructurados.

![Documentos con IA](docs/img/ui-02-documentos-ia.png)

**Etapa 3 · gold:** dimensión geoespacial, hechos, KPIs y conciliación (se ejecuta dos veces: tras la carga inicial y tras la incremental).

![Gold](docs/img/ui-03-gold.png)

**Etapa 4 · calidad de datos:** constraints de Delta, evaluación de los contratos, perfilamiento y deriva.

![Calidad](docs/img/ui-04-calidad.png)

**Etapa 5 · ingesta incremental:** el lote nuevo con `MERGE` y una segunda pasada que no debe insertar ni actualizar nada.

![Ingesta incremental](docs/img/ui-05-ingesta-incremental.png)

**Etapa 6 · pronóstico:** entrenamiento, backtest y registro del modelo.

![Pronóstico](docs/img/ui-06-pronostico.png)

**Etapa 7 · validación:** compara todo contra el oráculo y hace fallar el job si algo no cuadra.

![Validación](docs/img/ui-07-validacion.png)

**Azure Data Factory:** el pipeline copia en paralelo los archivos al landing y, al terminar, dispara el job orquestador.

![Pipeline pl_wind_ingest](docs/img/ui-adf-pipeline.png)

**Historial de corridas de ADF.** Incluye los intentos fallidos de la puesta en marcha, con sus dos causas de configuración ya resueltas: la CLI de `az` no conserva el tipo de la actividad `DatabricksJob` (por eso el pipeline se despliega por REST) y el service principal de ADF necesita el permiso `workspace-access` en el workspace. La corrida más reciente, tras reiniciar el catálogo, ejecuta el orquestador completo y dura 13 min 50 s.

![Corridas de ADF](docs/img/ui-adf-corridas.png)

**Unity Catalog:** tabla Gold y modelo registrado (tres versiones: una por cada ejecución completa del pipeline).

![Tabla gold.fact_power_hourly](docs/img/ui-catalogo.png)
![Modelo power_forecast_24h](docs/img/ui-modelo.png)

## Calidad de datos

La calidad se controla en capas, de la más preventiva a la más descriptiva (detalle y comparativa de herramientas, incluida Great Expectations, en [`docs/CALIDAD.md`](docs/CALIDAD.md)):

| Capa | Qué hace | Si falla |
|---|---|---|
| **Reglas de limpieza** | Ocho reglas explícitas en Silver. | Lo inválido va a cuarentena con su motivo. |
| **Contratos de datos** ([`contracts/`](contracts)) | Cada tabla declara columnas, tipos, rangos, valores permitidos, llave, referencias y reglas (subconjunto de ODCS v3). | Un cambio de contrato es un cambio de código. |
| **Constraints de Delta** | `NOT NULL` y `CHECK` derivados del contrato: 19 activos en Silver. | El motor **rechaza** la escritura inválida. |
| **Evaluación del contrato** | 78 reglas, fila por fila, en Silver y Gold → `gold.dq_resultados`. | El job falla. |
| **Perfilamiento y deriva** | Estadísticas del lote crudo y comparación entre lotes → `gold.perfil_*`. | Alerta; no detiene. |

![Calidad: contratos y perfilamiento](docs/img/calidad-resumen.png)

**Idempotencia.** El `MERGE` condicional hace que reprocesar un lote inserte 0 y actualice 0 filas (comprobado en la segunda pasada). Auto Loader recuerda los archivos ya cargados, la cuarentena reemplaza los resultados de su modo y los resultados de calidad reemplazan los de su fase, de modo que repetir cualquier paso no duplica nada.

**Lo que el perfil encuentra por sí solo:** un mínimo de `wind_speed` de −9999 (centinela), nueve variantes de `status` que son tres valores reales, tres formatos de fecha y, en el lote incremental, un valor nuevo (`STOP`) que no existía en el inicial: la única alerta de deriva. Además, la validación inserta una potencia negativa y exige que Delta la rechace por el constraint.

## Verificación

`qa/oraculo.py` recalcula las cifras de control **solo con pandas, leyendo los CSV crudos**, sin compartir código con los notebooks. El notebook `98_validacion` compara 83 cifras (32 tras la carga inicial, 51 tras la incremental) y falla el job si una difiere: conteos por regla, filas por capa, MERGE insertadas/actualizadas, energía, factor de capacidad, disponibilidad, horas de mantenimiento, conciliación, calidad de la IA y calidad de los datos (contratos, constraints, perfilamiento, deriva) y del pronóstico (frente a persistencia y a un modelo físico, con intervalos de confianza).

Además, CI comprueba en cada cambio que:

- los datos se regeneran idénticos con la semilla fija (`pytest`);
- el oráculo reproduce `qa/esperado.json` y que `notebooks/esperado.py` está sincronizado con él;
- los notebooks son Python válido y el bundle es coherente (`tests/test_bundle.py`);
- los contratos de datos son válidos, los cumple lo que produce el oráculo y un dato corrupto **sí** los viola (`tests/test_contratos.py`).

## Orquestación y CI/CD

- **Un job por etapa y un orquestador** ([`databricks.yml`](databricks.yml), Asset Bundle, todo en serverless). Cada etapa es un job independiente que se puede programar, reintentar y asignar permisos por separado; el orquestador los encadena con tareas *Run Job*:

```mermaid
flowchart LR
    A["01 · ingesta inicial"] --> B["02 · documentos con IA"] --> C["03 · gold"] --> Q1["07 · calidad<br/>(tras_initial)"] --> D{"06 · validación<br/>(tras_initial)"}
    D --> E["04 · ingesta incremental<br/>+ segunda pasada idempotente"] --> F["03 · gold"] --> Q2["07 · calidad<br/>(tras_incremental)"] --> G["05 · pronóstico"] --> H{"06 · validación<br/>(tras_incremental)"}
```

  El pronóstico es su propio job porque en producción el entrenamiento tiene una cadencia distinta a la de la ingesta (semanal o mensual frente a horaria o diaria) y no debería repetirse en cada carga de datos. En este demo se encadena al final para que una sola ejecución deje todo verificado.
- **Dos entornos** (`dev`, `prod`): cada uno escribe en su catálogo.
- **GitHub Actions:** [CI](.github/workflows/ci.yml) y [despliegue](.github/workflows/deploy.yml) con service principal (se omite sin secretos).
- **Azure DevOps:** [`azure-pipelines.yml`](azure-pipelines.yml) con el mismo flujo y entorno con aprobación.
- **Azure Data Factory:** [`infra/adf`](infra/adf) define el pipeline `pl_wind_ingest`: copia los archivos del sistema fuente (HTTP) al contenedor ADLS y dispara el job de Databricks con la actividad nativa. La identidad administrada de ADF solo puede escribir en el contenedor `windlh` y ejecutar el job orquestador. [Evidencia de la ejecución](qa/evidencia/adf_ejecucion.json): 31 archivos copiados y el orquestador completo en 11 min 51 s, desde un catálogo vacío. El pipeline se despliega por REST (`infra/desplegar_adf.sh`) porque la CLI de `az` no conoce la actividad `DatabricksJob`.

## Cómo ejecutarlo

Requisitos: workspace de Azure Databricks con Unity Catalog, Databricks CLI ≥ 0.288 y Python 3.12.

```bash
python data/gen_data.py            # (opcional) regeneración de los datos; ya están en data/landing
databricks bundle validate -t dev
databricks bundle deploy   -t dev  # crea los jobs en el workspace
# Subir data/landing/ al Volume (o apuntar landing_url a un ADLS Gen2) y ejecutar:
databricks bundle run -t dev wind_lakehouse_orchestrator
```

Guía paso a paso, con variables para ADLS externo: [docs/EJECUCION.md](docs/EJECUCION.md). Decisiones de diseño: [docs/DISENO.md](docs/DISENO.md).

## Limitaciones y siguientes pasos

- **Datos sintéticos:** la dinámica del viento, la curva de potencia y los informes son simulados. Sirven para demostrar el método y verificarlo, no para afirmar nada sobre un parque real.
- **El pronóstico usa un NWP generado** como verdad más error; en producción vendría de un proveedor meteorológico y habría que evaluar también su sesgo.
- **El hecho Gold se reconstruye completo** en cada corrida (no con `MERGE`) porque detectar un sensor congelado necesita mirar a través de la frontera entre lotes; a 58 mil filas es inmediato, a escala de años convendría hacerlo incremental con ventana de solape.
- **Calidad:** los constraints de Delta solo cubren las tablas de Silver (las de Gold se reconstruyen y se verifican con reglas); las reglas se evalúan con código propio, sin Great Expectations ni expectations de Lakeflow (comparativa en [`docs/CALIDAD.md`](docs/CALIDAD.md)); el perfil informa la deriva del dato, no la del modelo. La alerta por correo del orquestador está configurada pero no se ha disparado, así que no está probada de extremo a extremo.
- **Infraestructura:** se aprovisionó con la CLI de Azure y el portal; no hay plantilla de Bicep ni de Terraform que la reproduzca.
- **Siguientes pasos:** API de consulta del pronóstico (FastAPI sobre un SQL warehouse), monitoreo de deriva del modelo, y Synapse como alternativa de orquestación a ADF.

## Licencia y autoría

MIT. Diseño y código de Manuel Argüelles. Los patrones (medallion con MERGE, extracción documental con RAG, geoespacial, MLOps) siguen los de los retos del catálogo abierto [Data Challenges Hub](https://analizodatos.com/data-challenges-hub/), de donde se eligieron los referentes para este demo.
