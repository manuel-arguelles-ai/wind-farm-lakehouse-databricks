# Calidad de datos

Este documento explica cómo se controla la calidad en el proyecto, qué herramientas existen para hacerlo y por qué se eligió cada una.

## Las capas del proyecto

De la más preventiva a la más descriptiva:

| Capa | Dónde vive | Qué hace | Qué pasa si falla |
|---|---|---|---|
| **Reglas de limpieza** | `02_silver_scada.py` | Ocho reglas explícitas: duplicados, ids desconocidos, fechas ilegibles, potencia nula o imposible, viento centinela, sensor congelado. | Lo inválido va a `silver.scada_quarantine` con su motivo; nada se pierde en silencio. |
| **Contratos de datos** | `contracts/*.yaml` | Cada tabla declara columnas, tipos, obligatoriedad, rangos, valores permitidos, llave primaria, referencias y reglas propias, con propietario, consumidores y SLA. | Cambiar un contrato es un cambio de código, con revisión. |
| **Constraints de Delta** | `08_calidad.py` | Deriva `NOT NULL` y `CHECK` del contrato y los aplica en las tablas de Silver. | El motor **rechaza** la escritura aunque el código de limpieza tenga un error. |
| **Evaluación del contrato** | `08_calidad.py` → `gold.dq_resultados` | Cuenta, regla por regla, las filas que violan el contrato en Silver y Gold. | El job falla si una regla de severidad `error` no se cumple. |
| **Perfilamiento y deriva** | `08_calidad.py` → `gold.perfil_*` | Estadísticas por columna del lote crudo; compara el lote incremental con el inicial. | Informa (alerta), no detiene: una deriva es una pregunta, no un error. |
| **Validación contra un oráculo** | `qa/oraculo.py` + `98_validacion.py` | Recalcula las cifras de control con pandas, sin compartir código con los notebooks. | El job falla si una cifra difiere. |
| **Pruebas en el CI** | `tests/` | Los contratos son válidos y los cumple lo que produce el oráculo; un dato corrupto **sí** los viola. | El CI falla antes de desplegar. |

## Contratos de datos

Los contratos usan un subconjunto del [Open Data Contract Standard](https://github.com/bitol-io/open-data-contract-standard) (ODCS v3), en YAML. Un fragmento:

```yaml
table: silver.scada
primary_key: [turbine_id, ts_utc]
enforce_delta_constraints: true
columns:
  - {name: power_kw, type: double, required: true, min: 0, max: 3450}
  - {name: status,   type: string, required: true, allowed: [RUN, STOP, CURT, MAINT]}
  - {name: turbine_id, type: string, required: true, references: silver.turbines.turbine_id}
rules:
  - name: viento_faltante_implica_nulo
    sql: "NOT viento_faltante OR wind_speed IS NULL"
```

Un solo archivo alimenta tres usos: la **evaluación** en Spark (`08_calidad.py`), los **constraints** de Delta y la **prueba offline** del CI (`qa/contratos.py`). Así el contrato no puede divergir del código sin que algo falle.

## Perfilamiento

El perfilamiento se hace sobre el **lote crudo** (`bronze.staging_*`), antes de limpiar, porque es donde se ve la suciedad real. Por columna: nulos, distintos (crudos y normalizados), valores no numéricos, mínimo, máximo, media, desviación y mediana; además, la distribución de valores y de **formatos** (cada dígito se convierte en `9` y cada letra en `A`).

Lo que el perfil encuentra por sí solo en estos datos:
- El **mínimo de `wind_speed` es −9999**: un valor centinela que parece una lectura.
- La columna `status` tiene **9 variantes crudas** (`RUN`, `run`, ` RUN `…) que son 3 valores reales.
- La fecha llega en **3 formatos distintos**.
- En el lote incremental aparece **`STOP`**, un valor de `status` que no existía en el lote inicial. Es la única alerta de deriva: el contrato ya lo permite, pero alguien debería saberlo.

## Alternativas para manejar la calidad

La calidad "hecha a mano" (reglas en el código) es el punto de partida más simple, pero existen herramientas que estandarizan partes de ella:

| Herramienta | Qué es | Ventaja | Costo |
|---|---|---|---|
| **Constraints de Delta** (`NOT NULL`, `CHECK`) | Reglas que el motor aplica en cada escritura. | Imposible de saltarse; sin dependencias. | Solo reglas por fila; falla toda la escritura. |
| **Expectations de Lakeflow** (Spark Declarative Pipelines) | `EXPECT … ON VIOLATION DROP ROW / FAIL UPDATE` dentro del pipeline. | Integrado: métricas de calidad en la interfaz y en el *event log*. | Exige que el pipeline sea declarativo (otro modelo de ejecución). |
| **Great Expectations** (GX Core) | Biblioteca de Python con un catálogo grande de *expectations* (`expect_column_values_to_be_between`…), agrupadas en suites, con validaciones y *Data Docs* (informe HTML). | Vocabulario común, muy conocido; funciona sobre Spark y pandas; informe legible. | Una dependencia más, configuración propia (contexto, fuentes, checkpoints) y otro formato de reglas que mantener junto al contrato. |
| **DQX** (Databricks Labs) | Biblioteca para PySpark con reglas en YAML o código, **perfilador que sugiere reglas** y separación automática de filas buenas y en cuarentena. | Hecha para Databricks; cubre perfilamiento y cuarentena. | Proyecto de laboratorio, no producto soportado. |
| **Soda Core** | Reglas en YAML (SodaCL) ejecutadas contra la tabla. | Sintaxis simple, legible por analistas. | Otra herramienta y otro lenguaje de reglas. |
| **Deequ / PyDeequ** | Biblioteca de Amazon sobre Spark: métricas, restricciones y detección de anomalías. | Eficiente a gran escala, nativa de Spark. | Se programa en Scala/Java o con un envoltorio de Python; menos cómoda que las alternativas nuevas. |
| **Data Quality Monitoring** (antes Lakehouse Monitoring) | Servicio de Databricks que perfila tablas de Unity Catalog y detecta deriva y anomalías de frescura y completitud. | Cero código para el perfil continuo. | Es del servicio: no define reglas de negocio por sí solo. |

### Cómo elegir

- **Reglas que no deben violarse nunca** → constraints de Delta o expectations con `FAIL`.
- **Reglas que deben contarse y revisarse** → una evaluación como la de `08_calidad.py` o una suite de GX, con resultados en una tabla.
- **Qué hay en los datos y cómo cambia** → perfilamiento (DQX, Lakehouse Monitoring o, como aquí, un perfil propio).

### Por qué este proyecto no usa Great Expectations

Great Expectations es una elección razonable, y en un equipo que ya lo usa convendría seguir con él. Aquí se prefirió una evaluación propia y pequeña por tres razones:
1. **Una sola fuente de verdad.** El contrato en YAML ya describe cada tabla; añadir GX significaría mantener además las suites, o generarlas desde el contrato.
2. **Las pruebas offline.** El mismo contrato se evalúa en pandas en el CI, sin Spark y sin una dependencia pesada.
3. **Tamaño.** La evaluación cabe en un notebook y su resultado es una tabla Delta que cualquiera puede consultar.

Si el volumen de reglas crece, el camino natural es generar las *expectations* de GX (o las reglas de DQX) **desde** los contratos, en lugar de escribirlas aparte.

## Hallazgos durante la implementación

- **Delta cuenta un `CHECK` que da `NULL` como violación.** Con `CHECK (wind_speed >= 0)`, las 456 filas con viento faltante (que son `NULL` por diseño) violaban el constraint. Las columnas opcionales necesitan `col IS NULL OR col >= 0`. El contrato distingue `required: true` y el generador de constraints aplica la forma correcta.
- **Un constraint que no se prueba no sirve.** La validación inserta una potencia negativa y exige que Delta la rechace por el constraint (no por otro error) y que no deje filas.
