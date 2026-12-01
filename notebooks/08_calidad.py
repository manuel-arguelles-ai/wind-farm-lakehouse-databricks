# Databricks notebook source
# MAGIC %md
# MAGIC ## 08 · Calidad de datos — contratos, perfilamiento y deriva
# MAGIC Cuatro capas, de la más preventiva a la más descriptiva:
# MAGIC 1. **Contratos** (`contracts/*.yaml`): cada tabla declara columnas, tipos, obligatoriedad, rangos, valores permitidos, llave primaria, referencias y reglas propias.
# MAGIC 2. **Constraints de Delta** derivados del contrato (`NOT NULL`, `CHECK`) en las tablas de Silver: el motor **rechaza** una escritura que los viole, aunque el código de limpieza falle.
# MAGIC 3. **Evaluación del contrato**: cuenta las filas que violan cada regla, en Silver y en Gold, y guarda el resultado en `gold.dq_resultados`. El job falla si alguna regla de severidad `error` no se cumple.
# MAGIC 4. **Perfilamiento**: estadísticas por columna del lote crudo (`gold.perfil_columnas`), distribución de valores y de formatos (`gold.perfil_categorias`) y, tras el lote incremental, **deriva** contra el lote inicial (`gold.perfil_deriva`). La deriva informa, no detiene el pipeline.
# MAGIC
# MAGIC Parámetro `fase`: `tras_initial` o `tras_incremental`. Es idempotente: repetirlo reemplaza los resultados de su fase y no duplica nada.

# COMMAND ----------
# MAGIC %run ./utilities

# COMMAND ----------
dbutils.widgets.dropdown("fase", "tras_initial", ["tras_initial", "tras_incremental"], "Fase")
fase = dbutils.widgets.get("fase")
import json, yaml
from pathlib import Path
from pyspark.sql import functions as F

def carpeta_contratos() -> Path:
    """`contracts/` está junto a `notebooks/` en el bundle; se resuelve desde la ruta real del notebook."""
    try:
        nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()  # .../notebooks/08_calidad
        p = Path(nb if nb.startswith("/Workspace") else "/Workspace" + nb).parent.parent / "contracts"
        if p.is_dir():
            return p
    except Exception:
        pass
    return Path("../contracts")

CONTRATOS = [yaml.safe_load(f.read_text()) for f in sorted(carpeta_contratos().glob("*.yaml"))]
assert CONTRATOS, "no se encontraron contratos en contracts/"
print(fase, "|", [c["id"] for c in CONTRATOS])

# COMMAND ----------
# MAGIC %md
# MAGIC ### 1 · Constraints de Delta derivados del contrato
# MAGIC Se eliminan y se vuelven a crear en cada ejecución, así el contrato manda y repetir el paso no falla.

# COMMAND ----------
def lit(v):
    return f"'{v}'" if isinstance(v, str) else str(v)

constraints_aplicados = []
for c in [c for c in CONTRATOS if c.get("enforce_delta_constraints")]:
    t = f"{catalog}.{c['table']}"
    for col in c["columns"]:
        n = col["name"]
        if col.get("required"):
            spark.sql(f"ALTER TABLE {t} ALTER COLUMN {n} SET NOT NULL")
        checks = {}
        nulo = "" if col.get("required") else f"{n} IS NULL OR "  # Delta cuenta un CHECK que da NULL como violación: una columna opcional debe permitir NULL
        if "min" in col: checks[f"ck_{n}_min"] = f"{nulo}{n} >= {col['min']}"
        if "max" in col: checks[f"ck_{n}_max"] = f"{nulo}{n} <= {col['max']}"
        if "allowed" in col: checks[f"ck_{n}_permitidos"] = f"{nulo}{n} IN ({', '.join(lit(v) for v in col['allowed'])})"
        for nombre, expr in checks.items():
            spark.sql(f"ALTER TABLE {t} DROP CONSTRAINT IF EXISTS {nombre}")
            spark.sql(f"ALTER TABLE {t} ADD CONSTRAINT {nombre} CHECK ({expr})")
            constraints_aplicados.append((c["table"], nombre, expr))
print(f"{len(constraints_aplicados)} constraints CHECK activos")
for x in constraints_aplicados: print(" ", x)

# COMMAND ----------
# MAGIC %md
# MAGIC ### 2 · Evaluación del contrato
# MAGIC Cada regla se traduce a una consulta que cuenta las filas que la violan. Es el mismo significado que `qa/contratos.py` aplica en el CI sobre los datos del oráculo.

# COMMAND ----------
TIPO_SPARK = {"string": "string", "double": "double", "int": "int", "timestamp": "timestamp", "date": "date", "boolean": "boolean"}
filas = []

def registrar(c, columna, regla, evaluadas, violan):
    filas.append(dict(fase=fase, contrato=c["id"], version=c["version"], tabla=c["table"], columna=columna, regla=regla, severidad="error",
                      filas_evaluadas=int(evaluadas), filas_violan=int(violan), ok=bool(violan == 0)))

for c in CONTRATOS:
    t = f"{catalog}.{c['table']}"
    total = spark.table(t).count()
    esquema = {f.name: f.dataType.simpleString() for f in spark.table(t).schema.fields}
    for col in c["columns"]:
        n = col["name"]
        malo_tipo = int(esquema.get(n) != TIPO_SPARK[col["type"]])
        registrar(c, n, f"tipo_{col['type']}", 1, malo_tipo)
        if n not in esquema:
            continue
        if col.get("required"):
            registrar(c, n, "no_nulo", total, spark.sql(f"SELECT count(*) FROM {t} WHERE {n} IS NULL").first()[0])
        if "min" in col:
            registrar(c, n, f"min_{col['min']}", total, spark.sql(f"SELECT count(*) FROM {t} WHERE {n} < {col['min']}").first()[0])
        if "max" in col:
            registrar(c, n, f"max_{col['max']}", total, spark.sql(f"SELECT count(*) FROM {t} WHERE {n} > {col['max']}").first()[0])
        if "allowed" in col:
            lista = ", ".join(lit(v) for v in col["allowed"])
            registrar(c, n, "valores_permitidos", total, spark.sql(f"SELECT count(*) FROM {t} WHERE {n} IS NOT NULL AND {n} NOT IN ({lista})").first()[0])
        if "references" in col:
            rt, rc = col["references"].rsplit(".", 1)
            v = spark.sql(f"SELECT count(*) FROM (SELECT {n} FROM {t} WHERE {n} IS NOT NULL) a LEFT ANTI JOIN {catalog}.{rt} b ON a.{n} = b.{rc}").first()[0]
            registrar(c, n, f"referencia_{col['references']}", total, v)
    pk = ", ".join(c["primary_key"])
    registrar(c, pk, "llave_primaria_unica", total, total - spark.sql(f"SELECT count(*) FROM (SELECT DISTINCT {pk} FROM {t})").first()[0])
    for r in c.get("rules", []):
        registrar(c, "(tabla)", r["name"], total, spark.sql(f"SELECT count(*) FROM {t} WHERE NOT ({r['sql']})").first()[0])

dq = spark.createDataFrame(filas).withColumn("evaluado_en", F.current_timestamp())
spark.sql(f"""CREATE TABLE IF NOT EXISTS {catalog}.gold.dq_resultados (fase STRING, contrato STRING, version STRING, tabla STRING, columna STRING, regla STRING,
              severidad STRING, filas_evaluadas BIGINT, filas_violan BIGINT, ok BOOLEAN, evaluado_en TIMESTAMP)""")
spark.sql(f"DELETE FROM {catalog}.gold.dq_resultados WHERE fase = '{fase}'")  # repetir la fase reemplaza, no duplica
dq.select("fase", "contrato", "version", "tabla", "columna", "regla", "severidad", "filas_evaluadas", "filas_violan", "ok", "evaluado_en") \
  .write.mode("append").saveAsTable(f"{catalog}.gold.dq_resultados")
resumen = spark.table(f"{catalog}.gold.dq_resultados").filter(f"fase = '{fase}'")
display(resumen.groupBy("contrato").agg(F.count("*").alias("reglas"), F.sum((~F.col("ok")).cast("int")).alias("reglas_con_violaciones"),
                                         F.sum("filas_violan").alias("filas_violan")).orderBy("contrato"))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 3 · Perfilamiento del lote crudo
# MAGIC Se perfila la tabla de paso del lote (`bronze.staging_*`), **antes** de limpiar: es donde se ve la suciedad real. Por columna: nulos, distintos (crudos y normalizados), valores no numéricos, mínimo, máximo, media, desviación y mediana; además, la distribución de valores (categorías) y de **formatos** (cada dígito pasa a `9` y cada letra a `A`).

# COMMAND ----------
PERFIL = {
    "bronze.staging_scada": dict(num=["wind_speed", "wind_dir", "power_kw"], cat=["status"], pat=["ts", "turbine_id"]),
    "bronze.staging_nwp": dict(num=["nwp_wind_speed"], cat=[], pat=["ts"]),
}
cols_rows, cat_rows = [], []
for tabla, cfg in PERFIL.items():
    t = f"{catalog}.{tabla}"
    for col in dict.fromkeys(cfg["num"] + cfg["cat"] + cfg["pat"]):
        num = f"try_cast({col} AS DOUBLE)"
        r = spark.sql(f"""SELECT count(*) n, sum(CASE WHEN {col} IS NULL THEN 1 ELSE 0 END) nulos, count(DISTINCT {col}) distintos_crudos,
                          count(DISTINCT upper(trim({col}))) distintos_normalizados,
                          sum(CASE WHEN {col} IS NOT NULL AND {num} IS NULL THEN 1 ELSE 0 END) no_numerico,
                          min({num}) minimo, max({num}) maximo, avg({num}) media, stddev({num}) desviacion, percentile_approx({num}, 0.5) mediana
                          FROM {t}""").first().asDict()
        if col not in cfg["num"]:  # en una columna de texto la media o el mínimo numérico no significan nada
            r.update(no_numerico=None, minimo=None, maximo=None, media=None, desviacion=None, mediana=None)
        cols_rows.append(dict(fase=fase, tabla=tabla, columna=col, es_numerica=col in cfg["num"], pct_nulos=100.0 * r["nulos"] / r["n"], **r))
    for col in cfg["cat"]:
        for v in spark.sql(f"SELECT upper(trim({col})) valor, count(*) n FROM {t} GROUP BY 1").collect():
            cat_rows.append(dict(fase=fase, tabla=tabla, columna=col, clase="valor", valor=v.valor, n=v.n))
    for col in cfg["pat"]:
        for v in spark.sql(f"SELECT regexp_replace(regexp_replace(cast({col} AS STRING), '[0-9]', '9'), '[A-Za-z]', 'A') valor, count(*) n FROM {t} GROUP BY 1").collect():
            cat_rows.append(dict(fase=fase, tabla=tabla, columna=col, clase="patron", valor=v.valor, n=v.n))

def escribir(nombre, filas_, esquema):
    df = spark.createDataFrame(filas_, esquema)
    spark.sql(f"CREATE TABLE IF NOT EXISTS {catalog}.gold.{nombre} ({esquema})")
    spark.sql(f"DELETE FROM {catalog}.gold.{nombre} WHERE fase = '{fase}'")
    df.write.mode("append").saveAsTable(f"{catalog}.gold.{nombre}")

escribir("perfil_columnas", cols_rows, """fase STRING, tabla STRING, columna STRING, es_numerica BOOLEAN, pct_nulos DOUBLE, n BIGINT, nulos BIGINT, distintos_crudos BIGINT,
         distintos_normalizados BIGINT, no_numerico BIGINT, minimo DOUBLE, maximo DOUBLE, media DOUBLE, desviacion DOUBLE, mediana DOUBLE""")
tot = {}
for r in cat_rows: tot[(r["tabla"], r["columna"], r["clase"])] = tot.get((r["tabla"], r["columna"], r["clase"]), 0) + r["n"]
for r in cat_rows: r["pct"] = 100.0 * r["n"] / tot[(r["tabla"], r["columna"], r["clase"])]
escribir("perfil_categorias", cat_rows, "fase STRING, tabla STRING, columna STRING, clase STRING, valor STRING, n BIGINT, pct DOUBLE")
display(spark.table(f"{catalog}.gold.perfil_columnas").filter(f"fase = '{fase}'").orderBy("tabla", "columna"))
display(spark.table(f"{catalog}.gold.perfil_categorias").filter(f"fase = '{fase}'").orderBy("tabla", "columna", F.desc("n")))

# COMMAND ----------
# MAGIC %md
# MAGIC ### 4 · Deriva entre el lote inicial y el incremental
# MAGIC Umbrales: cambio de nulos > 2 puntos porcentuales, cambio de la media > 0,5 desviaciones del lote inicial, cambio de valores no numéricos > 1 punto, y cualquier valor o formato que **no existía** en el lote inicial.
# MAGIC Una alerta de deriva no es un error: es una pregunta para quien mantiene el contrato (¿el valor nuevo es legítimo? ¿hay que ampliarlo?).

# COMMAND ----------
if fase == "tras_incremental":
    ini = {(r.tabla, r.columna): r for r in spark.table(f"{catalog}.gold.perfil_columnas").filter("fase = 'tras_initial'").collect()}
    inc = {(r.tabla, r.columna): r for r in spark.table(f"{catalog}.gold.perfil_columnas").filter("fase = 'tras_incremental'").collect()}
    deriva = []
    def d(tabla, columna, metrica, vi, vf, umbral, alerta, detalle=""):
        deriva.append(dict(fase=fase, tabla=tabla, columna=columna, metrica=metrica, valor_inicial=None if vi is None else float(vi),
                           valor_incremental=None if vf is None else float(vf), umbral=umbral, alerta=bool(alerta), detalle=detalle))
    for k, a in ini.items():
        b = inc[k]
        dn = abs(b.pct_nulos - a.pct_nulos)
        d(*k, "cambio_pct_nulos_pp", a.pct_nulos, b.pct_nulos, 2.0, dn > 2.0)
        if a.es_numerica:
            sh = abs(b.media - a.media) / a.desviacion if a.desviacion else 0.0
            d(*k, "cambio_media_en_desviaciones", a.media, b.media, 0.5, sh > 0.5)
            dnn = abs(100.0 * b.no_numerico / b.n - 100.0 * a.no_numerico / a.n)
            d(*k, "cambio_pct_no_numerico_pp", 100.0 * a.no_numerico / a.n, 100.0 * b.no_numerico / b.n, 1.0, dnn > 1.0)
    cat = spark.table(f"{catalog}.gold.perfil_categorias")
    vistos = {(r.tabla, r.columna, r.clase, r.valor) for r in cat.filter("fase = 'tras_initial'").collect()}
    for r in cat.filter("fase = 'tras_incremental'").collect():
        if (r.tabla, r.columna, r.clase, r.valor) not in vistos:
            d(r.tabla, r.columna, f"{r.clase}_nuevo", 0, r.n, 0.0, True, f"«{r.valor}» no existía en el lote inicial ({r.n} filas)")
    escribir("perfil_deriva", deriva, "fase STRING, tabla STRING, columna STRING, metrica STRING, valor_inicial DOUBLE, valor_incremental DOUBLE, umbral DOUBLE, alerta BOOLEAN, detalle STRING")
    display(spark.table(f"{catalog}.gold.perfil_deriva").filter("alerta").orderBy("tabla", "columna"))
    print(f"{sum(x['alerta'] for x in deriva)} alertas de deriva de {len(deriva)} métricas evaluadas")

# COMMAND ----------
fallos = [r for r in filas if not r["ok"]]
salida = dict(fase=fase, reglas_evaluadas=len(filas), reglas_con_violaciones=len(fallos), constraints_check=len(constraints_aplicados))
print(salida)
if fallos:
    raise AssertionError(f"{len(fallos)} reglas de contrato con violaciones: {[(f['tabla'], f['columna'], f['regla'], f['filas_violan']) for f in fallos]}")
dbutils.notebook.exit(json.dumps(salida))
