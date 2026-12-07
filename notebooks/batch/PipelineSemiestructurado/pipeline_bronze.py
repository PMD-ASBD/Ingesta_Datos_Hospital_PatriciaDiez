"""Ingesta batch de CSV de presión arterial y frecuencia respiratoria en el
Delta Lake «hospital» de MinIO (capa bronze).

Origen:   s3a://spark/presion_frecuencia/*.csv
Destino:  s3a://hospital/bronze/presion_frecuencia        (datos)
          s3a://hospital/_control/ingestas                 (ficheros ingeridos)
          s3a://hospital/_control/esquemas                 (registro de esquemas)

Garantías
---------
* Esquema explícito y versionado: el CSV se lee con un StructType declarado en
  ESQUEMAS_ORIGEN (nunca con inferSchema). La cabecera del fichero se valida
  contra él. Cada versión se guarda en _control/esquemas con su hash; si alguien
  cambia un esquema sin subir la versión, el pipeline se para. La versión activa
  queda en la propiedad de tabla «hospital.esquema_version» y en cada fila.
* Idempotencia: cada fila lleva un _registro_id determinista (SHA-256 de fichero
  de origen + contenido) y se inserta con MERGE (solo las no existentes). Además
  se saltan los ficheros ya registrados en _control/ingestas (misma ruta y misma
  fecha de modificación). Relanzar el pipeline, o reanudarlo tras un fallo a
  mitad, no duplica nada.
* Linaje: cada fila guarda fichero de origen, fecha de modificación y tamaño del
  fichero, id y fecha de la ejecución, versión de esquema y nombre del pipeline.
  Cada commit Delta lleva esos datos en userMetadata (visible en DESCRIBE
  HISTORY) y _control/ingestas enlaza cada fichero con la versión de la tabla
  bronze que lo incorporó.

Las filas con valores anómalos (presión negativa, diastólica >= sistólica...) se
guardan tal cual: bronze conserva el dato en bruto y es la capa silver la que
los descarta. Las filas que no se pueden parsear se guardan con el texto
original en _registro_corrupto.
"""
import hashlib
import json
import os
import uuid
from datetime import datetime, timezone

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# --------------------------------------------------------------------------- #
# Configuración
# --------------------------------------------------------------------------- #
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "localhost:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin123")
# Delta Lake open source (sin Databricks) sobre Spark 4.0 / Scala 2.13.
PAQUETES = ",".join([
    "io.delta:delta-spark_2.13:4.0.0",                 # Delta Lake 4.0 → Spark 4.0, Scala 2.13
    "org.apache.hadoop:hadoop-aws:3.4.1",              # mismo Hadoop que trae Spark 4.0.1
    "software.amazon.awssdk:bundle:2.24.6",            # SDK v2 que usa hadoop-aws 3.4.x
    "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11",
])

PIPELINE = "ingesta_presion_frecuencia"
ORIGEN = "s3a://spark/presion_frecuencia/"
LAGO = "hospital"                                   # bucket del Delta Lake
RUTA_BRONZE = f"s3a://{LAGO}/bronze/presion_frecuencia"
RUTA_INGESTAS = f"s3a://{LAGO}/_control/ingestas"
RUTA_ESQUEMAS = f"s3a://{LAGO}/_control/esquemas"

PROP_VERSION = "hospital.esquema_version"
CONF_USER_METADATA = "spark.databricks.delta.commitInfo.userMetadata"   # Delta OSS
COL_CORRUPTO = "_registro_corrupto"

# --------------------------------------------------------------------------- #
# Esquemas versionados del CSV de origen.
# Para cambiar el esquema NO edites una versión existente: añade la siguiente
# (2, 3...). Solo se admiten cambios aditivos (columnas nuevas al final).
# --------------------------------------------------------------------------- #
ESQUEMAS_ORIGEN = {
    1: StructType([
        StructField("paciente_id", IntegerType(), True),
        StructField("presion_sistolica", IntegerType(), True),
        StructField("presion_diastolica", IntegerType(), True),
        StructField("frecuencia_respiratoria", IntegerType(), True),
        StructField("timestamp", StringType(), True),   # ISO 8601, se tipa abajo
    ]),
}
VERSION_ESQUEMA = max(ESQUEMAS_ORIGEN)
ESQUEMA_ORIGEN = ESQUEMAS_ORIGEN[VERSION_ESQUEMA]

COLUMNAS_LINAJE = StructType([
    StructField("_registro_id", StringType(), False),
    StructField("_archivo_origen", StringType(), False),
    StructField("_archivo_modificado", TimestampType(), False),
    StructField("_archivo_tamano", LongType(), False),
    StructField("_ingesta_id", StringType(), False),
    StructField("_ingesta_ts", TimestampType(), False),
    StructField("_esquema_version", IntegerType(), False),
    StructField("_pipeline", StringType(), False),
])

ESQUEMA_BRONZE = StructType(
    ESQUEMA_ORIGEN.fields
    + [
        StructField("fecha_medicion", TimestampType(), True),
        StructField(COL_CORRUPTO, StringType(), True),
    ]
    + COLUMNAS_LINAJE.fields
)


# --------------------------------------------------------------------------- #
# Utilidades
# --------------------------------------------------------------------------- #
def endpoint_http() -> str:
    return MINIO_ENDPOINT if "://" in MINIO_ENDPOINT else f"http://{MINIO_ENDPOINT}"


def crear_spark() -> SparkSession:
    endpoint = endpoint_http()
    PAQUETES = ",".join([     
        "io.delta:delta-spark_2.13:4.0.0",                 # Delta Lake 4.0 → Spark 4.0, Scala 2.13
        "org.apache.hadoop:hadoop-aws:3.4.1",              # mismo Hadoop que trae Spark 4.0.1
        "software.amazon.awssdk:bundle:2.24.6",            # SDK v2 que usa hadoop-aws 3.4.x
        "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11",
    ])
    return (
        SparkSession.builder.appName("pipeline_hospital")
        .config("spark.jars.packages", PAQUETES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")      # necesario en MinIO
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )


    


def hay_csv_en_origen(spark: SparkSession) -> bool:
    """¿Hay algún .csv en la carpeta de origen? (vía Hadoop FileSystem / S3A)"""
    
    jvm = spark.sparkContext._jvm
    ruta = jvm.org.apache.hadoop.fs.Path(ORIGEN)
    try:
        fs = ruta.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())       
        
        if not fs.exists(ruta):
            return False
        return any(st.isFile() and st.getPath().getName().endswith(".csv")
                   for st in fs.listStatus(ruta))
    except Exception as error:   # noqa: BLE001 - p. ej. el bucket de origen no existe
        print(f"No puedo leer {ORIGEN}: {error}")
        return False


def insertar_nuevos(spark: SparkSession, df: DataFrame, ruta: str, claves: list[str]) -> None:
    """Inserta solo las filas cuya clave no exista (crea la tabla si hace falta)."""
    if not DeltaTable.isDeltaTable(spark, ruta):
        df.write.format("delta").mode("errorifexists").save(ruta)
        return
    condicion = " AND ".join(f"t.`{c}` <=> s.`{c}`" for c in claves)
    (DeltaTable.forPath(spark, ruta).alias("t")
     .merge(df.alias("s"), condicion)
     .whenNotMatchedInsertAll()
     .execute())


# --------------------------------------------------------------------------- #
# Esquema
# --------------------------------------------------------------------------- #
def registrar_esquemas(spark: SparkSession, ahora: datetime) -> None:
    """Guarda todas las versiones declaradas y comprueba que ninguna ha cambiado."""
    filas = [
        (v, e.json(), hashlib.sha256(e.json().encode()).hexdigest(), ahora, PIPELINE)
        for v, e in sorted(ESQUEMAS_ORIGEN.items())
    ]
    declarados = spark.createDataFrame(
        filas,
        "esquema_version INT, esquema_json STRING, esquema_hash STRING, "
        "registrado_ts TIMESTAMP, pipeline STRING",
    )

    if DeltaTable.isDeltaTable(spark, RUTA_ESQUEMAS):
        registrados = spark.read.format("delta").load(RUTA_ESQUEMAS)
        cambiados = (declarados.alias("d")
                     .join(registrados.alias("r"), "esquema_version")
                     .where(F.col("d.esquema_hash") != F.col("r.esquema_hash"))
                     .select("esquema_version").collect())
        if cambiados:
            versiones = ", ".join(str(r.esquema_version) for r in cambiados)
            raise ValueError(
                f"El esquema v{versiones} ya registrado ha cambiado. "
                "Declara una versión nueva en ESQUEMAS_ORIGEN en lugar de editarla."
            )

    insertar_nuevos(spark, declarados, RUTA_ESQUEMAS, ["esquema_version"])


def preparar_bronze(spark: SparkSession) -> bool:
    """Crea la tabla bronze o comprueba su versión. Devuelve True si hay que evolucionarla."""
    if not DeltaTable.isDeltaTable(spark, RUTA_BRONZE):
        (DeltaTable.createIfNotExists(spark)
         .location(RUTA_BRONZE)
         .addColumns(ESQUEMA_BRONZE)
         .comment("Bronze: presión arterial y frecuencia respiratoria (CSV en bruto)")
         .property(PROP_VERSION, str(VERSION_ESQUEMA))
         .property("hospital.pipeline", PIPELINE)
         .property("delta.enableChangeDataFeed", "true")
         .execute())
        print(f"Tabla bronze creada en {RUTA_BRONZE} (esquema v{VERSION_ESQUEMA}).")
        return False

    propiedades = DeltaTable.forPath(spark, RUTA_BRONZE).detail().first()["properties"]
    version_tabla = int(propiedades.get(PROP_VERSION, "0"))
    if version_tabla > VERSION_ESQUEMA:
        raise ValueError(
            f"La tabla bronze está en esquema v{version_tabla} y este código en "
            f"v{VERSION_ESQUEMA}. Actualiza el pipeline antes de ejecutarlo."
        )
    return version_tabla < VERSION_ESQUEMA


# --------------------------------------------------------------------------- #
# Lectura y linaje
# --------------------------------------------------------------------------- #
def leer_pendientes(spark: SparkSession) -> DataFrame:
    """Lee solo los CSV que aún no están en _control/ingestas."""
    esquema_lectura = StructType(
        ESQUEMA_ORIGEN.fields + [StructField(COL_CORRUPTO, StringType(), True)]
    )
    crudo = (
        spark.read.format("csv")
        .schema(esquema_lectura)
        .option("header", True)
        .option("enforceSchema", False)        # valida la cabecera contra el esquema
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", COL_CORRUPTO)
        .option("pathGlobFilter", "*.csv")
        .load(ORIGEN)
        .select(
            "*",
            F.col("_metadata.file_path").alias("_archivo_origen"),
            F.col("_metadata.file_modification_time").alias("_archivo_modificado"),
            F.col("_metadata.file_size").alias("_archivo_tamano"),
        )
    )

    if DeltaTable.isDeltaTable(spark, RUTA_INGESTAS):
        ya_ingeridos = (spark.read.format("delta").load(RUTA_INGESTAS)
                        .select(F.col("archivo").alias("_archivo_origen"),
                                F.col("archivo_modificado").alias("_archivo_modificado")))
        crudo = crudo.join(ya_ingeridos, ["_archivo_origen", "_archivo_modificado"],
                           "left_anti")
    return crudo


def anadir_linaje(df: DataFrame, ingesta_id: str, ahora: datetime) -> DataFrame:
    # Clave determinista: mismo fichero + mismo contenido => mismo id en cada ejecución.
    contenido = [F.coalesce(F.col(f"`{c}`").cast("string"), F.lit("\u2205"))
                 for c in ESQUEMA_ORIGEN.fieldNames() + [COL_CORRUPTO]]
    return (
        # try_: con ANSI (activo por defecto en Spark 4) un valor mal formado
        # da NULL en vez de abortar la ingesta.
        df.withColumn("fecha_medicion", F.try_to_timestamp(F.col("timestamp")))
        .withColumn("_registro_id",
                    F.sha2(F.concat_ws("\u241f", F.col("_archivo_origen"), *contenido), 256))
        .withColumn("_ingesta_id", F.lit(ingesta_id))
        .withColumn("_ingesta_ts", F.lit(ahora.isoformat()).cast("timestamp"))
        .withColumn("_esquema_version", F.lit(VERSION_ESQUEMA))
        .withColumn("_pipeline", F.lit(PIPELINE))
        .dropDuplicates(["_registro_id"])
        .select(*[f"`{c}`" for c in ESQUEMA_BRONZE.fieldNames()])
    )


# --------------------------------------------------------------------------- #
# Pipeline
# --------------------------------------------------------------------------- #
def main() -> None:
    ingesta_id = str(uuid.uuid4())
    ahora = datetime.now(timezone.utc)

    spark = crear_spark()
    print(f"Ingesta {ingesta_id} - Spark {spark.version} - esquema v{VERSION_ESQUEMA}")

    if not hay_csv_en_origen(spark):
        print(f"No hay CSV en {ORIGEN}; nada que ingerir.")
        return
   

    registrar_esquemas(spark, ahora)
    evolucionar = preparar_bronze(spark)

    pendientes = leer_pendientes(spark).cache()   # cache: necesario para leer _registro_corrupto
    if pendientes.isEmpty():
        print("No hay ficheros nuevos; nada que hacer.")
        pendientes.unpersist()
        return

    datos = anadir_linaje(pendientes, ingesta_id, ahora)
    archivos = [r._archivo_origen for r in
                pendientes.select("_archivo_origen").distinct().collect()]

    # Linaje a nivel de commit Delta (DESCRIBE HISTORY -> userMetadata).
    # Ojo: aunque la clave empiece por «spark.databricks», es la configuración de
    # Delta Lake open source; no requiere ni usa Databricks.
    spark.conf.set(CONF_USER_METADATA, json.dumps({
        "pipeline": PIPELINE, "ingesta_id": ingesta_id,
        "esquema_version": VERSION_ESQUEMA, "origen": ORIGEN, "archivos": archivos,
    }))
    try:
        bronze = DeltaTable.forPath(spark, RUTA_BRONZE)
        merge = (bronze.alias("t")
                 .merge(datos.alias("s"), "t._registro_id = s._registro_id")
                 .whenNotMatchedInsertAll())
        if evolucionar:
            merge = merge.withSchemaEvolution()   # añade las columnas nuevas del esquema
        merge.execute()
        commit = bronze.history(1).first()
        if evolucionar:
            spark.sql(f"ALTER TABLE delta.`{RUTA_BRONZE}` "
                      f"SET TBLPROPERTIES ('{PROP_VERSION}' = '{VERSION_ESQUEMA}')")
            print(f"Tabla bronze evolucionada a esquema v{VERSION_ESQUEMA}.")
    finally:
        spark.conf.unset(CONF_USER_METADATA)

    metricas = commit["operationMetrics"] or {}
    insertadas = metricas.get("numTargetRowsInserted", "?")

    # Registro de ficheros ingeridos (se escribe después de los datos: si el
    # proceso cae entre ambos pasos, la siguiente ejecución relee el fichero y
    # el MERGE no duplica nada).
    ingestas = (
        pendientes.groupBy("_archivo_origen", "_archivo_modificado", "_archivo_tamano")
        .agg(F.count(F.lit(1)).alias("filas"),
             F.count(COL_CORRUPTO).alias("filas_corruptas"))
        .select(
            F.col("_archivo_origen").alias("archivo"),
            F.col("_archivo_modificado").alias("archivo_modificado"),
            F.col("_archivo_tamano").alias("archivo_tamano"),
            "filas", "filas_corruptas",
            F.lit(ingesta_id).alias("ingesta_id"),
            F.lit(ahora.isoformat()).cast("timestamp").alias("ingesta_ts"),
            F.lit(VERSION_ESQUEMA).alias("esquema_version"),
            F.lit(int(commit["version"])).alias("version_bronze"),
            F.lit(PIPELINE).alias("pipeline"),
        )
    )
    insertar_nuevos(spark, ingestas, RUTA_INGESTAS, ["archivo", "archivo_modificado"])
    pendientes.unpersist()

    print(f"{len(archivos)} fichero(s) procesado(s), {insertadas} fila(s) nueva(s) "
          f"en {RUTA_BRONZE} (versión Delta {commit['version']}).")


if __name__ == "__main__":
    main()