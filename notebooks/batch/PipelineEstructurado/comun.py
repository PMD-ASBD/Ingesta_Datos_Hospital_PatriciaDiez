"""Configuración y utilidades compartidas por todos los pipelines."""
import os
from datetime import datetime
from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

# os.environ["PYSPARK_PYTHON"] = "/opt/conda/lib/python3.11"   

# os.environ["PYSPARK_PYTHON"] = "/opt/conda/bin/python3.11"
# os.environ["PYSPARK_DRIVER_PYTHON"] = "/opt/conda/bin/python3.11"

PAQUETES = ",".join([ 
   # "io.delta:delta-spark_2.13:4.0.0",
   # "org.apache.hadoop:hadoop-aws:3.4.0",          # misma versión que el Hadoop de tu Spark
   # "com.amazonaws:aws-java-sdk-bundle:1.12.262",
   # "com.microsoft.sqlserver:mssql-jdbc:12.10.2.jre11",
    
    "io.delta:delta-spark_2.13:4.0.0",                 # Delta Lake 4.0 → Spark 4.0, Scala 2.13
    "org.apache.hadoop:hadoop-aws:3.4.1",              # mismo Hadoop que trae Spark 4.0.1
    "software.amazon.awssdk:bundle:2.24.6",            # SDK v2 que usa hadoop-aws 3.4.x
    "com.microsoft.sqlserver:mssql-jdbc:12.8.1.jre11",
])

# JARs locales del contenedor (/opt/spark/jars)
_JARS_DIR = "/opt/spark/jars"
_JARS_LOCALES = [
    f"{_JARS_DIR}/delta-spark_2.13-4.0.0.jar",
    f"{_JARS_DIR}/delta-storage-4.0.0.jar",
    f"{_JARS_DIR}/antlr4-runtime-4.13.1.jar",
    f"{_JARS_DIR}/hadoop-aws-3.4.0.jar",
    f"{_JARS_DIR}/aws-java-sdk-bundle-2.23.19.jar",
    f"{_JARS_DIR}/mssql-jdbc-12.10.2.jre11.jar",
]
_USAR_JARS_LOCALES = all(os.path.exists(j) for j in _JARS_LOCALES)

_builder = (SparkSession.builder.appName("pipeline_hospital")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")      # necesario en MinIO
    .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem"))

if _USAR_JARS_LOCALES:
    _builder = (_builder
        .config("spark.jars", ",".join(_JARS_LOCALES))
        .config("spark.driver.extraClassPath", ":".join(_JARS_LOCALES)))
else:
    _builder = _builder.config("spark.jars.packages", PAQUETES)

spark = _builder.getOrCreate()


# spark = (SparkSession.builder.appName("pipeline_hospital")
#     .master(os.environ.get("SPARK_MASTER", "local[*]"))
#     .config("spark.driver.host", os.environ.get("SPARK_DRIVER_HOST", "localhost"))
#     .config("spark.driver.bindAddress", "0.0.0.0")
#     .config("spark.jars.packages", PAQUETES)
#     .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
#     .config("spark.sql.catalog.spark_catalog",
#             "org.apache.spark.sql.delta.catalog.DeltaCatalog")
#     .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
#     .config("spark.hadoop.fs.s3a.access.key","minioadmin")
#     .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
#     .config("spark.hadoop.fs.s3a.path.style.access", "true")
#     .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
#     .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
#     .getOrCreate())

# --- Lakehouse en MinIO ----------------------------------------------------
LAGO = f"s3a://{os.environ.get('LAKE_BUCKET', 'hospital')}"

def borrar_lago():
    """Borra todo el contenido del lago."""
# Acceder al FileSystem de Hadoop
    fs = spark._jsc.hadoopConfiguration()
    uri = spark._jvm.java.net.URI(LAGO)
    fs_obj = spark._jvm.org.apache.hadoop.fs.FileSystem.get(uri, spark._jsc.hadoopConfiguration())

    # Listar y eliminar todos los objetos
    for status in fs_obj.listStatus(spark._jvm.org.apache.hadoop.fs.Path(LAGO)):
        fs_obj.delete(status.getPath(), True)  # True = borrado recursivo

def ruta(nombre):
    """'Establece la ruta de una tabla Delta en el lago. Se usa para crear y leer tablas'"""
    """'bronze.sensores_paciente' -> 's3a://hospital/bronze/sensores_paciente'"""
    return f"{LAGO}/{nombre.replace('.', '/')}"


def existe(nombre):
    return DeltaTable.isDeltaTable(spark, ruta(nombre))


def leer(nombre):
    return spark.read.format("delta").load(ruta(nombre))


def delta(nombre):
    """'Devuelve un DeltaTable para una tabla Delta ya creada. Se usa para escribir y actualizar tablas."""
    return DeltaTable.forPath(spark, ruta(nombre))

def crear(nombre, columnas, particion=None, propiedades=None):
    """Crea una tabla Delta en MinIO con un esquema fijo."""
    b = DeltaTable.createIfNotExists(spark).location(ruta(nombre))
    for col, tipo, nulo in columnas:
        b = b.addColumn(col, tipo, nullable=nulo)
    if particion:
        b = b.partitionedBy(particion)
    for clave, valor in (propiedades or {}).items():
        b = b.property(clave, valor)
    b.execute()
    print(f"OK  {nombre:40s} {ruta(nombre)}")

# --- SQL Server --------------------------------------------------------------
URL = ("jdbc:sqlserver://sqlserver:1433;"
       "databaseName=hospital;encrypt=false;trustServerCertificate=true")
USER = "sa"          # definidas en docker-compose.yml
PWD = "Password1234%"
DRIVER = "com.microsoft.sqlserver.jdbc.SQLServerDriver"

ORIGEN_PACIENTES = "dbo.pacientes"
ORIGEN_SENSORES = "dbo.sensores_paciente"
ORIGEN_SENSOR_READINGS = "dbo.sensor_readings"


def jdbc():
    """Lector JDBC ya configurado contra SQL Server."""
    return (spark.read.format("jdbc")
            .option("url", URL)
            .option("user", USER)
            .option("password", PWD)
            .option("driver", DRIVER)
            .option("sessionInitStatement", "SET TRANSACTION ISOLATION LEVEL SNAPSHOT"))


def escalar(sql):
    """Ejecuta en SQL Server una expresión que devuelve un único valor.
    Le pone el alias 'valor': Spark envuelve la consulta en una subconsulta
    y SQL Server exige que todas sus columnas tengan nombre."""
    expr = sql.strip()
    if expr.upper().startswith("SELECT "):
        expr = expr[7:]
    return (jdbc().option("query", f"SELECT {expr} AS valor")
            .load().first()["valor"])


# --- Linaje y puntos de control ----------------------------------------------
def con_linaje(df, origen, ts):
    """Añade las columnas de linaje. ts es la hora del lote, igual en todas las filas."""
    return (df.withColumn("_ingested_at", F.lit(ts))
              .withColumn("_source_table", F.lit(origen)))


# def leer_punto(control, origen, columna):
#     fila = leer(control).where(F.col("tabla") == origen).first()
#     return fila[columna] if fila else None

def leer_punto(control, origen, columna):
    df = leer(control)
    if columna not in df.columns:          # columna nueva aún no guardada
        return None
    fila = df.where(F.col("tabla") == origen).select(columna).first()
    return fila[0] if fila else None


def guardar_punto(control, origen, columna, tipo, valor):
    """Inserta o actualiza el punto de control de una tabla de origen."""
    fila = (spark.createDataFrame([(origen, valor)], f"tabla STRING, {columna} {tipo}")
            .withColumn("updated_at", F.current_timestamp()))
    (delta(control).alias("c")
        .merge(fila.alias("n"), "c.tabla = n.tabla")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll()
        .execute())


def leer_sensores_nuevos(destino, inicio=datetime(2025, 1, 1)):
    """Lecturas de sensores_paciente posteriores a la última reading_ts de destino."""
    desde = leer(destino).agg(F.max("reading_ts")).first()[0] if existe(destino) else None
    desde = desde or inicio
    hasta = datetime.now()
    fmt = "%Y-%m-%d %H:%M:%S"
    return (jdbc().option("dbtable", ORIGEN_SENSORES)
            .option("partitionColumn", "reading_ts")
            .option("lowerBound", desde.strftime(fmt))
            .option("upperBound", hasta.strftime(fmt))
            .option("numPartitions", 8).option("fetchsize", 10000)
            .load()
            .where((F.col("reading_ts") > F.lit(desde)) &
                   (F.col("reading_ts") <= F.lit(hasta))))