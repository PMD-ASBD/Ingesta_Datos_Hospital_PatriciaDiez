"""Silver: validación, cuarentena y MERGE INTO idempotente de los cambios de cada lote.

Silver solo aplica validación técnica: esquema (nulos y tipos), formato, rangos
físicamente posibles e integridad referencial. Los criterios clínicos (temperatura
anómala, SpO2 anormal) se calculan en Gold.

Columnas (ver pipeline_esquema):
- silver.pacientes:         PACIENTE + LINAJE + _version       + _deleted, _silver_updated_at
- silver.sensores_paciente: SENSOR   + LINAJE + _lsn, _seqval  + _deleted, _silver_updated_at
- cuarentenas: la fila de Bronze completa + _motivo, _quarantined_at

Idempotencia:
- La cuarentena sustituye solo la porción del lote (replaceWhere sobre _ingested_at),
  así que relanzar un lote no duplica filas.
- El MERGE solo aplica un cambio si es más reciente que lo que ya hay en Silver.
  Relanzar un lote no cambia nada y reprocesar uno antiguo no hace retroceder los datos.
- Los borrados son lógicos (_deleted = true) y conservan la versión, de modo que
  reprocesar un alta antigua no resucita una fila ya borrada.
  Los consumidores (Gold, vistas) deben filtrar NOT _deleted.
"""
from pyspark.sql import Window
from comun import *   # F, leer, existe, ruta, delta, crear, PACIENTE, SENSOR
from importlib import import_module
from pipeline_esquema import *  # esquema, reglas, primer_motivo, separar, SEQVAL_CERO

EMAIL_RE = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
EDAD_MIN, EDAD_MAX = 0, 120
# Rango físicamente posible para un cuerpo humano vivo; fuera de él es fallo del sensor.
TEMP_MIN_FISICA, TEMP_MAX_FISICA = 25.0, 45.0
# Rangos físicos para sensor_readings (las anomalías clínicas se tratan en Gold)
PULSE_MIN_FISICO, PULSE_MAX_FISICO = 1, 300
ECG_MIN_FISICO, ECG_MAX_FISICO = -5.0, 5.0
# Gold cuenta las lecturas rechazadas con este motivo: no cambiar el texto sin revisar gold.py
MOTIVO_SPO2_IMPOSIBLE = "spo2 imposible (<= 0 o > 100)"
# LSN y seqval de SQL Server son binary(10); un seqval nulo se trata como el menor posible
SEQVAL_CERO = F.lit(bytearray(10))


# ---------------------------------------------------------------------------
# Reglas de validación
# ---------------------------------------------------------------------------

def reglas_esquema(columnas):
    """Reglas que salen del esquema: columnas obligatorias y tipos convertibles.

    Se le pasa solo el esquema de negocio (PACIENTE, SENSOR): las columnas técnicas
    de Silver (_deleted, _silver_updated_at...) aún no existen en el lote de Bronze.
    """
    reglas = []
    for col, tipo, nulable in columnas:
        if not nulable:
            reglas.append((F.col(col).isNull(), f"{col} obligatorio nulo"))
        reglas.append((F.col(col).isNotNull() & F.expr(f"try_cast({col} AS {tipo})").isNull(),
                       f"{col} con tipo no válido ({tipo})"))
    return reglas


REGLAS_PACIENTE = reglas_esquema(PACIENTE) + [
    (F.col("email").isNotNull() & ~F.col("email").rlike(EMAIL_RE),
     "email con formato no válido"),
    (F.col("edad").isNotNull() & ~F.col("edad").between(EDAD_MIN, EDAD_MAX),
     f"edad fuera de rango ({EDAD_MIN}-{EDAD_MAX})"),
]

REGLAS_SENSOR = reglas_esquema(SENSOR) + [
    (F.col("temperatura").isNull() & F.col("spo2").isNull(),
     "lectura sin medidas"),
    (F.col("temperatura").isNotNull()
     & ~F.col("temperatura").between(TEMP_MIN_FISICA, TEMP_MAX_FISICA),
     f"temperatura fuera de rango físico ({TEMP_MIN_FISICA}-{TEMP_MAX_FISICA} °C)"),
    # 127 y 255 son códigos de error típicos de los pulsioxímetros; quedan cubiertos por > 100
    (F.col("spo2").isNotNull() & ((F.col("spo2") <= 0) | (F.col("spo2") > 100)),
     MOTIVO_SPO2_IMPOSIBLE),
]

REGLAS_SENSOR_READINGS = reglas_esquema(SENSOR_READINGS) + [
    (F.col("reading_id").isNotNull() & (F.col("reading_id") <= 0),
     "reading_id no válido (<= 0)"),
    (F.col("paciente_id").isNotNull() & (F.col("paciente_id") <= 0),
     "paciente_id no válido (<= 0)"),
    (F.col("ecg_signal").isNotNull()
     & (F.isnan(F.col("ecg_signal")) | ~F.col("ecg_signal").between(ECG_MIN_FISICO, ECG_MAX_FISICO)),
     f"ecg_signal corrupto o fuera de rango físico ({ECG_MIN_FISICO} a {ECG_MAX_FISICO})"),
    (F.col("pulse_rate").isNotNull()
     & ~F.col("pulse_rate").between(PULSE_MIN_FISICO, PULSE_MAX_FISICO),
     f"pulse_rate corrupto o fuera de rango físico ({PULSE_MIN_FISICO}-{PULSE_MAX_FISICO} ppm)"),
]


def primer_motivo(reglas):
    """Motivo de la primera regla que falla, o null si las cumple todas."""
    motivo = None
    for falla, texto in reglas:
        motivo = F.when(falla, texto) if motivo is None else motivo.when(falla, texto)
    return motivo


def separar(df, reglas):
    """Devuelve (válidas, rechazadas con _motivo)."""
    df = df.withColumn("_motivo", primer_motivo(reglas))
    return (df.where(F.col("_motivo").isNull()).drop("_motivo"),
            df.where(F.col("_motivo").isNotNull()))


# ---------------------------------------------------------------------------
# Escritura
# ---------------------------------------------------------------------------

def ultimo_por_clave(df, clave, orden):
    """Deja solo el cambio más reciente de cada clave dentro del lote."""
    w = Window.partitionBy(*clave).orderBy(*[F.col(c).desc() for c in orden])
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


def mas_nuevo(orden):
    """Condición SQL: (n.orden...) > (s.orden...) en orden lexicográfico."""
    partes, iguales = [], []
    for c in orden:
        partes.append(" AND ".join(iguales + [f"n.{c} > s.{c}"]))
        iguales.append(f"n.{c} = s.{c}")
    return " OR ".join(f"({p})" for p in partes)


def a_cuarentena(df, tabla, ts):
    """Sustituye las filas de cuarentena de este lote: relanzarlo no duplica.

    df debe traer ya la columna _motivo. Todas las filas del lote se escriben
    en una sola llamada, porque cada llamada reemplaza la porción entera del lote.
    """
    # _quarantined_at permite a Gold detectar qué días tienen rechazos nuevos
    (df.withColumn("_quarantined_at", F.current_timestamp())
       .write.format("delta").mode("overwrite")
       .option("replaceWhere", f"_ingested_at = '{ts}'")
       .option("mergeSchema", "true")
       .save(ruta(tabla)))


def fusionar(lote, tabla, columnas, clave, orden, es_borrado):
    """MERGE INTO con control de versión y borrado lógico.

    columnas:   esquema completo de la tabla de Silver (nombre, tipo, nulable).
    clave:      columnas que identifican la fila.
    orden:      columnas de versión del origen, de mayor a menor peso.
    es_borrado: expresión SQL sobre el lote que indica un borrado.
    """
    if not existe(tabla):
        crear(tabla, columnas)
    faltan = sorted(set(nombres(columnas)) - set(leer(tabla).columns))
    if faltan:
        raise RuntimeError(f"{tabla} tiene un esquema antiguo (le faltan {faltan}). "
                           "Bórrala para que se cree de nuevo con el esquema de pipeline_esquema.")

    calculadas = {"_deleted": F.expr(es_borrado),
                  "_silver_updated_at": F.current_timestamp()}
    lote = lote.select(*[calculadas.get(c, F.col(c)).cast(t).alias(c)
                         for c, t, _ in columnas])

    cond = " AND ".join(f"s.{c} = n.{c}" for c in clave)
    nuevo = mas_nuevo(orden)
    # Un borrado solo actualiza las columnas técnicas (versión, linaje, _deleted...)
    # y conserva los últimos valores de negocio
    lapida = {c: f"n.{c}" for c in nombres(columnas) if c.startswith("_")}

    (delta(tabla).alias("s")
        .merge(lote.alias("n"), cond)
        .whenMatchedUpdate(condition=f"n._deleted AND ({nuevo})", set=lapida)
        .whenMatchedUpdateAll(condition=f"NOT n._deleted AND ({nuevo})")
        .whenNotMatchedInsertAll()   # los borrados sin fila previa entran como lápida
        .execute())


# ---------------------------------------------------------------------------
# Tablas
# ---------------------------------------------------------------------------

def silver_pacientes(ts):
    lote = leer("bronze.pacientes_changes").where(F.col("_ingested_at") == F.lit(ts))
    lote = ultimo_por_clave(lote, ["paciente_id"], ["_version"])

    # Los borrados no se validan: en Change Tracking solo traen la clave
    borrados = lote.where(F.col("_op") == "D")
    validos, rechazados = separar(lote.where(F.col("_op") != "D"), REGLAS_PACIENTE)

    a_cuarentena(rechazados, "silver.pacientes_quarantine", ts)
    fusionar(validos.unionByName(borrados), "silver.pacientes", SILVER_PACIENTES,
             clave=["paciente_id"], orden=["_version"], es_borrado="_op = 'D'")


def silver_sensores(ts):
    lote = (leer("bronze.sensores_paciente_changes")
            .where(F.col("_ingested_at") == F.lit(ts))
            .withColumn("_seqval", F.coalesce(F.col("_seqval"), SEQVAL_CERO)))
    lote = ultimo_por_clave(lote, ["paciente_id", "reading_ts"], ["_lsn", "_seqval"])

    # Los borrados (_op = 1) se aplican siempre, aunque el paciente ya no exista
    borrados = lote.where(F.col("_op") == 1)
    vivos = lote.where(F.col("_op") != 1)

    # Marca qué lecturas son de pacientes vivos en Silver (paciente_id es único allí)
    pacientes = (leer("silver.pacientes").where(~F.col("_deleted"))
                 .select("paciente_id", F.lit(True).alias("_conocido")))
    vivos = vivos.join(pacientes, "paciente_id", "left")

    reglas = REGLAS_SENSOR + [(F.col("_conocido").isNull(), "paciente desconocido")]
    validas, rechazadas = separar(vivos, reglas)

    a_cuarentena(rechazadas.drop("_conocido"), "silver.sensores_paciente_quarantine", ts)
    fusionar(validas.drop("_conocido").unionByName(borrados), "silver.sensores_paciente",
             SILVER_SENSORES, clave=["paciente_id", "reading_ts"],
             orden=["_lsn", "_seqval"], es_borrado="_op = 1")


def silver_sensor_readings(ts):
    """Valida esquema, filtra registros corruptos a cuarentena y aplica MERGE en silver.sensor_readings."""
    lote = (leer("bronze.sensor_readings_changes")
            .where(F.col("_ingested_at") == F.lit(ts))
            .withColumn("_seqval", F.coalesce(F.col("_seqval"), SEQVAL_CERO)))
    if lote.isEmpty():
        print(f"Silver sensor_readings: sin filas nuevas para el lote {ts}.")
        return

    lote = ultimo_por_clave(lote, ["reading_id"], ["_lsn", "_seqval"])

    borrados = lote.where(F.col("_op") == 1)
    vivos = lote.where(F.col("_op") != 1)

    validas, rechazadas = separar(vivos, REGLAS_SENSOR_READINGS)

    a_cuarentena(rechazadas, "silver.sensor_readings_quarantine", ts)
    fusionar(validas.unionByName(borrados), "silver.sensor_readings",
             SILVER_SENSOR_READINGS, clave=["reading_id"],
             orden=["_lsn", "_seqval"], es_borrado="_op = 1")


def procesar_lote(ts):
    """Orden obligatorio: los sensores se validan contra silver.pacientes ya actualizado."""
    silver_pacientes(ts)
    silver_sensores(ts)


def procesar_lote_completo(ts):
    """Procesa el lote ts para pacientes, sensores_paciente y sensor_readings."""
    procesar_lote(ts)
    silver_sensor_readings(ts)