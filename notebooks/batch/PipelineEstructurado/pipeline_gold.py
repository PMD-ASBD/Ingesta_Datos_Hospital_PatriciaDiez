"""Gold: lecturas de sensores con criterios clínicos e indicadores horarios y diarios.

Criterios:
- Temperatura anómala: fuera de 35-38 °C.
- SpO2 anormal: 85-94 %.
- SpO2 imposible (<= 0 o > 100, incluidos los códigos 127 y 255): Silver rechaza
  esas lecturas, así que se cuentan desde su cuarentena.

Recálculo incremental:
- Cada publicación guarda una marca de agua: el mayor _silver_updated_at
  (o _quarantined_at) que ha visto en Silver.
- En la siguiente solo se recalculan los reading_date afectados por algo escrito
  después de esa marca:
    * lecturas nuevas, modificadas o borradas,
    * lecturas rechazadas por SpO2 imposible,
    * cambios en pacientes (un alta o baja cambia qué lecturas cuentan en todos
      los días de ese paciente).
- Esos días se sustituyen con replaceWhere; si un día se queda sin lecturas,
  desaparece de Gold.
- Los indicadores horarios se calculan desde Silver; los diarios, sumando los
  horarios ya escritos. Así la suma de las horas siempre cuadra con el día.
- Si no hay marca de agua o falta alguna tabla de Gold, se recalcula todo.
- Si cambias un umbral clínico, hay que forzar un recálculo completo:
  publicar(completo=True).
"""
import logging

from pyspark.sql import SparkSession
from importlib import import_module

from comun import *
from pipeline_esquema import *  # esquema, reglas, primer_motivo, separar, SEQVAL_CERO



from pipeline_silver import MOTIVO_SPO2_IMPOSIBLE

TEMP_NORMAL_MIN, TEMP_NORMAL_MAX = 35.0, 38.0
SPO2_ANORMAL_MIN, SPO2_ANORMAL_MAX = 85.0, 95.0   # [85, 95): de 85 a 94,x %
PULSE_ANOMALO_MIN, PULSE_ANOMALO_MAX = 40, 180    # anomalías: pulso < 40 o > 180

LECTURAS = "silver.sensores_paciente"
PACIENTES = "silver.pacientes"
CUARENTENA = "silver.sensores_paciente_quarantine"
SENSOR_READINGS_SILVER = "silver.sensor_readings"
HORARIOS = "gold.indicadores_horarios"
DIARIOS = "gold.indicadores_diarios"
GOLD_SR_MEDIAS = "gold.sensor_readings_medias_diarias"
GOLD_SR_ANOMALOS = "gold.sensor_readings_pulsos_anomalos"
# tabla -> (columnas, partición, columna por la que se sustituye en el recálculo)
TABLAS_GOLD = {
    "gold.lecturas_paciente": (GOLD_LECTURAS, "reading_date", "reading_date"),
    HORARIOS: (GOLD_INDICADORES_HORARIOS, "reading_date", "reading_date"),
    DIARIOS: (GOLD_INDICADORES_DIARIOS, None, "reading_date"),
}
CONTEOS = ["lecturas", "lecturas_temperatura", "lecturas_spo2",
           "temperatura_anomalas", "spo2_anormales", "spo2_imposibles"]
TABLA_MARCA = "gold._marca_agua"

log = logging.getLogger("gold")


# ---------------------------------------------------------------------------
# Cálculo (dias=None calcula todos los días)
# ---------------------------------------------------------------------------

def en_dias(df, dias):
    return df if dias is None else df.where(F.col("reading_date").isin(dias))


def pacientes_vigentes():
    return leer(PACIENTES).where(~F.col("_deleted")).select("paciente_id")


def imposibles_cuarentena():
    """Lecturas rechazadas por SpO2 imposible, con los tipos de Silver."""
    return (leer(CUARENTENA)
            .where(F.col("_motivo") == MOTIVO_SPO2_IMPOSIBLE)
            .select(F.col("paciente_id").cast("int").alias("paciente_id"),
                    F.col("reading_ts").cast("timestamp").alias("reading_ts"),
                    F.col("reading_date").cast("date").alias("reading_date"),
                    "_quarantined_at"))


def lecturas_paciente(dias=None):
    """Lecturas vigentes de pacientes vigentes, con los indicadores clínicos.

    Cada indicador es null si la lectura no trae esa medida.
    """
    temp, spo2 = F.col("temperatura"), F.col("spo2")
    return (en_dias(leer(LECTURAS), dias)
            .where(~F.col("_deleted"))
            .join(pacientes_vigentes(), "paciente_id", "left_semi")
            .withColumn("temperatura_anomala",
                        ~temp.between(TEMP_NORMAL_MIN, TEMP_NORMAL_MAX))
            .withColumn("spo2_anormal",
                        (spo2 >= SPO2_ANORMAL_MIN) & (spo2 < SPO2_ANORMAL_MAX))
            # Solo las columnas de Gold: las técnicas de Silver no se exponen
            .select(*nombres(GOLD_LECTURAS)))


def spo2_imposibles_por_hora(dias=None):
    """Lecturas rechazadas por SpO2 imposible que no han entrado después en Silver."""
    en_silver = leer(LECTURAS).select("paciente_id", "reading_ts")
    return (en_dias(imposibles_cuarentena(), dias)
            # Una misma lectura puede estar rechazada en varios lotes
            .dropDuplicates(["paciente_id", "reading_ts"])
            .join(en_silver, ["paciente_id", "reading_ts"], "left_anti")
            .join(pacientes_vigentes(), "paciente_id", "left_semi")
            .groupBy("reading_date", hora(F.col("reading_ts")))
            .agg(F.count("*").alias("spo2_imposibles")))


def porcentaje(parte, total):
    return F.when(total > 0, F.round(100 * parte / total, 2))


def con_porcentajes(df):
    """Añade los porcentajes a partir de los conteos."""
    return (df
            .withColumn("pct_temperatura_anomala",
                        porcentaje(F.col("temperatura_anomalas"), F.col("lecturas_temperatura")))
            .withColumn("pct_spo2_anormal",
                        porcentaje(F.col("spo2_anormales"), F.col("lecturas_spo2")))
            .withColumn("pct_spo2_imposible",
                        porcentaje(F.col("spo2_imposibles"),
                                   F.col("lecturas_spo2") + F.col("spo2_imposibles"))))


def hora(col):
    """Inicio de la hora de un timestamp."""
    return F.date_trunc("hour", col).alias("hora")


def indicadores_horarios(dias=None):
    """Por reading_date y hora: número de lecturas y % de cada indicador.

    Cada porcentaje se calcula sobre las lecturas que traen esa medida:
    - pct_temperatura_anomala: sobre las lecturas con temperatura.
    - pct_spo2_anormal:        sobre las lecturas con SpO2 válida.
    - pct_spo2_imposible:      sobre las lecturas con SpO2 (válida + imposible).
    """
    validas = (lecturas_paciente(dias)
               .groupBy("reading_date", hora(F.col("reading_ts")))
               .agg(F.count("*").alias("lecturas"),
                    F.count("temperatura").alias("lecturas_temperatura"),
                    F.count("spo2").alias("lecturas_spo2"),
                    F.sum(F.col("temperatura_anomala").cast("int")).alias("temperatura_anomalas"),
                    F.sum(F.col("spo2_anormal").cast("int")).alias("spo2_anormales")))

    horario = (validas.join(spo2_imposibles_por_hora(dias), ["reading_date", "hora"], "full")
               .fillna(0, subset=CONTEOS))
    return con_porcentajes(horario).select(*nombres(GOLD_INDICADORES_HORARIOS))


def indicadores_diarios(dias=None):
    """Por reading_date, sumando gold.indicadores_horarios (ya escrita).

    Los conteos se suman y los porcentajes se recalculan con ellos, de modo que
    una hora con muchas lecturas pesa más que una con pocas.
    """
    diario = (en_dias(leer(HORARIOS), dias)
              .groupBy("reading_date")
              .agg(*[F.sum(c).alias(c) for c in CONTEOS]))
    return con_porcentajes(diario).select(*nombres(GOLD_INDICADORES_DIARIOS))


# ---------------------------------------------------------------------------
# Marca de agua y días afectados
# ---------------------------------------------------------------------------

def marca_actual():
    """Última escritura en Silver que afecta a Gold, o None si Silver está vacío."""
    fuentes = [(LECTURAS, "_silver_updated_at"),
               (PACIENTES, "_silver_updated_at"),
               (CUARENTENA, "_quarantined_at")]
    marcas = [leer(t).agg(F.max(c)).first()[0] for t, c in fuentes if existe(t)]
    marcas = [m for m in marcas if m is not None]
    return max(marcas) if marcas else None


def marca_anterior():
    if not existe(TABLA_MARCA):
        return None
    return leer(TABLA_MARCA).agg(F.max("marca")).first()[0]


def guardar_marca(marca):
    if not existe(TABLA_MARCA):
        crear(TABLA_MARCA, MARCA_AGUA)
    spark = SparkSession.builder.getOrCreate()   # devuelve la sesión ya abierta
    (spark.range(1)
        .select(F.lit(marca).cast("timestamp").alias("marca"),
                F.current_timestamp().alias("publicado_en"))
        .write.format("delta").mode("append").save(ruta(TABLA_MARCA)))


def dias_afectados(desde, hasta):
    """reading_date con algún cambio en Silver en el intervalo (desde, hasta]."""
    def entre(col):
        return (F.col(col) > F.lit(desde)) & (F.col(col) <= F.lit(hasta))

    lecturas = leer(LECTURAS)
    imposibles = imposibles_cuarentena()
    pacientes = leer(PACIENTES).where(entre("_silver_updated_at")).select("paciente_id")

    afectados = (
        lecturas.where(entre("_silver_updated_at")).select("reading_date")
        .union(imposibles.where(entre("_quarantined_at")).select("reading_date"))
        # Un cambio en un paciente afecta a todos los días en que tiene lecturas
        .union(lecturas.join(pacientes, "paciente_id", "left_semi").select("reading_date"))
        .union(imposibles.join(pacientes, "paciente_id", "left_semi").select("reading_date"))
        .distinct())
    return sorted(fila["reading_date"] for fila in afectados.collect())


# ---------------------------------------------------------------------------
# Publicación
# ---------------------------------------------------------------------------

def escribir(df, tabla, fechas):
    """Sobrescribe la tabla entera (fechas=None) o solo esas fechas."""
    columnas, particion, columna = TABLAS_GOLD[tabla]
    if not existe(tabla):
        crear(tabla, columnas, particion=particion)
    w = df.write.format("delta").mode("overwrite")
    if fechas is not None:
        lista = ", ".join(f"DATE'{f}'" for f in fechas)
        w = w.option("replaceWhere", f"{columna} IN ({lista})")
    w.save(ruta(tabla))


def publicar(completo=False):
    """Publica Gold recalculando solo los días afectados desde la última publicación."""
    hasta = marca_actual()
    if hasta is None:
        log.info("Gold: Silver está vacío, no hay nada que publicar")
        return

    desde = marca_anterior()
    if completo or desde is None or not all(existe(t) for t in TABLAS_GOLD):
        dias = None
        log.info("Gold: recálculo completo")
    elif hasta <= desde:
        log.info("Gold: sin cambios en Silver desde %s", desde)
        return
    else:
        dias = dias_afectados(desde, hasta)
        log.info("Gold: %d días afectados desde %s", len(dias), desde)
        if not dias:
            guardar_marca(hasta)
            return

    escribir(lecturas_paciente(dias), "gold.lecturas_paciente", dias)
    escribir(indicadores_horarios(dias), HORARIOS, dias)
    # El diario se calcula sobre la tabla horaria ya escrita
    escribir(indicadores_diarios(dias), DIARIOS, dias)
    # La marca se guarda al final: si algo falla, la próxima vez se recalculan los mismos días
    guardar_marca(hasta)


def publicar_sensor_readings_sql():
    """Publica las tablas Gold de sensor_readings usando consultas Spark SQL:
    - gold.sensor_readings_medias_diarias: medias diarias por paciente de ECG y pulso.
    - gold.sensor_readings_pulsos_anomalos: pacientes con pulsos anómalos (< 40 o > 180).
    """
    if not existe(SENSOR_READINGS_SILVER):
        log.info("Gold sensor_readings: %s no existe todavía", SENSOR_READINGS_SILVER)
        return None, None

    leer(SENSOR_READINGS_SILVER).createOrReplaceTempView("v_silver_sensor_readings")

    medias_diarias = spark.sql("""
        SELECT
            paciente_id,
            CAST(reading_timestamp AS DATE) AS reading_date,
            COUNT(*)                        AS num_lecturas,
            ROUND(AVG(ecg_signal), 4)       AS avg_ecg_signal,
            ROUND(AVG(pulse_rate), 2)       AS avg_pulse_rate,
            MIN(pulse_rate)                 AS min_pulse_rate,
            MAX(pulse_rate)                 AS max_pulse_rate
        FROM v_silver_sensor_readings
        WHERE NOT _deleted
        GROUP BY paciente_id, CAST(reading_timestamp AS DATE)
        ORDER BY reading_date DESC, paciente_id
    """)

    pulsos_anomalos = spark.sql(f"""
        SELECT
            paciente_id,
            CAST(reading_timestamp AS DATE)                                   AS reading_date,
            COUNT(*)                                                          AS total_anomalias,
            SUM(CASE WHEN pulse_rate < {PULSE_ANOMALO_MIN} THEN 1 ELSE 0 END) AS pulsos_bajos,
            SUM(CASE WHEN pulse_rate > {PULSE_ANOMALO_MAX} THEN 1 ELSE 0 END) AS pulsos_altos,
            MIN(pulse_rate)                                                   AS min_pulse_rate,
            MAX(pulse_rate)                                                   AS max_pulse_rate,
            ROUND(AVG(ecg_signal), 4)                                         AS avg_ecg_signal,
            MAX(reading_timestamp)                                            AS ultima_anomalia
        FROM v_silver_sensor_readings
        WHERE NOT _deleted
          AND (pulse_rate < {PULSE_ANOMALO_MIN} OR pulse_rate > {PULSE_ANOMALO_MAX})
        GROUP BY paciente_id, CAST(reading_timestamp AS DATE)
        ORDER BY reading_date DESC, paciente_id
    """)

    if not existe(GOLD_SR_MEDIAS):
        crear(GOLD_SR_MEDIAS, GOLD_SENSOR_READINGS_MEDIAS_DIARIAS)
    if not existe(GOLD_SR_ANOMALOS):
        crear(GOLD_SR_ANOMALOS, GOLD_SENSOR_READINGS_PULSOS_ANOMALOS)

    (medias_diarias.write.format("delta").mode("overwrite")
     .save(ruta(GOLD_SR_MEDIAS)))
    (pulsos_anomalos.write.format("delta").mode("overwrite")
     .save(ruta(GOLD_SR_ANOMALOS)))

    return medias_diarias, pulsos_anomalos