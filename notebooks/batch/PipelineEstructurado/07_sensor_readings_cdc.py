"""Ingesta incremental en Bronze desde CDC para dbo.sensor_readings."""
from comun import *
import pipeline_esquema

CONTROL = "ops.cdc_control"
TABLA_CONTROL = "sensor_readings"
DESTINO = "bronze.sensor_readings_changes"
CAPTURA = "dbo_sensor_readings"
TABLA_CDC = f"cdc.{CAPTURA}_CT"


def _leer_cdc(filtro_lsn=None):
    cond_sql = "__$operation != 3"
    if filtro_lsn is not None:
        cond_sql += f" AND __$start_lsn > 0x{filtro_lsn.hex()}"

    limites = (jdbc()
               .option("query", f"SELECT MIN(reading_id) AS lo, MAX(reading_id) AS hi "
                                f"FROM {TABLA_CDC} WHERE {cond_sql}")
               .load()
               .first())
    if limites.lo is None:
        return None

    lector = jdbc().option("dbtable", TABLA_CDC)
    if limites.lo < limites.hi:
        lector = (lector
                  .option("partitionColumn", "reading_id")
                  .option("lowerBound", int(limites.lo))
                  .option("upperBound", int(limites.hi))
                  .option("numPartitions", 4))

    df = lector.load().where(F.col("__$operation") != 3)
    if filtro_lsn is not None:
        df = df.where(F.col("__$start_lsn") > F.lit(filtro_lsn))

    return (df
            .withColumnRenamed("__$operation", "_op")
            .withColumnRenamed("__$start_lsn", "_lsn")
            .withColumnRenamed("__$seqval", "_seqval")
            .drop("__$end_lsn", "__$update_mask", "__$command_id"))


def ingesta_sensor_readings_cdc(ts):
    desde = leer_punto(CONTROL, TABLA_CONTROL, "lsn")
    minimo = escalar(f"SELECT sys.fn_cdc_get_min_lsn('{CAPTURA}')")

    if desde is None:
        lote = _leer_cdc(filtro_lsn=None)
        if lote is None:
            maximo = escalar("SELECT sys.fn_cdc_get_max_lsn()") or bytearray(10)
            limites = (jdbc()
                       .option("query", f"SELECT MIN(reading_id) AS lo, MAX(reading_id) AS hi "
                                        f"FROM {ORIGEN_SENSOR_READINGS}")
                       .load()
                       .first())
            if limites.lo is None:
                print("sensor_readings está vacía: no se escribe nada en bronze.")
                return
            lote = (jdbc().option("dbtable", ORIGEN_SENSOR_READINGS).load()
                    .withColumn("_op", F.lit(2))
                    .withColumn("_lsn", F.lit(maximo).cast("binary"))
                    .withColumn("_seqval", F.lit(None).cast("binary")))
    elif minimo is not None and bytes(desde) < bytes(minimo):
        maximo = escalar("SELECT sys.fn_cdc_get_max_lsn()") or bytearray(10)
        limites = (jdbc()
                   .option("query", f"SELECT MIN(reading_id) AS lo, MAX(reading_id) AS hi "
                                    f"FROM {ORIGEN_SENSOR_READINGS}")
                   .load()
                   .first())
        if limites.lo is None:
            print("sensor_readings está vacía: no se escribe nada en bronze.")
            return
        lote = (jdbc().option("dbtable", ORIGEN_SENSOR_READINGS).load()
                .withColumn("_op", F.lit(2))
                .withColumn("_lsn", F.lit(maximo).cast("binary"))
                .withColumn("_seqval", F.lit(None).cast("binary")))
    else:
        lote = _leer_cdc(filtro_lsn=desde)
        if lote is None:
            print("Sin cambios nuevos en sensor_readings: no se escribe nada en bronze.")
            return

    (con_linaje(lote, ORIGEN_SENSOR_READINGS, ts)
        .write.format("delta").mode("append")
        .option("mergeSchema", "true")
        .save(ruta(DESTINO)))

    nuevo = (leer(DESTINO).where(F.col("_ingested_at") == F.lit(ts))
             .agg(F.max("_lsn")).first()[0])
    if nuevo is not None:
        guardar_punto(CONTROL, TABLA_CONTROL, "lsn", "BINARY", nuevo)
        print(f"OK Bronze sensor_readings: lote {ts} ingerido y punto de control actualizado.")


if __name__ == "__main__":
    ingesta_sensor_readings_cdc(datetime.now())
