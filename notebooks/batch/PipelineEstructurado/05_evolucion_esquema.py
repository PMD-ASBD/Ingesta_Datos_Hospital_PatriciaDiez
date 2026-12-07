"""Diapositiva 10: ingesta incremental de sensores_paciente con CDC."""
from comun import *

CONTROL = "ops.cdc_control"
DESTINO = "bronze.sensores_paciente_changes"
CAPTURA = "dbo_sensores_paciente"


def ingesta_sensores_cdc(ts):
    desde = leer_punto(CONTROL, "sensores_paciente", "lsn")
    minimo = escalar(f"SELECT sys.fn_cdc_get_min_lsn('{CAPTURA}')")

    if desde is None or bytes(desde) < bytes(minimo):
        # Primera vez, o el LSN ya no está en la tabla de cambios: carga completa
        maximo = escalar("SELECT sys.fn_cdc_get_max_lsn()")

        fmt = "%Y-%m-%d %H:%M:%S"
        limites = (jdbc()
           .option("query", f"SELECT MIN(reading_ts) AS lo, MAX(reading_ts) AS hi FROM {ORIGEN_SENSORES}")
           .load()
           .first())
        if limites.lo is None:
            # La tabla de origen está vacía: no hay nada que cargar todavía
            print("sensores_paciente está vacía: no se escribe nada en bronze.")
            return
        
        lote = (jdbc().option("dbtable", ORIGEN_SENSORES)
                .option("partitionColumn", "reading_ts")
                .option("lowerBound", limites.lo.strftime(fmt))
                .option("upperBound", limites.hi.strftime(fmt))
                .option("numPartitions", 8).load()
                .withColumn("_op", F.lit(2))
                .withColumn("_lsn", F.lit(maximo).cast("binary"))  
                .withColumn("_seqval", F.lit(None).cast("binary")))  
    else:

        fmt = "%Y-%m-%d %H:%M:%S"
        # Obtenemos los límites de lectura de la tabla de cambios para particionar la lectura y 
        # mejorar el rendimiento.
        limites = (jdbc()
           .option("query", f"SELECT MIN(reading_ts) AS lo, MAX(reading_ts) AS hi FROM cdc.{CAPTURA}_CT WHERE __$start_lsn > 0x{desde.hex()}")
           .load()
           .first())
        if limites.lo is None:
            # No hay cambios nuevos desde el último punto de control: el lote no
            # escribe nada en bronze y el punto de control se queda como estaba.
            print("Sin cambios nuevos en sensores_paciente: no se escribe nada en bronze.")
            return

        # Leemos los cambios desde la tabla de cambios de SQL Server, filtrando por LSN y 
        # descartando los registros que representan el valor anterior a un update (que no necesitamos).
        lote = (jdbc().option("dbtable", f"cdc.{CAPTURA}_CT")
                .option("partitionColumn", "reading_ts")
                .option("lowerBound", limites.lo.strftime(fmt))
                .option("upperBound", limites.hi.strftime(fmt))
                .option("numPartitions", 8)
                .load()
                .where(F.col("__$start_lsn") > F.lit(desde))
                .where(F.col("__$operation") != 3)   # 3 = valor anterior a un update, 1= delete, 2 = insert, 4 = valor nuevo de un update
                .withColumnRenamed("__$operation", "_op")
                .withColumnRenamed("__$start_lsn", "_lsn") # __$start_lsn identifica la transacción en la que se hizo el cambio. Todos los cambios de una misma transacción comparten ese LSN.
                .withColumnRenamed("__$seqval", "_seqval") #__$seqval es un número de secuencia (también binary(10)) que ordena los cambios dentro de esa transacción.
                .drop("__$end_lsn", "__$update_mask", "__$command_id"))

    (con_linaje(lote, ORIGEN_SENSORES, ts)
        .write.format("delta").mode("append")
        .option("mergeSchema", "true")                  # solo esta escritura puede añadir columnas
        .save(ruta(DESTINO)))

    nuevo = (leer(DESTINO).where(F.col("_ingested_at") == F.lit(ts))
             .agg(F.max("_lsn")).first()[0])
    if nuevo is not None:
        guardar_punto(CONTROL, "sensores_paciente", "lsn", "BINARY", nuevo)


if __name__ == "__main__":
    ingesta_sensores_cdc(datetime.now())