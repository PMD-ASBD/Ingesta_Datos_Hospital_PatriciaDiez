"""Diapositiva 9: ingesta incremental de pacientes con Change Tracking."""
from comun import *

CONTROL = "ops.ct_control"
DESTINO = "bronze.pacientes_changes"


def ingesta_pacientes_ct(ts):
    # ultima version leida que hay en destino
    ultima = leer_punto(CONTROL, "pacientes", "version") 
    minima = escalar("SELECT CHANGE_TRACKING_MIN_VALID_VERSION("
                     "OBJECT_ID('dbo.pacientes'))")
    

    if ultima is None or ultima < minima:
        # Primera vez, o el punto de control ya caducó (la ultima es anterior a la mínima existente en SQL Server): carga completa.
        # La versión se toma ANTES de leer para no perder cambios hechos durante la carga.
        actual = escalar("SELECT CHANGE_TRACKING_CURRENT_VERSION()")

        print(f"Primera carga de la tabla pacientes, version {actual}")

        lote = (jdbc().option("dbtable", ORIGEN_PACIENTES).load()
                .withColumn("_op", F.lit("I"))
                .withColumn("_version", F.lit(actual).cast("bigint")))
    else:
        # SQL Server envía solo las filas cambiadas, con sus valores actuales
        q = f"""(SELECT ct.SYS_CHANGE_OPERATION AS _op,
                        ct.SYS_CHANGE_VERSION AS _version,
                        ct.paciente_id AS _id, p.*
                 FROM CHANGETABLE(CHANGES dbo.pacientes, {ultima}) ct
                 LEFT JOIN dbo.pacientes p
                   ON p.paciente_id = ct.paciente_id) AS c"""
        lote = (jdbc().option("dbtable", q).load()
                .withColumn("paciente_id", F.col("_id")).drop("_id"))

    (con_linaje(lote, ORIGEN_PACIENTES, ts)
        .write.format("delta").mode("append").save(ruta(DESTINO)))

    # El nuevo punto sale de lo escrito, no de una segunda lectura del origen
    nueva = (leer(DESTINO).where(F.col("_ingested_at") == F.lit(ts))
             .agg(F.max("_version")).first()[0])
    
    if nueva is not None:
        guardar_punto(CONTROL, "pacientes", "version", "BIGINT", nueva)



if __name__ == "__main__":
    ingesta_pacientes_ct(datetime.now())