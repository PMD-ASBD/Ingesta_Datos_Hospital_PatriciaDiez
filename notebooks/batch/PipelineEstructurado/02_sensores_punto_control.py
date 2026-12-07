"""Diapositiva 7: lecturas nuevas desde el último punto de control (reading_ts)."""
from comun import *


from datetime import datetime
ORIGEN = "dbo.sensores_paciente"
DESTINO = "bronze.sensores_paciente"
# Aplica una agregación sobre toda la tabla y devuelve una fila con el valor máximo de la columna reading_ts.
desde = spark.read.format("delta").load(ruta("bronze.sensores_paciente")).agg(F.max("reading_ts")).first()[0]
hasta = datetime.now()


if desde==None:
    print("Primera carga de la tabla")
    sensors = (jdbc().option("dbtable", ORIGEN).load())
    (sensors.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_table", F.lit(ORIGEN))
        .write.format("delta").mode("append")
        .save(ruta(DESTINO)))

     

else:
    #Problema al estar basada en los datos de ingesta de la tabla de origen, podemos perder datos antiguos
    print("Siguientes carga de la tabla")
    hasta = datetime.now()
    sensors = (jdbc().option("dbtable", ORIGEN)
        # Indica la columna que Spark usará para dividir el rango de datos y lanzar varias consultas simultáneamente a la base de datos.      
        .option("partitionColumn", "reading_ts")
        #lowerBound y upperBound definen el rango de valores que Spark usará para repartir el trabajo cuando lee por JDBC usando partitionColumn.
        .option("lowerBound", desde).option("upperBound", hasta)
        # Le dice a Spark que cree 8 particiones de lectura y, por tanto, intente ejecutar 8 consultas JDBC en paralelo.
        .option("numPartitions", 8).load() 
        .where((F.col("reading_ts") > desde) &
            (F.col("reading_ts") <= hasta)))
    (sensors.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_table", F.lit(ORIGEN))
        .write.format("delta").mode("append")
        .save(ruta(DESTINO)))
