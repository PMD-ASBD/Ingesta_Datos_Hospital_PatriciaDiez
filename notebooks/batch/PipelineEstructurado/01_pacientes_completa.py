"""Diapositiva 6: carga completa de pacientes a Bronze."""
from comun import *

pacientes = jdbc().option("dbtable", ORIGEN_PACIENTES).load()
(con_linaje(pacientes, ORIGEN_PACIENTES, datetime.now())
    .write.format("delta").mode("overwrite")
    .save(ruta("bronze.pacientes")))


print("Ingesta en bronze.pacientes realizada")