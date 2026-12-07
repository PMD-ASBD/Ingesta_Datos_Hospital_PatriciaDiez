from comun import *

spark.sql("""
ALTER TABLE delta.`s3a://hospital/bronze/sensores_paciente_changes`
SET TBLPROPERTIES (
  'delta.enableTypeWidening' = 'true'
)
""")

# # Se puede habilitar la ampliación de tipos a nivel de tabla, lo que permite que las operaciones de escritura en esa tabla Delta amplíen automáticamente los tipos de datos según sea necesario:
# crear("bronze.sensores_paciente_changes", SENSOR + LINAJE + [
#     ("_op",     "INT",    False),       # 1 borrado, 2 inserción, 4 actualización
#     ("_lsn",    "BINARY", False),
#     ("_seqval", "BINARY", True),
# ] , particion="reading_date",
#     propiedades={"delta.enableTypeWidening": "true"})



## Alternativamente, se podría habilitar la ampliación de tipos a nivel de sesión, lo que afectaría a todas las operaciones de escritura en Delta durante esa sesión:
# spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")

