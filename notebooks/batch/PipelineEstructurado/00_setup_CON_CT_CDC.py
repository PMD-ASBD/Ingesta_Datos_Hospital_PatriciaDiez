"""Crea en MinIO las tablas de control y las tablas Bronze de pacientes. Se ejecuta una vez."""
"""Para probar la ejecución de la carga en el contenedor."""

from comun import *

# Columnas de la tabla de origen dbo.pacientes
PACIENTE = [
    ("paciente_id", "INT",       False), 
    ("nombre", "STRING",         True), 
    ("edad", "INT",              True),
    ("genero", "STRING",          True), 
    ("email", "STRING",          True), 
    ("historia_medica", "STRING",  True),
]

"""Crea las tablas de sensores_paciente (Bronze, Silver, Gold) y su punto de control.
Se ejecuta una vez. Si una tabla ya existe, no la modifica."""


# Columnas de la tabla de origen dbo.sensores_paciente.
# Sin spo2 a propósito: en N2 la columna aparece después en el origen y
# 05_evolucion_esquema.py la añade a bronze con mergeSchema.
# El esquema completo de todas las capas está en pipeline_esquema.py.
SENSOR = [
    ("paciente_id",  "INT",       False),
    ("reading_ts",   "TIMESTAMP", False),
    ("reading_date", "DATE",      False),
    ("temperatura",  "DOUBLE",    True),
]

# Columnas de linaje que se añaden a todas las tablas Delta
LINAJE = [
    ("_ingested_at",  "TIMESTAMP", True),
    ("_source_table", "STRING",    True),
]

CT=[
    ("_op",     "STRING",    False),       # D borrado, I inserción, U actualización
    ("_version",    "BIGINT", False)
]

CDC=[
    ("_op",     "INT",    False),       # 1 borrado, 2 inserción, 4 actualización
    ("_lsn",    "BINARY", False),
    ("_seqval", "BINARY", True),
]
# ---------------------------------------------------------------- Control
# Últimpo punto de control de Change Tracking (CT) para cada tabla origen: versión BIGINT
crear("ops.ct_control", [
    ("tabla",      "STRING",    False),
    ("version",     "BIGINT",    False),
    ("updated_at", "TIMESTAMP", True),
])

# Último LSN de CDC procesado por cada tabla de origen
crear("ops.cdc_control", [
    ("tabla",      "STRING",    False),
    ("lsn",        "BINARY",    False),
    ("updated_at", "TIMESTAMP", True),
])


# ---------------------------------------------------------------- Bronze
# Histórico de cambios capturados por CT (diapositiva 9)
crear("bronze.pacientes_changes", PACIENTE + LINAJE + CT )


# Histórico de cambios capturados por CDC (diapositiva 10)
crear("bronze.sensores_paciente_changes", SENSOR + LINAJE + CDC , particion="reading_date")

