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


# Columnas de la tabla de origen dbo.sensores_paciente
SENSOR = [
    ("paciente_id",  "INT",       False),
    ("reading_ts",   "TIMESTAMP", False),
    ("reading_date", "DATE",      False),
    ("temperatura",  "DOUBLE",    True),
    ("spo2",           "DOUBLE",    True),
]

# Columnas de la tabla de origen dbo.sensor_readings (ECG y pulso)
SENSOR_READINGS = [
    ("reading_id",        "INT",       False),
    ("paciente_id",       "INT",       False),
    ("reading_timestamp", "TIMESTAMP", False),
    ("ecg_signal",        "DOUBLE",    False),
    ("pulse_rate",        "INT",       False),
]

# Columnas de linaje que se añaden a todas las tablas Delta
LINAJE = [
    ("_ingested_at",  "TIMESTAMP", True),
    ("_source_table", "STRING",    True),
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

CT=[
    ("_op",     "STRING",    False),       # D borrado, I inserción, U actualización
    ("_version",    "BIGINT", False)
]


VERSION_CT = [                       # Change Tracking (pacientes)
    ("_version",            "BIGINT",    False),
]

CDC=[
    ("_op",     "INT",    False),       # 1 borrado, 2 inserción, 4 actualización
    ("_lsn",    "BINARY", False),
    ("_seqval", "BINARY", True),
]

VERSION_CDC = [                      # CDC (sensores)
    ("_lsn",                "BINARY",    False),
    ("_seqval",             "BINARY",    False),   # en Bronze es nulable; Silver lo rellena
]

CONTROL_SILVER = [
    ("_deleted",            "BOOLEAN",   False),   # borrado lógico
    ("_silver_updated_at",  "TIMESTAMP", False),   # última escritura en Silver
]

CONTROL_CUARENTENA = [               
    ("_motivo",             "STRING",    False),  # _motivo STRING, _quarantined_at TIMESTAMP
    ("_quarantined_at",     "TIMESTAMP", False),
]


#La tabla silver._lotes_procesados. Tiene una fila por cada lote de Bronze que Silver ha terminado de procesar:
LOTES_PROCESADOS = [
    ("_ingested_at",        "TIMESTAMP", False),
    ("procesado_en",        "TIMESTAMP", False),
]

# ---------------------------------------------------------------- Bronze
# Histórico de cambios capturados por CT (diapositiva 9)
crear("bronze.pacientes_changes", PACIENTE + LINAJE + CT )


# Histórico de cambios capturados por CDC (diapositiva 10)
crear("bronze.sensores_paciente_changes", SENSOR + LINAJE + CDC , particion="reading_date")

# Histórico de cambios capturados por CDC para dbo.sensor_readings (ECG y pulso)
crear("bronze.sensor_readings_changes", SENSOR_READINGS + LINAJE + CDC)

# ---------------------------------------------------------------- Silver
# Lecturas vigentes de pacientes con email y edad válidos, sin duplicados

SILVER_PACIENTES = PACIENTE + LINAJE + VERSION_CT + CONTROL_SILVER
SILVER_PACIENTES_CUARENTENA = PACIENTE + LINAJE + CT  + CONTROL_CUARENTENA  


SILVER_SENSORES  = SENSOR + LINAJE + VERSION_CDC + CONTROL_SILVER
SILVER_CUARENTENA_SENSORES = SENSOR +  LINAJE    + CDC    + CONTROL_CUARENTENA                 

SILVER_SENSOR_READINGS = SENSOR_READINGS + LINAJE + VERSION_CDC + CONTROL_SILVER
SILVER_CUARENTENA_SENSOR_READINGS = SENSOR_READINGS + LINAJE + CDC + CONTROL_CUARENTENA


crear("silver.pacientes", SILVER_PACIENTES )

# Lecturas vigentes de pacientes con email o edad inválidos, sin duplicados
crear("silver.pacientes_quarantine", SILVER_PACIENTES_CUARENTENA)

# Lecturas vigentes de pacientes conocidos, sin duplicados y con la marca de anomalía
crear("silver.sensores_paciente",SILVER_SENSORES, particion="reading_date")

# Lecturas apartadas por no cumplir la política de calidad
crear("silver.sensores_paciente_quarantine", SILVER_CUARENTENA_SENSORES)

# Lecturas válidas y cuarentena de dbo.sensor_readings (ECG y pulso)
crear("silver.sensor_readings", SILVER_SENSOR_READINGS)
crear("silver.sensor_readings_quarantine", SILVER_CUARENTENA_SENSOR_READINGS)

crear("silver._lotes_procesados", LOTES_PROCESADOS )
# ---------------------------------------------------------------- Gold
GOLD_LECTURAS = SENSOR + [
    ("temperatura_anomala", "BOOLEAN",   True),    # null si no hay temperatura
    ("spo2_anormal",        "BOOLEAN",   True),    # null si no hay SpO2
]

GOLD_INDICADORES_DIARIOS = [
    ("reading_date",            "DATE",   False),
    ("lecturas",                "BIGINT", False),
    ("lecturas_temperatura",    "BIGINT", False),
    ("lecturas_spo2",           "BIGINT", False),
    ("temperatura_anomalas",    "BIGINT", False),
    ("spo2_anormales",          "BIGINT", False),
    ("spo2_imposibles",         "BIGINT", False),
    ("pct_temperatura_anomala", "DOUBLE", True),   # null si no hay lecturas con esa medida
    ("pct_spo2_anormal",        "DOUBLE", True),
    ("pct_spo2_imposible",      "DOUBLE", True),
]

# Una fila por hora de reading_ts. Se guarda también reading_date para poder
# sustituir por días y para que la suma de las horas cuadre con el diario.
GOLD_INDICADORES_HORARIOS = [
    ("reading_date",            "DATE",      False),
    ("hora",                    "TIMESTAMP", False),  # inicio de la hora, p. ej. 2026-11-30 22:00:00
] + GOLD_INDICADORES_DIARIOS[1:]                      # mismos conteos y porcentajes

MARCA_AGUA = [
    ("marca",               "TIMESTAMP", False),
    ("publicado_en",        "TIMESTAMP", False),
]


crear("gold.lecturas_paciente",     GOLD_LECTURAS,             "reading_date")
crear("gold.indicadores_horarios",  GOLD_INDICADORES_HORARIOS, "reading_date"),
crear("gold.indicadores_diarios",   GOLD_INDICADORES_DIARIOS,  None),
crear("gold._marca_agua",           MARCA_AGUA,                None),

GOLD_SENSOR_READINGS_MEDIAS_DIARIAS = [
    ("paciente_id",    "INT",    False),
    ("reading_date",   "DATE",   False),
    ("num_lecturas",   "BIGINT", False),
    ("avg_ecg_signal", "DOUBLE", True),
    ("avg_pulse_rate", "DOUBLE", True),
    ("min_pulse_rate", "INT",    True),
    ("max_pulse_rate", "INT",    True),
]

GOLD_SENSOR_READINGS_PULSOS_ANOMALOS = [
    ("paciente_id",     "INT",       False),
    ("reading_date",    "DATE",      False),
    ("total_anomalias", "BIGINT",    False),
    ("pulsos_bajos",    "BIGINT",    True),
    ("pulsos_altos",    "BIGINT",    True),
    ("min_pulse_rate",  "INT",       True),
    ("max_pulse_rate",  "INT",       True),
    ("avg_ecg_signal",  "DOUBLE",    True),
    ("ultima_anomalia", "TIMESTAMP", True),
]

crear("gold.sensor_readings_medias_diarias",  GOLD_SENSOR_READINGS_MEDIAS_DIARIAS,  None)
crear("gold.sensor_readings_pulsos_anomalos", GOLD_SENSOR_READINGS_PULSOS_ANOMALOS, None)



def nombres(columnas):
    return [c for c, _, _ in columnas]