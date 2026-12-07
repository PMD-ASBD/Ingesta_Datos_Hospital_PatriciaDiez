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


# Columnas de la tabla de origen dbo.sensores_paciente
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


def crear(nombre, columnas, particion=None, propiedades=None):
    """Crea una tabla Delta en MinIO con un esquema fijo."""
    b = DeltaTable.createIfNotExists(spark).location(ruta(nombre))
    for col, tipo, nulo in columnas:
        b = b.addColumn(col, tipo, nullable=nulo)
    if particion:
        b = b.partitionedBy(particion)
    for clave, valor in (propiedades or {}).items():
        b = b.property(clave, valor)
    b.execute()
    print(f"OK  {nombre:40s} {ruta(nombre)}")



# ---------------------------------------------------------------- Bronze


crear("bronze.pacientes", PACIENTE + LINAJE)   

# Lecturas tal como llegan, cargadas por punto de control de reading_ts (diapositiva 7)
crear("bronze.sensores_paciente", SENSOR + LINAJE)   

