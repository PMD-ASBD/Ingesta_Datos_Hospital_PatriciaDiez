from importlib import import_module


def bronze_pacientes(ts):
    """Ejecuta los dos pasos de bronze del lote ts (pese al nombre, no solo pacientes).

    Los módulos empiezan por un número, así que no se pueden importar con import.
    """
    ct = import_module("03_pacientes_ct")
    cdc = import_module("05_evolucion_esquema")

    # Pacientes: Change Tracking -> bronze.pacientes_changes
    ct.ingesta_pacientes_ct(ts)

    # Sensores: CDC con evolución de esquema -> bronze.sensores_paciente_changes
    cdc.ingesta_sensores_cdc(ts)


def bronze_sensor_readings(ts):
    """Ingesta incremental CDC de dbo.sensor_readings -> bronze.sensor_readings_changes."""
    sr = import_module("07_sensor_readings_cdc")
    sr.ingesta_sensor_readings_cdc(ts)


def bronze_completo(ts):
    """Ejecuta la ingesta en Bronze de las tres tablas (pacientes, sensores_paciente y sensor_readings)."""
    bronze_pacientes(ts)
    bronze_sensor_readings(ts)
