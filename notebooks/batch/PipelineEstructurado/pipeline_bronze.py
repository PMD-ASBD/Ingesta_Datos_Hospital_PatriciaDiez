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
