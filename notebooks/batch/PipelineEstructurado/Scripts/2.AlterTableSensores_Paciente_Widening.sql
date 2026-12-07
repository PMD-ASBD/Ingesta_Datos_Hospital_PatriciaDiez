-- Deshabilitar CDC para la tabla
EXEC sys.sp_cdc_disable_table
    @source_schema = 'dbo',
    @source_name = 'sensores_paciente',
    @capture_instance = 'all';
GO

-- Eliminar la clave primaria
ALTER TABLE dbo.sensores_paciente
DROP CONSTRAINT PK_sensores_paciente;
GO

-- Cambiar el tipo de dato
ALTER TABLE dbo.sensores_paciente
ALTER COLUMN paciente_id BIGINT NOT NULL;
GO

-- Recrear la clave primaria
ALTER TABLE dbo.sensores_paciente
ADD CONSTRAINT PK_sensores_paciente
PRIMARY KEY (paciente_id, reading_ts);
GO

-- Volver a habilitar CDC
EXEC sys.sp_cdc_enable_table
    @source_schema = 'dbo',
    @source_name = 'sensores_paciente',
    @role_name = NULL,
    @supports_net_changes = 0;
GO