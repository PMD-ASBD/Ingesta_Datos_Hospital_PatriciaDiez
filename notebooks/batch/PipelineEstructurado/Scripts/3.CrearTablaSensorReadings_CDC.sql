/* ============================================================
   Tabla dbo.sensor_readings con CDC activado
   ============================================================ */

IF DB_ID('hospital') IS NULL
    CREATE DATABASE hospital;
GO

ALTER DATABASE hospital SET ALLOW_SNAPSHOT_ISOLATION ON;
GO

USE hospital;
GO

IF OBJECT_ID('dbo.sensor_readings', 'U') IS NULL
BEGIN
    CREATE TABLE dbo.sensor_readings (
        reading_id INT IDENTITY(1,1) PRIMARY KEY,
        paciente_id INT NOT NULL,
        reading_timestamp DATETIME NOT NULL,
        ecg_signal FLOAT NOT NULL,
        pulse_rate INT NOT NULL
    );
END
GO

-- Activar CDC en la base de datos
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'hospital') = 0
    EXEC sys.sp_cdc_enable_db;
GO

-- Activar CDC en la tabla sensor_readings
IF NOT EXISTS (
    SELECT 1
    FROM cdc.change_tables
    WHERE source_object_id = OBJECT_ID('dbo.sensor_readings')
)
BEGIN
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'sensor_readings',
        @role_name            = NULL,
        @capture_instance     = N'dbo_sensor_readings',
        @supports_net_changes = 1;
END
GO

-- Comprobaciones
SELECT name, is_cdc_enabled
FROM sys.databases
WHERE name = 'hospital';

SELECT name, is_tracked_by_cdc
FROM sys.tables
WHERE name = 'sensor_readings';

SELECT capture_instance, start_lsn
FROM cdc.change_tables
WHERE source_object_id = OBJECT_ID('dbo.sensor_readings');
GO
