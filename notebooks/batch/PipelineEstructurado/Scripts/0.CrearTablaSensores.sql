/* ============================================================
   Tabla de origen dbo.sensores_paciente (caso hospital)
   - Lecturas de temperatura por paciente
   - CDC activado para la ingesta incremental (diapositiva 10)
   Requisitos: SQL Server 2019/2022 Developer o Enterprise
               y SQL Server Agent en marcha (MSSQL_AGENT_ENABLED=true)
   ============================================================ */

IF DB_ID('hospital') IS NULL
    CREATE DATABASE hospital;
GO
USE hospital;
GO

/* ---------- 1. Tabla ---------- */
IF OBJECT_ID('dbo.sensores_paciente') IS NULL
BEGIN
    CREATE TABLE dbo.sensores_paciente (
        paciente_id   INT           NOT NULL,
        reading_ts    DATETIME2(0)  NOT NULL,
        reading_date  DATE          NOT NULL,
        temperatura   FLOAT  NULL,      -- °C
        CONSTRAINT PK_sensores_paciente PRIMARY KEY (paciente_id, reading_ts)
        -- Si existe dbo.patients, se puede añadir la relación:
        -- , CONSTRAINT FK_sensores_paciente_patients
        --     FOREIGN KEY (paciente_id) REFERENCES dbo.patients (paciente_id)
    );

    -- Índice para las lecturas por punto de control (WHERE reading_ts > ...)
    CREATE INDEX IX_sensores_paciente_reading_ts
        ON dbo.sensores_paciente (reading_ts) INCLUDE (temperatura);
END
GO

/* ---------- 2. Activar CDC ---------- */
IF (SELECT is_cdc_enabled FROM sys.databases WHERE name = 'hospital') = 0
    EXEC sys.sp_cdc_enable_db;
GO

IF NOT EXISTS (SELECT 1 FROM cdc.change_tables
               WHERE source_object_id = OBJECT_ID('dbo.sensores_paciente'))
    EXEC sys.sp_cdc_enable_table
        @source_schema        = N'dbo',
        @source_name          = N'sensores_paciente',
        @role_name            = NULL,        -- sin rol de acceso restringido
        @capture_instance     = N'dbo_sensores_paciente',
        @supports_net_changes = 1;           -- posible porque la tabla tiene PK
GO
-- Crea la tabla de cambios cdc.dbo_sensores_paciente_CT, la que lee 04_sensores_cdc.py


/* ---------- 3. Comprobaciones ---------- */
SELECT COUNT(*) AS filas, MIN(reading_ts) AS desde, MAX(reading_ts) AS hasta,
       SUM(CASE WHEN temperatura NOT BETWEEN 35 AND 38 THEN 1 ELSE 0 END) AS anomalas
FROM dbo.sensores_paciente;

SELECT sys.fn_cdc_get_min_lsn('dbo_sensores_paciente') AS lsn_min,
       sys.fn_cdc_get_max_lsn()                         AS lsn_max;

-- Cambios capturados (las inserciones iniciales aparecen con __$operation = 2)
SELECT TOP (10) __$start_lsn, __$operation, paciente_id, reading_ts, temperatura
FROM cdc.dbo_sensores_paciente_CT
ORDER BY __$start_lsn DESC;

SELECT paciente_id, reading_ts, reading_date, temperatura
FROM dbo.sensores_paciente
WHERE paciente_id IN (7, 14, 21, 28, 35, 42)
ORDER BY paciente_id;


GO

