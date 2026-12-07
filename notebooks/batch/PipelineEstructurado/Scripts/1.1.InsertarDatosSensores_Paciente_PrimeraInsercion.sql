/* ============================================================
   Tabla de origen dbo.sensores_paciente (caso hospital)
   - Lecturas de temperatura por paciente
   ============================================================ */

USE hospital;
GO


/* ---------- 1. Datos de ejemplo ----------
   50 pacientes, una lectura cada 15 minutos durante los 7 últimos días
   (unas 33.600 filas). Alrededor de un 3 % de lecturas son anómalas
   (fuera de 35–38 °C) y un 1 % no tienen temperatura.                  */
IF NOT EXISTS (SELECT 1 FROM dbo.sensores_paciente)
BEGIN
    DECLARE @inicio DATETIME2(0) =
        DATEADD(DAY, -7, CAST(CAST(SYSDATETIME() AS DATE) AS DATETIME2(0)));

    WITH n AS (    -- tabla de números 0..9999 compatible con cualquier versión
        SELECT TOP (10000) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS i
        FROM sys.all_objects a CROSS JOIN sys.all_objects b
    ),
    lecturas AS (
        SELECT p.i + 1                                  AS paciente_id,
               DATEADD(MINUTE, 15 * t.i, @inicio)       AS reading_ts,
               ABS(CHECKSUM(NEWID())) % 1000            AS azar,
               ABS(CHECKSUM(NEWID())) % 1000            AS ruido
        FROM n AS p
        CROSS JOIN n AS t
        WHERE p.i < 50                -- pacientes
          AND t.i < 7 * 96            -- 96 lecturas al día
    )
    INSERT INTO dbo.sensores_paciente (paciente_id, reading_ts, reading_date, temperatura)
    SELECT paciente_id,
           reading_ts,
           CAST(reading_ts AS DATE),
           CASE
               WHEN azar < 10 THEN NULL                               -- sin lectura
               WHEN azar < 40 THEN 38.1 + (ruido % 25) / 10.0         -- fiebre (anómala)
               ELSE 36.0 + (ruido % 15) / 10.0                        -- normal 36,0–37,4
           END
    FROM lecturas;
END
GO

/* ---------- 2. Comprobaciones ---------- */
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