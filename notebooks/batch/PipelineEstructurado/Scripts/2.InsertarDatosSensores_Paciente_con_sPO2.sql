/* ============================================================
   Genera lecturas ficticias en dbo.sensores_paciente
   - Genera UN ÚNICO día completo (00:00 a 23:59) por ejecución
   - @dias = días hacia atrás desde hoy del día a generar (@dias = 7 -> hoy - 7)
   - Solo genera días posteriores a los ya existentes: si ya hay datos de
     hoy - @dias o posteriores, genera el día siguiente al último existente
   - Ejecutándolo varias veces se van añadiendo días consecutivos hasta hoy
   - Una lectura cada @intervalo_min minutos por paciente
   - Temperatura: valores normales, anómalos y nulos
   - SpO2: valores normales, anómalos (hipoxemia), inválidos (error de sensor) y nulos
   - Sin NEWID() ni JOIN que dupliquen filas: no repite (paciente_id, reading_ts)
   Requiere: 0.CrearTablaPacientes.sql, 0.CrearTablaSensores.sql y
             2.AlterTableSensores_Paciente_con_sPO2.sql
   ============================================================ */
USE hospital; 
GO

DECLARE @dias              INT = 7;   -- día a generar: hoy - @dias
DECLARE @intervalo_min     INT = 15;  -- minutos entre lecturas
DECLARE @pct_anomalas      INT = 3;   -- % de lecturas fuera de 35–38 °C
DECLARE @pct_nulos         INT = 1;   -- % de lecturas sin temperatura
DECLARE @pcspo2_nulos      INT = 1;   -- % de lecturas sin saturación de oxígeno
DECLARE @pcspo2_anomalos   INT = 2;   -- % de lecturas con SpO2 anormal (85–94 %)
DECLARE @pcspo2_invalidos  INT = 1;   -- % de lecturas con SpO2 imposible (0, >100, 127, 255)

IF @dias < 0
BEGIN
    PRINT '@dias no puede ser negativo.';
    RETURN;
END

DECLARE @hoy DATE = CAST(SYSDATETIME() AS DATE);

/* Día solicitado: hoy - @dias */
DECLARE @dia DATE = DATEADD(DAY, -@dias, @hoy);

/* Si ya hay datos de ese día o posteriores, se genera el día siguiente al último existente */
DECLARE @ultimo_dia DATE;
SELECT @ultimo_dia = CAST(MAX(reading_ts) AS DATE) FROM dbo.sensores_paciente;
IF @ultimo_dia IS NOT NULL AND @ultimo_dia >= @dia
    SET @dia = DATEADD(DAY, 1, @ultimo_dia);

IF @dia > @hoy
BEGIN
    PRINT 'No hay lecturas nuevas que generar: la tabla ya tiene datos hasta hoy.';
    RETURN;
END

/* Un único día completo: [@desde, @fin) */
DECLARE @desde DATETIME2(0) = CAST(@dia AS DATETIME2(0));
DECLARE @fin   DATETIME2(0) = DATEADD(DAY, 1, @desde);
DECLARE @hasta DATETIME2(0) = DATEADD(MINUTE, -@intervalo_min, @fin);

DECLARE @huecos INT = (DATEDIFF(MINUTE, @desde, @fin) + @intervalo_min - 1) / @intervalo_min;

;WITH num AS (
    SELECT TOP (@huecos) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS k
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
),
lecturas AS (
    SELECT p.paciente_id,
           DATEADD(MINUTE, @intervalo_min * n.k, @desde)                         AS reading_ts,
           -- Temperatura
           ABS(CHECKSUM(p.paciente_id, n.k, @desde)) % 1000                      AS azar,
           ABS(CHECKSUM(n.k, p.paciente_id * 7, @desde)) % 1000                  AS ruido,
           ABS(CHECKSUM(p.paciente_id * 13)) % 10                                AS basal,   -- temperatura propia de cada paciente
           -- SpO2: semillas distintas para que sus nulos/anomalías no coincidan con los de temperatura
           ABS(CHECKSUM(p.paciente_id * 31, n.k, @desde, 'spo2')) % 1000         AS azar_spo2,
           ABS(CHECKSUM(n.k * 3, p.paciente_id * 11, @desde, 'spo2')) % 1000     AS ruido_spo2,
           ABS(CHECKSUM(p.paciente_id * 17)) % 4                                 AS basal_spo2  -- 0–3: SpO2 propia de cada paciente
    FROM dbo.pacientes AS p
    CROSS JOIN num AS n
)
INSERT INTO dbo.sensores_paciente (paciente_id, reading_ts, reading_date, temperatura, spo2)
SELECT l.paciente_id,
       l.reading_ts,
       CAST(l.reading_ts AS DATE),
       CAST(CASE
            WHEN l.azar < @pct_nulos * 10 THEN NULL                                   -- sin lectura
            WHEN l.azar < (@pct_nulos + @pct_anomalas) * 10 THEN
                 CASE WHEN l.ruido % 4 = 0
                      THEN 33.5 + (l.ruido % 15) / 10.0                               -- hipotermia 33,5–34,9
                      ELSE 38.1 + (l.ruido % 25) / 10.0 END                           -- fiebre 38,1–40,5
            ELSE 36.0 + l.basal / 10.0 + ((l.ruido % 7) - 3) / 10.0                  -- normal ~35,7–37,2
       END AS DECIMAL(4,1)),
       CAST(CASE
            WHEN l.azar_spo2 < @pcspo2_nulos * 10 THEN NULL                           -- sin lectura
            WHEN l.azar_spo2 < (@pcspo2_nulos + @pcspo2_anomalos) * 10
                 THEN 85 + l.ruido_spo2 % 10                                          -- hipoxemia 85–94
            WHEN l.azar_spo2 < (@pcspo2_nulos + @pcspo2_anomalos + @pcspo2_invalidos) * 10
                 THEN CHOOSE(1 + l.ruido_spo2 % 5, 0, 101, 110, 127, 255)             -- inválido (error de sensor)
            ELSE 96 + l.basal_spo2 + (l.ruido_spo2 % 3) - 1                           -- normal 95–100
       END AS DECIMAL(4,1))
FROM lecturas AS l
WHERE l.reading_ts < @fin
  AND NOT EXISTS (SELECT 1 FROM dbo.sensores_paciente s
                  WHERE s.paciente_id = l.paciente_id
                    AND s.reading_ts  = l.reading_ts);

PRINT CONCAT('Insertadas ', @@ROWCOUNT, ' lecturas para el día ',
             CONVERT(VARCHAR(10), @desde, 120), ' (',
             CONVERT(VARCHAR(19), @desde, 120), ' a ', CONVERT(VARCHAR(19), @hasta, 120), ')');
GO

/* ---------- Comprobación por día ---------- */
SELECT reading_date,
       COUNT(*)                     AS lecturas,
       COUNT(DISTINCT paciente_id)  AS pacientes,
       MIN(reading_ts)              AS desde,
       MAX(reading_ts)              AS hasta,
       SUM(CASE WHEN temperatura IS NULL THEN 1 ELSE 0 END)                    AS temp_sin_lectura,
       SUM(CASE WHEN temperatura NOT BETWEEN 35 AND 38 THEN 1 ELSE 0 END)       AS temp_anomalas,
       SUM(CASE WHEN spo2 IS NULL THEN 1 ELSE 0 END)                           AS spo2_sin_lectura,
       SUM(CASE WHEN spo2 > 0 AND spo2 < 95 THEN 1 ELSE 0 END)                 AS spo2_anomalas,
       SUM(CASE WHEN spo2 <= 0 OR spo2 > 100 THEN 1 ELSE 0 END)                AS spo2_invalidas
FROM dbo.sensores_paciente
GROUP BY reading_date
ORDER BY reading_date;

-- Debe devolver 0 filas
SELECT paciente_id, reading_ts, COUNT(*) AS n
FROM dbo.sensores_paciente
GROUP BY paciente_id, reading_ts
HAVING COUNT(*) > 1;
GO