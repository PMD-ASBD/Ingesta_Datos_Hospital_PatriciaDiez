/* ============================================================
   Genera lecturas ficticias en dbo.sensores_paciente
   - Una lectura cada @intervalo_min minutos por paciente
   - Continúa desde la última reading_ts; se puede ejecutar varias veces
   - Sin NEWID() ni JOIN que dupliquen filas: no repite (paciente_id, reading_ts)
   Requiere: 0.CrearTablaPacientes.sql y 0.CrearTablaSensores.sql
   ============================================================ */
USE hospital;
GO

DECLARE @dias          INT = 7;    -- días hacia atrás si la tabla está vacía
DECLARE @intervalo_min INT = 15;   -- minutos entre lecturas
DECLARE @pct_anomalas  INT = 3;    -- % de lecturas fuera de 35–38 °C
DECLARE @pct_nulos     INT = 1;    -- % de lecturas sin temperatura

/* Hora actual redondeada al intervalo */
DECLARE @hasta DATETIME2(0) = DATEADD(MINUTE,
        (DATEDIFF(MINUTE, '2000-01-01', SYSDATETIME()) / @intervalo_min) * @intervalo_min,
        CAST('2000-01-01' AS DATETIME2(0)));

/* Punto de partida: la siguiente lectura tras la última guardada */
DECLARE @desde DATETIME2(0);
SELECT @desde = DATEADD(MINUTE, @intervalo_min, MAX(reading_ts)) FROM dbo.sensores_paciente;
SET @desde = ISNULL(@desde,
             DATEADD(DAY, -@dias, CAST(CAST(SYSDATETIME() AS DATE) AS DATETIME2(0))));

DECLARE @huecos INT = DATEDIFF(MINUTE, @desde, @hasta) / @intervalo_min + 1;

IF @huecos <= 0
BEGIN
    PRINT 'No hay lecturas nuevas que generar: la tabla ya está al día.';
    RETURN;
END

;WITH num AS (
    SELECT TOP (@huecos) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1 AS k
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
),
lecturas AS (
    SELECT p.paciente_id,
           DATEADD(MINUTE, @intervalo_min * n.k, @desde)                         AS reading_ts,
           ABS(CHECKSUM(p.paciente_id, n.k, @desde)) % 1000                      AS azar,
           ABS(CHECKSUM(n.k, p.paciente_id * 7, @desde)) % 1000                  AS ruido,
           ABS(CHECKSUM(p.paciente_id * 13)) % 10                                AS basal   -- temperatura propia de cada paciente
    FROM dbo.pacientes AS p
    CROSS JOIN num AS n
)
INSERT INTO dbo.sensores_paciente (paciente_id, reading_ts, reading_date, temperatura)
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
       END AS DECIMAL(4,1))
FROM lecturas AS l
WHERE l.reading_ts <= @hasta
  AND NOT EXISTS (SELECT 1 FROM dbo.sensores_paciente s
                  WHERE s.paciente_id = l.paciente_id
                    AND s.reading_ts  = l.reading_ts);

PRINT CONCAT('Insertadas ', @@ROWCOUNT, ' lecturas entre ',
             CONVERT(VARCHAR(19), @desde, 120), ' y ', CONVERT(VARCHAR(19), @hasta, 120));
GO

/* ---------- Comprobación ---------- */
SELECT COUNT(*)                     AS lecturas,
       COUNT(DISTINCT paciente_id)  AS pacientes,
       MIN(reading_ts)              AS desde,
       MAX(reading_ts)              AS hasta,
       SUM(CASE WHEN temperatura IS NULL THEN 1 ELSE 0 END)              AS sin_lectura,
       SUM(CASE WHEN temperatura NOT BETWEEN 35 AND 38 THEN 1 ELSE 0 END) AS anomalas
FROM dbo.sensores_paciente;

-- Debe devolver 0 filas
SELECT paciente_id, reading_ts, COUNT(*) AS n
FROM dbo.sensores_paciente
GROUP BY paciente_id, reading_ts
HAVING COUNT(*) > 1;
GO