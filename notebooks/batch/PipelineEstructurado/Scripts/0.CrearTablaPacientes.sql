/* ============================================================
   Tabla de origen dbo.pacientes (caso hospital)
   - Change Tracking activado para la ingesta incremental (diapositiva 9)
   - 50 pacientes ficticios (paciente_id 1..50, los mismos que en
     dbo.sensores_paciente)
   - 6 pacientes con errores de calidad a propósito para la cuarentena
   Ejecutar ANTES de 0.CrearTablaSensores.sql si se activa la FK.
   ============================================================ */

IF DB_ID('hospital') IS NULL
    CREATE DATABASE hospital;
GO

/* ---------- 1. Change Tracking en la base de datos ---------- */
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_databases
               WHERE database_id = DB_ID('hospital'))
    ALTER DATABASE hospital
        SET CHANGE_TRACKING = ON (CHANGE_RETENTION = 7 DAYS, AUTO_CLEANUP = ON);
GO

-- Recomendado: lecturas coherentes de CHANGETABLE mientras se modifican datos
ALTER DATABASE hospital SET ALLOW_SNAPSHOT_ISOLATION ON;
GO

USE hospital;
GO

/* ---------- 2. Tabla ----------
   Sin restricciones CHECK en email ni edad: la política de calidad
   se aplica en Silver, y los datos erróneos deben llegar al pipeline. */
IF OBJECT_ID('dbo.pacientes') IS NULL
    CREATE TABLE dbo.pacientes (
        paciente_id      INT            NOT NULL,
        nombre           NVARCHAR(100)  NULL,
        edad             INT            NULL,
        genero           NVARCHAR(20)   NULL,
        email            NVARCHAR(255)  NULL,
        historia_medica  NVARCHAR(MAX)  NULL,
        CONSTRAINT PK_pacientes PRIMARY KEY (paciente_id)   -- obligatoria para Change Tracking
    );
GO

/* ---------- 3. Change Tracking en la tabla ---------- */
IF NOT EXISTS (SELECT 1 FROM sys.change_tracking_tables
               WHERE object_id = OBJECT_ID('dbo.pacientes'))
    ALTER TABLE dbo.pacientes
        ENABLE CHANGE_TRACKING WITH (TRACK_COLUMNS_UPDATED = OFF);
GO

/* ---------- 4. Datos de ejemplo (ficticios) ---------- */
-- "Ejecuta el bloque siguiente únicamente si la tabla dbo.pacientes no contiene ninguna fila."
IF NOT EXISTS (SELECT 1 FROM dbo.pacientes)
BEGIN
    DECLARE @nombres TABLE (i INT, nombre NVARCHAR(30), ascii VARCHAR(30));
    INSERT INTO @nombres VALUES
        (0, N'Lucía',   'lucia'),   (1, N'Hugo',    'hugo'),
        (2, N'Martina', 'martina'), (3, N'Mateo',   'mateo'),
        (4, N'Sofía',   'sofia'),   (5, N'Pablo',   'pablo'),
        (6, N'Julia',   'julia'),   (7, N'Daniel',  'daniel'),
        (8, N'Carmen',  'carmen'),  (9, N'Álvaro',  'alvaro');

    DECLARE @apellidos TABLE (i INT, apellido NVARCHAR(30), ascii VARCHAR(30));
    INSERT INTO @apellidos VALUES
        (0, N'García',   'garcia'),   (1, N'Martínez', 'martinez'),
        (2, N'López',    'lopez'),    (3, N'Sánchez',  'sanchez'),
        (4, N'Pérez',    'perez'),    (5, N'Gómez',    'gomez'),
        (6, N'Ruiz',     'ruiz');

    DECLARE @historias TABLE (i INT, texto NVARCHAR(200));
    INSERT INTO @historias VALUES
        (0, N'Sin antecedentes relevantes.'),
        (1, N'Hipertensión arterial en tratamiento.'),
        (2, N'Diabetes tipo 2. Control trimestral.'),
        (3, N'Postoperatorio de cirugía cardíaca.'),
        (4, N'Asma leve. Alergia a la penicilina.'),
        (5, N'Insuficiencia cardíaca. Seguimiento tras el alta.');

    WITH n AS (
        SELECT TOP (50) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS id
        FROM sys.all_objects
    )
    INSERT INTO dbo.pacientes (paciente_id, nombre, edad, genero, email, historia_medica)
    SELECT n.id,
           nm.nombre + N' ' + ap.apellido,
           20 + (n.id * 37) % 70,                                    -- 20 a 89 años
           CASE WHEN n.id % 2 = 0 THEN N'Femenino' ELSE N'Masculino' END,
           CONCAT(nm.ascii, '.', ap.ascii, n.id, '@example.com'),
           h.texto
    FROM n
    JOIN @nombres   nm ON nm.i = n.id % 10
    JOIN @apellidos ap ON ap.i = n.id % 7
    JOIN @historias h  ON h.i  = n.id % 6;

    /* Errores de calidad a propósito: estos 6 pacientes deben ir a cuarentena */
    UPDATE dbo.pacientes SET email = N'sin-arroba.example.com' WHERE paciente_id = 7;
    UPDATE dbo.pacientes SET email = N''                       WHERE paciente_id = 14;
    UPDATE dbo.pacientes SET email = NULL                      WHERE paciente_id = 21;
    UPDATE dbo.pacientes SET edad  = -3                        WHERE paciente_id = 28;
    UPDATE dbo.pacientes SET edad  = 134                       WHERE paciente_id = 35;
    UPDATE dbo.pacientes SET edad  = NULL                      WHERE paciente_id = 42;
END
GO

/* ---------- 5. Comprobaciones ---------- */
SELECT COUNT(*) AS pacientes,
       SUM(CASE WHEN email IS NULL OR email NOT LIKE '%_@_%._%'
                THEN 1 ELSE 0 END)                                 AS email_no_valido,
       SUM(CASE WHEN edad IS NULL OR edad NOT BETWEEN 0 AND 120
                THEN 1 ELSE 0 END)                                 AS edad_no_valida
FROM dbo.pacientes;

SELECT paciente_id, nombre, edad, email
FROM dbo.pacientes
WHERE paciente_id IN (7, 14, 21, 28, 35, 42)
ORDER BY paciente_id;

SELECT CHANGE_TRACKING_CURRENT_VERSION()                               AS version_actual,
       CHANGE_TRACKING_MIN_VALID_VERSION(OBJECT_ID('dbo.pacientes'))  AS version_minima;
GO