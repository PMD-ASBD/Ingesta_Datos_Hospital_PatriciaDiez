/* ============================================================
   Genera pacientes ficticios en dbo.pacientes
   - Una fila por paciente_id: sin NEWID() ni JOIN, no puede duplicar claves
   - Continúa desde el último paciente_id; se puede ejecutar varias veces
   ============================================================ */
USE hospital;
GO

DECLARE @n           INT = 100;   -- pacientes nuevos
DECLARE @pct_errores INT = 10;    -- % con email o edad no válidos
DECLARE @desde       INT;
SELECT @desde = ISNULL(MAX(paciente_id), 0) FROM dbo.pacientes;
DECLARE @semilla     INT = @desde + DATEPART(SECOND, SYSDATETIME());

;WITH ids AS (
    SELECT TOP (@n) @desde + ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) AS paciente_id
    FROM sys.all_objects a CROSS JOIN sys.all_objects b
),
v AS (   -- valores "aleatorios" deterministas: dependen solo de paciente_id
    SELECT paciente_id,
           ABS(CHECKSUM(paciente_id * 31 + @semilla)) % 20  AS i_nom,
           ABS(CHECKSUM(paciente_id * 17 + @semilla)) % 15  AS i_ape,
           ABS(CHECKSUM(paciente_id * 13 + @semilla)) % 10  AS i_his,
           18 + ABS(CHECKSUM(paciente_id * 7 + @semilla)) % 78 AS edad,
           ABS(CHECKSUM(paciente_id * 3 + @semilla)) % 100  AS dado_error,
           paciente_id % 6                                  AS tipo_error
    FROM ids
),
p AS (
    SELECT paciente_id, edad, dado_error, tipo_error,
           CHOOSE(i_nom + 1, N'Lucía',N'Hugo',N'Martina',N'Mateo',N'Sofía',N'Pablo',N'Julia',
                  N'Daniel',N'Carmen',N'Álvaro',N'Elena',N'Javier',N'Paula',N'Marcos',N'Alba',
                  N'Sergio',N'Noa',N'Irene',N'Raúl',N'Nerea')                         AS nombre,
           CHOOSE(i_nom + 1, 'lucia','hugo','martina','mateo','sofia','pablo','julia',
                  'daniel','carmen','alvaro','elena','javier','paula','marcos','alba',
                  'sergio','noa','irene','raul','nerea')                              AS nom_ascii,
           CHOOSE(i_nom + 1, N'Femenino',N'Masculino',N'Femenino',N'Masculino',N'Femenino',
                  N'Masculino',N'Femenino',N'Masculino',N'Femenino',N'Masculino',N'Femenino',
                  N'Masculino',N'Femenino',N'Masculino',N'Femenino',N'Masculino',N'No binario',
                  N'Femenino',N'Masculino',N'Femenino')                               AS genero,
           CHOOSE(i_ape + 1, N'García',N'Martínez',N'López',N'Sánchez',N'Pérez',N'Gómez',N'Ruiz',
                  N'Díaz',N'Moreno',N'Muñoz',N'Romero',N'Navarro',N'Torres',N'Ramos',N'Gil') AS apellido,
           CHOOSE(i_ape + 1, 'garcia','martinez','lopez','sanchez','perez','gomez','ruiz',
                  'diaz','moreno','munoz','romero','navarro','torres','ramos','gil')  AS ape_ascii,
           CHOOSE(i_his + 1,
                  N'Sin antecedentes relevantes.',
                  N'Hipertensión arterial en tratamiento.',
                  N'Diabetes tipo 2. Control trimestral.',
                  N'Postoperatorio de cirugía cardíaca.',
                  N'Asma leve. Alergia a la penicilina.',
                  N'Insuficiencia cardíaca. Seguimiento tras el alta.',
                  N'EPOC. Oxigenoterapia domiciliaria.',
                  N'Neumonía reciente. Control de temperatura.',
                  N'Arritmia. Monitorización continua.',
                  N'Infección urinaria en tratamiento antibiótico.')                  AS historia
    FROM v
)
INSERT INTO dbo.pacientes (paciente_id, nombre, edad, genero, email, historia_medica)
SELECT p.paciente_id,
       p.nombre + N' ' + p.apellido,
       CASE WHEN p.dado_error < @pct_errores AND p.tipo_error = 3 THEN -1 - p.edad / 10  -- negativa
            WHEN p.dado_error < @pct_errores AND p.tipo_error = 4 THEN 120 + p.edad     -- imposible
            WHEN p.dado_error < @pct_errores AND p.tipo_error = 5 THEN NULL             -- sin edad
            ELSE p.edad END,
       p.genero,
       CASE WHEN p.dado_error < @pct_errores AND p.tipo_error = 0
                THEN CONCAT(p.nom_ascii, '.', p.ape_ascii, p.paciente_id, 'example.com') -- sin @
            WHEN p.dado_error < @pct_errores AND p.tipo_error = 1 THEN ''                -- vacío
            WHEN p.dado_error < @pct_errores AND p.tipo_error = 2 THEN NULL              -- sin email
            ELSE CONCAT(p.nom_ascii, '.', p.ape_ascii, p.paciente_id, '@example.com') END,
       p.historia
FROM p
WHERE NOT EXISTS (SELECT 1 FROM dbo.pacientes x WHERE x.paciente_id = p.paciente_id);

PRINT CONCAT('Insertados ', @@ROWCOUNT, ' pacientes a partir de paciente_id ', @desde + 1);
GO

/* ---------- Comprobación ---------- */
SELECT COUNT(*) AS total, MAX(paciente_id) AS ultimo_id,
       SUM(CASE WHEN email IS NULL OR email NOT LIKE '%_@_%._%' THEN 1 ELSE 0 END) AS email_no_valido,
       SUM(CASE WHEN edad IS NULL OR edad NOT BETWEEN 0 AND 120 THEN 1 ELSE 0 END) AS edad_no_valida
FROM dbo.pacientes;
GO