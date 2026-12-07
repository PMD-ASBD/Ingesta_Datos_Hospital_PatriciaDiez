-- esta consulta te permitirá ver como evolucionan las tablas CDC conforme se hacen inserciones
use hospital;


SELECT CHANGE_TRACKING_CURRENT_VERSION()

SELECT * FROM cdc.change_tables
WHERE source_object_id = OBJECT_ID('dbo.sensores_paciente')


SELECT  __$start_lsn, COUNT(__$seqval) AS N_peracion  FROM cdc.dbo_sensores_paciente_CT  GROUP BY __$start_lsn

SELECT * FROM cdc.dbo_sensores_paciente_CT
