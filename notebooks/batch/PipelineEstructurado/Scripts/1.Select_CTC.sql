-- esta consulta te permitirá ver como evolucionan las tablas CT conforme se hacen inserciones
use hospital;

SELECT CHANGE_TRACKING_CURRENT_VERSION()

select * from sys.change_tracking_tables
where object_id=OBJECT_ID('dbo.pacientes');

SELECT *
FROM CHANGETABLE(CHANGES dbo.pacientes, 0) CT;
