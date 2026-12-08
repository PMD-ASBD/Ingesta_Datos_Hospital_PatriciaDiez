/* ============================================================
   Inserción de datos simulados en dbo.sensor_readings
   ============================================================ */

USE hospital;
GO

INSERT INTO dbo.sensor_readings (paciente_id, reading_timestamp, ecg_signal, pulse_rate)
VALUES
-- Valores normales
(101, GETDATE(), 0.85, 72),
(102, GETDATE(), 0.90, 80),
(103, GETDATE(), 0.78, 65),

-- Valores anómalos (pulso < 40)
(104, GETDATE(), 0.88, 35),
(105, GETDATE(), 0.92, 38),

-- Valores anómalos (pulso > 180)
(106, GETDATE(), 0.95, 190),
(107, GETDATE(), 0.87, 200);
GO

SELECT * FROM dbo.sensor_readings ORDER BY reading_id;

SELECT __$start_lsn, __$seqval, __$operation,
       reading_id, paciente_id, reading_timestamp, ecg_signal, pulse_rate
FROM cdc.dbo_sensor_readings_CT
ORDER BY __$start_lsn DESC, __$seqval DESC;
GO
