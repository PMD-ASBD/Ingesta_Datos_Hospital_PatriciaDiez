USE hospital;

ALTER TABLE dbo.sensores_paciente
    ADD spo2 FLOAT NULL;  -- % de saturación de oxígeno en sangre