#!/usr/bin/env bash
# Datos de partida del caso hospital: buckets hospital y spark con un CSV de ejemplo en
# MinIO, el topic sensores-pacientes en Kafka y la base hospital en SQL Server.
#
#   make init-caso      (o ./scripts/inicializar_caso.sh), con el entorno en marcha
#
# Es opcional: make run no lo ejecuta, salvo en el repositorio del profesorado, donde
# verify.sh lo necesita. Es idempotente y no toca datos existentes.
set -euo pipefail
cd "$(dirname "$0")/.."

TOPIC=sensores-pacientes

echo "== Inicializando MinIO y Kafka (idempotente) =="
docker compose exec -T airflow-scheduler python - < scripts/inicializar.py
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic "$TOPIC" --partitions 3 --replication-factor 1

echo "== Inicializando SQL Server (idempotente) =="
# La contraseña se toma del propio contenedor para no repetirla aquí.
docker compose exec -T sqlserver sh -c \
    '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -f 65001 -b -r0' \
    < scripts/init_sqlserver.sql >/dev/null
echo "Aplicado scripts/init_sqlserver.sql"
