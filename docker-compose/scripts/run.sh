#!/usr/bin/env bash
# Arranca el entorno y espera a que todos los contenedores estén listos y sanos. No crea
# tablas, buckets ni topics: cada caso de uso crea los suyos.
#
#   ./scripts/run.sh
#
# Los datos de partida del caso hospital se crean aparte, si se quieren, con
# make init-caso (scripts/inicializar_caso.sh).
#
# Si existe scripts/verify.sh (uso interno; no se publica para los alumnos), inicializa el
# caso, que las comprobaciones necesitan, y termina ejecutándolo con los argumentos de run.sh.
#
# Sale con código 0 si no hubo avisos (o, con verify.sh, si todas las comprobaciones pasan).
set -euo pipefail
cd "$(dirname "$0")/.."

MAX_ESPERA=300

avisos=0
aviso() {
    echo "[AVISO] $1"
    avisos=$((avisos + 1))
}

echo "== Levantando contenedores (la primera vez construye las imágenes y tarda) =="
docker compose up -d

echo "== Esperando a que los servicios estén sanos (máximo ${MAX_ESPERA}s) =="
limite=$((SECONDS + MAX_ESPERA))
while :; do
    pendientes=$(docker compose ps -a --format '{{.Service}} {{.State}} {{.Health}}' |
        awk '$1 == "airflow-init" { next } $2 != "running" || $3 == "starting" || $3 == "unhealthy"' |
        awk '{print $1}' | paste -sd' ' -)
    [ -z "$pendientes" ] && break
    if [ "$SECONDS" -ge "$limite" ]; then
        aviso "Siguen sin estar listos: $pendientes"
        break
    fi
    sleep 5
done

echo "== Esperando a que SQL Server acepte conexiones =="
# El contenedor figura como arrancado antes de que SQL Server acepte conexiones.
# La contraseña se toma del propio contenedor para no repetirla aquí.
limite=$((SECONDS + 120))
until docker compose exec -T sqlserver sh -c \
        '/opt/mssql-tools18/bin/sqlcmd -S localhost -U sa -P "$MSSQL_SA_PASSWORD" -C -Q "SELECT 1"' \
        >/dev/null 2>&1; do
    if [ "$SECONDS" -ge "$limite" ]; then
        aviso "SQL Server no responde"
        break
    fi
    sleep 5
done

# Sin esto, los DAGs recién copiados a dags/ tardan en aparecer hasta que el
# dag-processor vuelve a recorrer la carpeta.
if compgen -G 'dags/*.py' >/dev/null; then
    echo "== Registrando los DAGs de dags/ =="
    docker compose exec -T airflow-scheduler airflow dags reserialize >/dev/null 2>&1 ||
        aviso "No se pudieron registrar los DAGs"
fi

if [ -x scripts/verify.sh ]; then
    ./scripts/inicializar_caso.sh || aviso "No se pudieron crear los datos de partida del caso"
    exec ./scripts/verify.sh "$@"
fi

echo
docker compose ps --format 'table {{.Service}}\t{{.Status}}'
echo
if [ "$avisos" -eq 0 ]; then
    echo "RESULTADO: entorno en marcha"
else
    echo "RESULTADO: entorno en marcha con $avisos aviso(s); revisa las líneas [AVISO]"
    exit 1
fi
