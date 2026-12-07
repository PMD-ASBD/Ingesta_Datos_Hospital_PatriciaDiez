# Tareas del entorno. Se ejecuta desde docker-compose/.
#
#   make run                      levanta, inicializa y verifica (scripts/run.sh)
#   make init-caso                crea los datos de partida del caso hospital (opcional)
#   make load-notebooks           instala los notebooks de ../notebooks en Jupyter
#   make reset                    para el entorno y borra lo generado
#
# run acepta argumentos para run.sh: make run ARGS=--e2e

ARGS ?=

# Copias de DAGs y jobs que debe borrar make reset; dags.mk las define si existe
COPIAS_DAGS :=
COPIAS_SPARK :=
-include dags.mk

# Muchos ficheros de minio-data/ son de root, porque los crean los contenedores, así que
# se borran desde un contenedor en lugar de con rm en el host.
IMAGEN_LIMPIEZA := alpine:3.20@sha256:d9e853e87e55526f6b2917df91a2115c36dd7c696a35be12163d44e6e2a4b6bc

.PHONY: run init-caso load-notebooks reset

run:
	./scripts/run.sh $(ARGS)

# Buckets, CSV de ejemplo, topic y base hospital. Con el entorno en marcha; idempotente.
init-caso:
	./scripts/inicializar_caso.sh

# Copia los notebooks originales de ../notebooks a notebooks/, que Jupyter monta como work/.
# Sobrescribe las copias que ya existan, así que los cambios definitivos se hacen en ../notebooks.
load-notebooks:
	mkdir -p notebooks
	cp -r ../notebooks/* notebooks/


# Para el entorno y borra todo lo que se genera al arrancar: tablas y CSV de MinIO, logs,
# estado de las tareas, airflow.cfg y cachés. No borra los DAGs ni los jobs propios. config/ y
# plugins/ se borran si quedan vacías: airflow-init las recrea con el propietario correcto.
# dags/ y notebooks/ se mantienen por su .gitkeep. Los notebooks copiados se conservan. Los volúmenes de Docker (Kafka, Postgres y SQL Server) también;
# para borrarlos, usa `docker compose down -v`.
reset:
	docker compose down --remove-orphans
	docker run --rm -v "$(CURDIR):/entorno" -w /entorno $(IMAGEN_LIMPIEZA) sh -c ' \
		rm -rf logs minio-data spark-data config/airflow.cfg notebooks/.ipynb_checkpoints && \
		rm -f $(COPIAS_DAGS) $(COPIAS_SPARK) && \
		find . -type d -name __pycache__ -prune -exec rm -rf {} + && \
		{ rmdir config plugins 2>/dev/null || true; }'
