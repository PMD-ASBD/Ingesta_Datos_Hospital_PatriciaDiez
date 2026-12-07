
"""Sube a MinIO ficheros CSV de presión arterial y frecuencia respiratoria.
 
Columnas: presión arterial (sistólica/diastólica) y frecuencia respiratoria.
Algunos valores son imposibles a propósito, para comprobar que la capa silver
los descarta.
"""
import csv
import io
import random
import time
from datetime import datetime, timezone
 
from minio import Minio
 
BUCKET = "spark"
CARPETA = "presion_frecuencia"   # la que lee PipelineSemiestructurado; no mira subcarpetas
FICHEROS = 4
FILAS = 10                    # filas por fichero
PAUSA_SEG = 1                 # entre ficheros
MAX_ID_PACIENTE = 100
PROB_ERROR = 0.1              # probabilidad de valor fuera de rango (por medida)
 
cliente = Minio("localhost:9000", access_key="minioadmin", secret_key="minioadmin123",
                secure=False)
 
if not cliente.bucket_exists(BUCKET):
    cliente.make_bucket(BUCKET)
    print(f"Bucket '{BUCKET}' creado.")
 
 
def presion_arterial():
    """Devuelve (sistólica, diastólica) en mmHg.
 
    Correcta: sistólica 90-180, diastólica 50-110 y siempre menor que la sistólica.
    Anómala: valores negativos, nulos o desorbitados, o diastólica >= sistólica.
    """
    if random.random() < PROB_ERROR:
        tipo = random.choice(["negativa", "extrema", "invertida"])
        if tipo == "negativa":
            return random.randint(-200, 0), random.randint(-150, 0)
        if tipo == "extrema":
            return random.randint(300, 500), random.randint(200, 400)
        # invertida: diastólica mayor o igual que la sistólica
        sistolica = random.randint(60, 120)
        return sistolica, random.randint(sistolica, sistolica + 60)
 
    sistolica = random.randint(90, 180)
    diastolica = random.randint(50, min(110, sistolica - 20))
    return sistolica, diastolica
 
 
def frecuencia_respiratoria():
    """Respiraciones por minuto. Correcta: 10-30. Anómala: <=0 o >80."""
    if random.random() < PROB_ERROR:
        if random.random() < 0.5:
            return random.randint(-20, 0)
        return random.randint(81, 200)
    return random.randint(10, 30)
 
 
for i in range(FICHEROS):
    salida = io.StringIO()
    escritor = csv.writer(salida, lineterminator="\n")
    escritor.writerow([
        "paciente_id",
        "presion_sistolica", "presion_diastolica", "frecuencia_respiratoria",
        "timestamp",
    ])
    for _ in range(FILAS):
        sistolica, diastolica = presion_arterial()
        escritor.writerow([
            random.randint(1, MAX_ID_PACIENTE),
            sistolica,
            diastolica,
            frecuencia_respiratoria(),
            datetime.now(timezone.utc).isoformat(),
        ])
 
    marca = datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
    nombre = f"{CARPETA}/datos_{marca}_{i}.csv"
    datos = salida.getvalue().encode()
    cliente.put_object(BUCKET, nombre, io.BytesIO(datos), len(datos), content_type="text/csv")
    print(f"Archivo CSV subido a s3a://{BUCKET}/{nombre}")
 
    if i < FICHEROS - 1:
        time.sleep(PAUSA_SEG)