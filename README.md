# Entorno de prácticas: ingesta de datos de un hospital

Este entorno simula la plataforma de datos de un hospital y es el punto de partida de
vuestro proyecto Big Data. Todo funciona en contenedores Docker dentro de tu ordenador.

Los datos llegan de tres orígenes y se guardan en un data lake con las capas bronze,
silver y gold:

- **SQL Server:** tablas de pacientes y de lecturas de sus sensores (temperatura y SpO2).
- **Ficheros CSV** en MinIO: presión arterial y frecuencia respiratoria.
- **Kafka:** lecturas continuas de sensores (ECG y respiraciones por minuto).

El repositorio incluye notebooks de ejemplo que llevan esos datos por las capas del data
lake. La parte central de esta guía explica [cómo usarlos](#notebooks) y
[cómo funciona cada paso de sus pipelines](#pipeline-de-datos-estructurados), para que
a partir de ellos diseñes tus propios pipelines en Airflow.

**Contenido**

- [Qué necesitas](#qué-necesitas)
- [Preparar el entorno en Windows](#preparar-el-entorno-en-windows)
- [Arrancar el entorno](#arrancar-el-entorno)
- [Servicios y puertos](#servicios-y-puertos)
- [Notebooks](#notebooks)
- [Pipeline de datos estructurados](#pipeline-de-datos-estructurados)
- [Pipeline de datos semiestructurados](#pipeline-de-datos-semiestructurados)
- [Generar datos](#generar-datos)
- [Parar el entorno](#parar-el-entorno)
- [Si algo falla](#si-algo-falla)
- [Entorno de desarrollo](#entorno-de-desarrollo)

## Qué necesitas

- **Docker** con Docker Compose v2. Comprueba que `docker compose version` responde.
- **make**, para las órdenes del entorno (`make run`, `make load-notebooks`…).
- **Python 3** y un editor, por ejemplo Visual Studio Code con la extensión de Python.
- **Al menos 16 GB de RAM.** El entorno ocupa unos 9 GB sin hacer nada.
- En **Windows**, usa WSL2 y ejecuta todas las órdenes desde la terminal de Ubuntu.

Los puertos de la tabla de servicios tienen que estar libres. Si tienes otro proyecto
Docker en marcha, páralo antes.

## Preparar el entorno en Windows

La opción recomendable es utilizar VS Code junto con Docker Desktop.

En **Docker Desktop**:

1. Instala Docker Desktop activando el motor WSL2 en su configuración general.
2. Activa la integración en Settings > Resources > WSL Integration.

En **VS Code**:

1. Instala la extensión de WSL.
2. Haz clic en el icono `><` de la esquina inferior izquierda de la ventana.
3. Selecciona la opción Conectar a WSL.

Una vez conectado, verás en esa esquina el nombre de tu distribución (por ejemplo,
WSL:Ubuntu) y la terminal integrada de VS Code ejecutará las órdenes directamente en
Linux, incluido `make`. Clona entonces el repositorio y ya puedes empezar.

## Arrancar el entorno

Desde la carpeta `docker-compose/`:

```bash
make run
```

Es lo mismo que `./scripts/run.sh`. La primera vez construye las imágenes y tarda
bastantes minutos. Cuando acabe, la última línea debe ser:

```
RESULTADO: entorno en marcha
```

Si ves `[AVISO]` en alguna línea, consulta [Si algo falla](#si-algo-falla).

## Servicios y puertos

| Servicio | Para qué sirve | Dirección | Acceso |
|---|---|---|---|
| Jupyter | Notebooks de las prácticas | http://localhost:8888 | Sin contraseña |
| Airflow | Lanzar y orquestar tus pipelines | http://localhost:8085 | Sin contraseña |
| MinIO (consola) | Ver los ficheros del data lake | http://localhost:9001 | `minioadmin` / `minioadmin123` |
| Spark Master | Estado del clúster | http://localhost:8080 | Sin contraseña |
| Spark Worker 1 | Estado del primer worker | http://localhost:8081 | Sin contraseña |
| Spark Worker 2 | Estado del segundo worker | http://localhost:8082 | Sin contraseña |
| Spark UI | Detalle de la sesión de un notebook | http://localhost:4040 (hasta 4050) | Solo con una sesión abierta |
| MinIO (API S3) | Acceso a los ficheros por programa | `localhost:9000` | `minioadmin` / `minioadmin123` |
| Kafka | Mensajes de los sensores | `localhost:9094` | Sin contraseña |
| SQL Server | Base de datos `hospital` | `localhost,1433` | `sa` / `Password1234%` |

Esas direcciones valen desde tu ordenador. **Dentro de un notebook** cada servicio se
llama por su nombre: `minio:9000`, `kafka:9092`, `sqlserver:1433` y
`spark://spark-master:7077`.

`make run` solo arranca los servicios y espera a que estén listos: no crea buckets,
bases de datos, tablas ni topics. Si adaptas el entorno a tu propio caso, crea los tuyos.

### Inicializar el caso hospital (opcional)

Para trabajar con el caso hospital de este repositorio, con el entorno en marcha y desde
`docker-compose/`:

```bash
make init-caso
```

Crea los datos de partida del caso:

- En MinIO, los buckets `hospital` (donde los notebooks guardan sus tablas) y `spark`,
  con un CSV de ejemplo en `spark/presion_frecuencia/` si no hay ninguno.
- En Kafka, el topic `sensores-pacientes`.
- En SQL Server, la base `hospital` con CDC activado y una tabla `dbo.pacientes` de
  ejemplo. Los notebooks la sustituyen por la suya con sus scripts SQL.

Se puede ejecutar todas las veces que quieras: no duplica ni borra nada. Solo hace falta
una vez, porque todo se conserva al parar el entorno con `docker compose stop`.

## Notebooks

### Instalarlos y abrirlos

Copia los notebooks al entorno, desde `docker-compose/`:

```bash
make load-notebooks
```

Los notebooks necesitan el bucket `hospital`: ejecuta antes
[`make init-caso`](#inicializar-el-caso-hospital-opcional), o créalo desde la consola de
MinIO (http://localhost:9001) con *Create Bucket*.

Después abre Jupyter (http://localhost:8888) y entra en la carpeta `work/`. Volver a
ejecutar la orden sobrescribe las copias de `work/`, y con ello los cambios que hayas
guardado en ellas: guarda tu trabajo con otro nombre o en otra carpeta.

| Carpeta en `work/` | Qué contiene |
|---|---|
| `batch/PipelineEstructurado/` | Ingesta de las tablas de SQL Server y su paso por bronze, silver y gold. Ver [Pipeline de datos estructurados](#pipeline-de-datos-estructurados). |
| `batch/PipelineSemiestructurado/` | Ingesta en bronze de los CSV de MinIO. Ver [Pipeline de datos semiestructurados](#pipeline-de-datos-semiestructurados). |

### Conectarte a SQL Server

Los notebooks de datos estructurados te piden ejecutar scripts SQL (están en
`notebooks/batch/PipelineEstructurado/Scripts/`). Hazlo con un cliente SQL, por ejemplo
la extensión *SQL Server (mssql)* de VS Code:

- Servidor: `localhost,1433`
- Usuario: `sa`
- Contraseña: `Password1234%`

## Pipeline de datos estructurados

Carpeta `notebooks/batch/PipelineEstructurado/`. Es el código de ejemplo de la
presentación *Spark para ingesta en batch de datos estructurados*: lee dos tablas de SQL
Server y las lleva por las capas bronze, silver y gold de un lakehouse Delta Lake
guardado en MinIO.

Los notebooks enseñan las técnicas una a una y terminan en `N3`, que junta todos los
pasos en un pipeline completo. Esta sección explica cómo usarlos y, sobre todo, qué hace
cada paso del pipeline: qué lee, qué escribe, de qué depende y qué pasa si se relanza.

### Arquitectura

```
SQL Server (base hospital)                    MinIO (bucket hospital), tablas Delta escritas con Spark

dbo.pacientes          ── Change Tracking ──►  bronze ──► silver ──┐
                                                                    ├──► gold
dbo.sensores_paciente  ── CDC ──────────────►  bronze ──► silver ──┘

                                               ops: puntos de control
```

- **Bronze** guarda los cambios tal como llegan del origen, sin tocarlos.
- **Silver** valida los cambios, aparta los no válidos a una tabla de cuarentena y
  mantiene una copia limpia y al día de cada tabla de origen.
- **Gold** aplica criterios clínicos y calcula indicadores por hora y por día.
- **ops** guarda hasta dónde se ha leído de cada tabla de origen.

### Cómo usar los notebooks

1. Arranca el entorno (`make run`) e instala los notebooks (`make load-notebooks`).
2. En Jupyter, abre `work/batch/PipelineEstructurado/`.
3. Sigue los notebooks en orden, de `N1.1` a `N3`. Cada uno es independiente: empieza
   creando las tablas de SQL Server y del data lake desde cero.
4. Cuando un notebook te pida ejecutar un script SQL, hazlo desde tu cliente SQL y
   vuelve al notebook. El orden importa: la mayoría de celdas esperan encontrar datos
   nuevos en SQL Server.
5. Si cambias un fichero `.py`, reinicia el kernel (Kernel → Restart Kernel) o usa la
   celda `%autoreload` que incluye `N3`, para que el notebook cargue la versión nueva.

> **Cuidado:** todos los notebooks empiezan con `borrar_lago()`, que borra **todo** el
> bucket `hospital`, incluidas las tablas que hayas creado tú para otros trabajos.

| Notebook | Qué aprendes | Scripts Python | Scripts SQL |
|---|---|---|---|
| `N1.1.Ingesta_No_CT_CDC` | Carga completa y carga por punto de control (`reading_ts`), y por qué esta última pierde datos | `00_setup_No__CT_CDC`, `01`, `02` | `0.*`, `1.1`, `1.2` |
| `N1.2.Ingesta_CON_CT_CDC` | Ingesta incremental con Change Tracking (pacientes) y CDC (sensores) | `00_setup_CON_CT_CDC`, `03`, `04` | `0.*`, `1.0`, `1.1`, `1.2` |
| `N2.Ingesta_CON_CT_CDC_EvolucionEsquema` | Qué pasa cuando cambia el esquema del origen: columna nueva (`mergeSchema`) y cambio de tipo (*type widening*) | `00_setup_CON_CT_CDC`, `04`, `05`, `06` | `0.*`, `2.AlterTable…con_sPO2`, `2.Insertar…con_sPO2`, `2.AlterTable…Widening` |
| `N3.PipelineDatos` | El pipeline completo: bronze, silver y gold | `00_setup_CON_CT_CDC`, `pipeline_bronze`, `pipeline_silver`, `pipeline_gold` | `0.*`, `2.AlterTable…con_sPO2`, `1.0`, `2.Insertar…con_sPO2` |

### Datos de origen

| Tabla | Columnas | Mecanismo incremental |
|---|---|---|
| `dbo.pacientes` | `paciente_id, nombre, edad, genero, email, historia_medica` | Change Tracking |
| `dbo.sensores_paciente` | `paciente_id, reading_ts, reading_date, temperatura` y, tras `2.AlterTable…con_sPO2`, `spo2` | CDC |

Scripts SQL de la carpeta `Scripts/`:

| Script | Qué hace |
|---|---|
| `0.CrearBDHospital.sql` | Crea la base `hospital`. |
| `0.BorrarTablas.sql` | Borra `dbo.pacientes` y `dbo.sensores_paciente` para empezar de cero. |
| `0.CrearTablaPacientes.sql` | Crea `dbo.pacientes` con Change Tracking y 50 pacientes, 6 de ellos con errores de calidad a propósito. |
| `0.CrearTablaSensores.sql` | Crea `dbo.sensores_paciente` (vacía) con CDC. |
| `1.0.InsertarDatosPacientes.sql` | Añade 100 pacientes nuevos, un 10 % con email o edad no válidos. Se puede repetir. |
| `1.1.InsertarDatosSensores_Paciente_PrimeraInsercion.sql` | Si la tabla está vacía, genera una lectura cada 15 minutos de los 50 pacientes durante los últimos 7 días. |
| `1.2.InsertarDatosSensores_Paciente_SegundaInsercion.sql` | Genera lecturas desde la última guardada hasta ahora. Se puede repetir. |
| `1.Select_CTC.sql`, `1.Select_CDC.sql` | Consultas para ver cómo evolucionan las tablas de Change Tracking y de CDC. |
| `2.AlterTableSensores_Paciente_con_sPO2.sql` | Añade la columna `spo2` a `dbo.sensores_paciente`. |
| `2.InsertarDatosSensores_Paciente_con_sPO2.sql` | Genera un día completo de lecturas con temperatura y SpO2 (valores normales, anómalos, imposibles y nulos). Cada ejecución añade el día siguiente. |
| `2.AlterTableSensores_Paciente_Widening.sql` | Cambia `paciente_id` de `INT` a `BIGINT`. Desactiva CDC durante el cambio y lo vuelve a activar. |

### Conceptos

#### Tablas por ruta, no por catálogo

Cada tabla Delta es una carpeta del bucket `hospital`. El código usa nombres lógicos
(`"bronze.sensores_paciente"`) y la función `ruta()` los convierte en rutas
(`s3a://hospital/bronze/sensores_paciente`).

¿Por qué no `hospital.bronze.tabla`? Los nombres de tres niveles necesitan un catálogo
persistente (Unity Catalog en Databricks o un metastore Hive). En este entorno no hay
metastore y el catálogo vive en memoria: las tablas creadas con `saveAsTable`
desaparecen al terminar la sesión, aunque los ficheros sigan en MinIO. Con rutas, Delta
Lake lee el esquema y el historial directamente del bucket.

#### Linaje y lote

Todas las tablas bronze llevan dos columnas de linaje:

- `_ingested_at`: la hora del lote, **la misma en todas las filas de una ingesta**.
- `_source_table`: la tabla de origen.

`_ingested_at` identifica el lote: silver procesa un lote buscando en bronze las filas
con ese `_ingested_at` exacto. Es la pieza que conecta las capas y la que tendrás que
pasar de una tarea a otra en Airflow.

#### Punto de control, Change Tracking y CDC

- **Punto de control por fecha** (`02`): trae las lecturas con `reading_ts` posterior a
  la última cargada. Es sencillo, pero no detecta lecturas que llegan tarde con una
  `reading_ts` antigua, ni actualizaciones, ni borrados.
- **Change Tracking** (`03`, pacientes): SQL Server anota qué filas cambiaron y en qué
  versión, pero no guarda los valores. Se piden los cambios desde la última versión
  procesada con `CHANGETABLE(CHANGES …)` y se cruzan con la tabla para obtener los
  valores actuales. Operaciones: `I` inserción, `U` actualización, `D` borrado.
- **CDC** (`04`, `05`, sensores): SQL Server guarda en `cdc.dbo_sensores_paciente_CT`
  cada cambio con sus valores, ordenado por LSN (`_lsn`, la transacción) y `_seqval`
  (el orden dentro de la transacción). Operaciones: `1` borrado, `2` inserción,
  `4` actualización. La `3` (valor anterior a una actualización) se descarta.

En los dos casos, la última versión o LSN procesado se guarda en `ops/ct_control` o
`ops/cdc_control`. Si ese punto ya no está disponible en SQL Server (porque caducó), o
no existe porque es la primera vez, el paso hace automáticamente una **carga completa**.

### El pipeline paso a paso

Es el flujo de `N3.PipelineDatos`. Cada paso es una función que se puede llamar por
separado, y esas funciones son las candidatas a convertirse en tareas de Airflow:

```
setup (una vez, antes de la primera ejecución)

lote ts ──┬──► bronze pacientes (CT) ──► silver pacientes ──┬────────┐
          │                                                 ▼        ├──► gold
          └──► bronze sensores (CDC) ───────────► silver sensores ───┘
```

`ts` es el identificador del lote (`_ingested_at`). Lo crea quien lanza el pipeline y
todos los pasos de bronze y silver de ese lote **deben recibir el mismo valor**.

#### Resumen

| Paso | Función | Lee | Escribe | ¿Se puede relanzar? |
|---|---|---|---|---|
| Setup | `%run 00_setup_CON_CT_CDC.py` e `import pipeline_esquema` | — | Crea las tablas vacías de `ops`, bronze, silver y gold | Sí: no toca las tablas que ya existen |
| Bronze pacientes | `ingesta_pacientes_ct(ts)` de `03_pacientes_ct.py` | `dbo.pacientes` (Change Tracking), `ops/ct_control` | `bronze/pacientes_changes` (añade), `ops/ct_control` | Sí, con matices (ver abajo) |
| Bronze sensores | `ingesta_sensores_cdc(ts)` de `05_evolucion_esquema.py` | `cdc.dbo_sensores_paciente_CT`, `ops/cdc_control` | `bronze/sensores_paciente_changes` (añade), `ops/cdc_control` | Sí, con matices (ver abajo) |
| Silver pacientes | `silver_pacientes(ts)` de `pipeline_silver.py` | `bronze/pacientes_changes` del lote `ts` | `silver/pacientes`, `silver/pacientes_quarantine` | Sí, sin efectos |
| Silver sensores | `silver_sensores(ts)` de `pipeline_silver.py` | `bronze/sensores_paciente_changes` del lote `ts`, `silver/pacientes` | `silver/sensores_paciente`, `silver/sensores_paciente_quarantine` | Sí, sin efectos |
| Gold | `publicar()` de `pipeline_gold.py` | Las tablas de silver y `gold/_marca_agua` | `gold/lecturas_paciente`, `gold/indicadores_horarios`, `gold/indicadores_diarios`, `gold/_marca_agua` | Sí, sin efectos |

`N3` usa dos atajos que agrupan pasos:

- `bronze_pacientes(ts)` de `pipeline_bronze.py` ejecuta **los dos** pasos de bronze,
  uno detrás de otro. Pese al nombre, ingiere pacientes y sensores.
- `procesar_lote(ts)` de `pipeline_silver.py` ejecuta silver pacientes y después silver
  sensores.

#### 1. Setup (una sola vez)

- `00_setup_CON_CT_CDC.py` crea `ops/ct_control`, `ops/cdc_control`,
  `bronze/pacientes_changes` y `bronze/sensores_paciente_changes`.
- `pipeline_esquema.py` define los esquemas de todas las capas y, **al importarse**,
  crea las tablas de silver y gold. `pipeline_silver` y `pipeline_gold` lo importan,
  así que esas tablas se crean solas la primera vez que se usan.

Las tablas se crean con `createIfNotExists`. Si una tabla ya existe con un esquema
antiguo no se modifica: silver lo detecta y falla pidiendo que la borres para que se
cree de nuevo.

#### 2. Bronze pacientes: Change Tracking

`ingesta_pacientes_ct(ts)`:

1. Lee de `ops/ct_control` la última versión procesada de `pacientes`.
2. Si no hay versión o es anterior a la mínima que conserva SQL Server, hace una carga
   completa. Toma la versión actual **antes** de leer, para no perder los cambios que
   ocurran durante la lectura. Todas las filas se marcan con `_op = 'I'`.
3. Si no, pide los cambios con `CHANGETABLE(CHANGES dbo.pacientes, versión)` y un
   `LEFT JOIN` con `dbo.pacientes`. En los borrados la fila ya no existe, así que solo
   llega la clave.
4. Añade el lote a `bronze/pacientes_changes` con `_ingested_at = ts`.
5. Guarda en `ops/ct_control` la versión más alta de lo que acaba de escribir.

#### 3. Bronze sensores: CDC con evolución de esquema

`ingesta_sensores_cdc(ts)` de `05_evolucion_esquema.py`:

1. Lee de `ops/cdc_control` el último LSN procesado.
2. Si no hay LSN o ya no está en la tabla de cambios, hace una carga completa de
   `dbo.sensores_paciente` en 8 lecturas paralelas, con `_op = 2` (inserción).
3. Si no, lee de `cdc.dbo_sensores_paciente_CT` los cambios con LSN posterior y
   descarta la operación 3. Si no hay ninguno (o, en la carga completa, la tabla de
   origen está vacía), termina sin escribir nada.
4. Añade el lote a `bronze/sensores_paciente_changes` con `mergeSchema`, de modo que una
   columna nueva en el origen (como `spo2`) se añade a la tabla en lugar de dar error.
5. Guarda en `ops/cdc_control` el LSN más alto de lo que acaba de escribir.

`04_sensores_cdc.py` hace lo mismo sin `mergeSchema`. Sirve en `N1.2` y `N2` para ver
el error que provoca un cambio de esquema, pero en el pipeline se usa `05`.

`06_enable_type_widening.py` no es un paso del pipeline: es una operación puntual que
activa *type widening* en `bronze/sensores_paciente_changes`. Hace falta cuando el
origen amplía el tipo de una columna, como `paciente_id` de `INT` a `BIGINT` en `N2`.

**¿Qué pasa si se relanza un paso de bronze?** Bronze solo añade filas. Si un paso
falla después de escribir el lote pero antes de guardar el punto de control, al
relanzarlo vuelve a leer desde el punto anterior y el lote queda **duplicado en
bronze**. No es grave, porque silver se queda con un único cambio por clave, pero
conviene saberlo. Si no hay cambios nuevos, ninguno de los dos pasos mueve el punto de
control: bronze pacientes escribe un lote vacío y bronze sensores no escribe nada. En
los dos casos silver no encuentra filas con ese `ts` y no hace nada.

#### 4. Silver: validación, cuarentena y MERGE

`silver_pacientes(ts)` y `silver_sensores(ts)` procesan **solo las filas de bronze con
`_ingested_at = ts`**. Para cada lote:

1. **Un cambio por clave.** Si el lote trae varios cambios de la misma fila, se queda
   con el más reciente (por `_version` en pacientes; por `_lsn` y `_seqval` en sensores).
2. **Validación técnica.** Las filas que fallan una regla van a la tabla de cuarentena
   con el motivo en `_motivo`:
   - Pacientes: columnas obligatorias nulas, tipos no convertibles, email con formato no
     válido, edad fuera de 0-120.
   - Sensores: columnas obligatorias nulas, tipos no convertibles, lectura sin
     temperatura ni SpO2, temperatura fuera de 25-45 °C, SpO2 menor o igual que 0 o
     mayor que 100, y **paciente desconocido** (que no está vivo en `silver/pacientes`).
   - Los borrados no se validan: en Change Tracking solo traen la clave.
3. **MERGE** de las filas válidas en la tabla de silver. Un cambio solo se aplica si es
   más reciente que lo que ya hay.
4. **Borrado lógico.** Un borrado no elimina la fila: pone `_deleted = true` y conserva
   los últimos valores. Quien lea silver tiene que filtrar `NOT _deleted`.

Silver solo aplica validación técnica. Los criterios clínicos (temperatura anómala,
SpO2 anormal) se calculan en gold.

**Orden obligatorio:** silver pacientes antes que silver sensores, porque las lecturas
se validan contra `silver/pacientes` ya actualizada. Si no, las lecturas de un paciente
recién dado de alta irían a cuarentena como "paciente desconocido".

**Requisito:** silver sensores necesita la columna `spo2` en bronze. Ejecuta
`2.AlterTableSensores_Paciente_con_sPO2.sql` antes de la primera ingesta, como hace `N3`.

**¿Se puede relanzar?** Sí. La cuarentena sustituye solo las filas de ese lote
(`replaceWhere` sobre `_ingested_at`) y el MERGE ignora los cambios que no son más
recientes. Relanzar un lote no cambia nada, y reprocesar uno antiguo no hace retroceder
los datos.

`N3` procesa en cada ejecución **todos** los lotes de bronze, en orden. Funciona gracias
a lo anterior, pero cuesta más a medida que crece bronze. La tabla
`silver/_lotes_procesados` está creada para registrar los lotes ya procesados, aunque el
código todavía no la usa: es una mejora que puedes implementar.

#### 5. Gold: criterios clínicos e indicadores

`publicar()` no recibe lote: decide por sí mismo qué recalcular.

1. Calcula la **marca actual**: la última escritura en silver (`_silver_updated_at` de
   pacientes y lecturas, `_quarantined_at` de la cuarentena de sensores).
2. La compara con la **marca anterior**, guardada en `gold/_marca_agua`. Si no ha
   cambiado nada, termina.
3. Busca los **días afectados** (`reading_date`) por algo escrito desde la marca
   anterior: lecturas nuevas, modificadas o borradas, lecturas rechazadas por SpO2
   imposible y cambios en pacientes (un alta o una baja afecta a todos los días de ese
   paciente).
4. Recalcula solo esos días y los sustituye con `replaceWhere`:
   - `gold/lecturas_paciente`: lecturas vigentes de pacientes vigentes, con
     `temperatura_anomala` (fuera de 35-38 °C) y `spo2_anormal` (de 85 a menos de 95 %).
   - `gold/indicadores_horarios`: por día y hora, número de lecturas, de anomalías y sus
     porcentajes. Las lecturas con SpO2 imposible se cuentan desde la cuarentena.
   - `gold/indicadores_diarios`: suma de los horarios ya escritos, para que el total del
     día siempre cuadre con sus horas.
5. Guarda la nueva marca **al final**. Si algo falla antes, la próxima ejecución vuelve
   a recalcular los mismos días.

Hace un recálculo completo si no hay marca anterior, si falta alguna tabla de gold, o si
lo pides con `publicar(completo=True)`. Esto último es necesario cuando cambias un
umbral clínico.


#### Dónde guardar los DAGs

| Qué | Carpeta en tu ordenador | Ruta dentro de los contenedores |
|---|---|---|
| DAGs | `docker-compose/dags/` | `/opt/airflow/dags` (Airflow) |
| Jobs de Spark y sus módulos | `docker-compose/spark-apps/` | `/opt/spark-apps` (Airflow y Spark) |

### Ficheros

| Fichero | Contenido |
|---|---|
| `comun.py` | Sesión de Spark (Delta Lake, S3A contra MinIO y driver JDBC de SQL Server) y utilidades: `ruta`, `existe`, `leer`, `delta`, `crear`, `borrar_lago`, `jdbc`, `escalar`, `con_linaje`, `leer_punto`, `guardar_punto`, `leer_sensores_nuevos`. |
| `00_setup_No__CT_CDC.py` | Crea `bronze/pacientes` y `bronze/sensores_paciente` para `N1.1`. |
| `00_setup_CON_CT_CDC.py` | Crea las tablas de control y las de cambios de bronze. |
| `01_pacientes_completa.py` | Carga completa de `dbo.pacientes` en `bronze/pacientes` con `overwrite`. |
| `02_sensores_punto_control.py` | Carga de lecturas por punto de control de `reading_ts` en `bronze/sensores_paciente`. |
| `03_pacientes_ct.py` | Bronze pacientes con Change Tracking: `ingesta_pacientes_ct(ts)`. |
| `04_sensores_cdc.py` | Bronze sensores con CDC, sin evolución de esquema. |
| `05_evolucion_esquema.py` | Bronze sensores con CDC y `mergeSchema`: `ingesta_sensores_cdc(ts)`. |
| `06_enable_type_widening.py` | Activa *type widening* en `bronze/sensores_paciente_changes`. |
| `pipeline_esquema.py` | Esquemas de todas las capas; crea las tablas de silver y gold al importarse. |
| `pipeline_bronze.py` | `bronze_pacientes(ts)`: los dos pasos de bronze. |
| `pipeline_silver.py` | `silver_pacientes(ts)`, `silver_sensores(ts)` y `procesar_lote(ts)`. |
| `pipeline_gold.py` | `publicar(completo=False)`. |

En `comun.py`, `escalar(sql)` ejecuta en SQL Server una consulta que devuelve un único
valor (la versión actual de Change Tracking, el LSN mínimo de CDC…), y `leer_punto` /
`guardar_punto` leen y actualizan con MERGE el punto de control de una tabla.

### Tablas en MinIO

| Ruta (`s3a://hospital/…`) | Capa | Contenido |
|---|---|---|
| `ops/ct_control` | Control | Última versión de Change Tracking procesada por tabla (`version BIGINT`) |
| `ops/cdc_control` | Control | Último LSN de CDC procesado por tabla (`lsn BINARY`) |
| `bronze/pacientes` | Bronze | Copia completa de pacientes (solo `N1.1`) |
| `bronze/sensores_paciente` | Bronze | Lecturas por punto de control (solo `N1.1`) |
| `bronze/pacientes_changes` | Bronze | Cambios de pacientes con `_op` (I/U/D) y `_version` |
| `bronze/sensores_paciente_changes` | Bronze | Cambios de lecturas con `_op` (1/2/4), `_lsn` y `_seqval`; particionada por `reading_date` |
| `silver/pacientes` | Silver | Pacientes válidos, con `_deleted` y `_silver_updated_at` |
| `silver/pacientes_quarantine` | Silver | Pacientes rechazados, con `_motivo` |
| `silver/sensores_paciente` | Silver | Lecturas válidas de pacientes conocidos; particionada por `reading_date` |
| `silver/sensores_paciente_quarantine` | Silver | Lecturas rechazadas, con `_motivo` |
| `silver/_lotes_procesados` | Silver | Creada para registrar los lotes procesados; aún no se usa |
| `gold/lecturas_paciente` | Gold | Lecturas vigentes con `temperatura_anomala` y `spo2_anormal`; particionada por `reading_date` |
| `gold/indicadores_horarios` | Gold | Conteos y porcentajes por día y hora |
| `gold/indicadores_diarios` | Gold | Conteos y porcentajes por día |
| `gold/_marca_agua` | Gold | Marca de agua de cada publicación |

## Pipeline de datos semiestructurados

Carpeta `notebooks/batch/PipelineSemiestructurado/`. Lleva a bronze los CSV de presión
arterial y frecuencia respiratoria que sube a MinIO el
[generador de CSV](#ficheros-csv-de-presión-arterial-y-frecuencia-respiratoria).

**Cómo usarlo:** genera primero algunos CSV y después ejecuta en Jupyter
`work/batch/PipelineSemiestructurado/N1.Ingesta_csv.ipynb`. La primera celda ejecuta la
ingesta (`%run pipeline_bronze.py`) y la segunda muestra las tablas resultantes. Puedes
generar más CSV y volver a ejecutar la ingesta: solo se cargan los ficheros nuevos.

**Qué hace `pipeline_bronze.py`:**

1. Si no hay ningún CSV en `s3a://spark/presion_frecuencia/`, termina.
2. **Esquema explícito y versionado.** Lee los CSV con el esquema declarado en
   `ESQUEMAS_ORIGEN`, nunca con `inferSchema`, y comprueba que la cabecera coincide.
   Cada versión del esquema se registra con un hash en `_control/esquemas`: si alguien
   edita una versión ya registrada en lugar de declarar una nueva, el pipeline se para.
   Una versión nueva con columnas añadidas al final hace evolucionar la tabla.
3. **Solo ficheros nuevos.** Descarta los ficheros que ya figuran en
   `_control/ingestas` (misma ruta y misma fecha de modificación).
4. **Linaje.** Añade a cada fila el fichero de origen, su fecha y tamaño, el id y la
   hora de la ingesta, la versión del esquema y el nombre del pipeline. Cada commit de
   Delta lleva además esos datos en `userMetadata` (visible con `DESCRIBE HISTORY`).
5. **Sin duplicados.** Cada fila tiene un `_registro_id` determinista (SHA-256 del
   fichero y su contenido) y se inserta con un MERGE que solo añade las que no existen.
   Relanzar la ingesta, o reanudarla tras un fallo a mitad, no duplica nada.
6. **Datos en bruto.** Las filas con valores imposibles (presión negativa, diastólica
   mayor o igual que la sistólica…) se guardan tal cual: descartarlas es tarea de
   silver. Las filas que no se pueden leer se guardan con el texto original en
   `_registro_corrupto`.
7. Registra en `_control/ingestas` cada fichero procesado y la versión de la tabla
   bronze que lo incorporó. Se escribe después de los datos, así que un fallo entre los
   dos pasos solo provoca que el fichero se relea, sin duplicar.

| Ruta | Contenido |
|---|---|
| `s3a://hospital/bronze/presion_frecuencia` | Lecturas de los CSV con sus columnas de linaje |
| `s3a://hospital/_control/ingestas` | Un registro por fichero ingerido |
| `s3a://hospital/_control/esquemas` | Versiones del esquema de origen y su hash |

Este pipeline solo llega a bronze. Las capas silver y gold de estos datos quedan por
hacer.

## Generar datos

Prepara una sola vez los entornos de Python, desde la raíz del repositorio:

```bash
python3 -m venv python4csv/env
python4csv/env/bin/pip install -r python4csv/requirements.txt

python3 -m venv python4kafka/env
python4kafka/env/bin/pip install -r python4kafka/requirements.txt
```

### Ficheros CSV de presión arterial y frecuencia respiratoria

Sube 4 ficheros CSV a `s3a://spark/presion_frecuencia/` en MinIO, con algunos valores
imposibles a propósito para que la capa silver tenga algo que descartar:

```bash
cd python4csv
./env/bin/python producer_csv.py
```

### Lecturas de sensores en Kafka

Envía lecturas de ECG y respiraciones por minuto al topic `sensores-pacientes`, en otra
terminal. Se queda funcionando hasta que pulses `Ctrl+C`:

```bash
cd python4kafka
./env/bin/python generador_sensores.py
```

Cada mensaje es un JSON como
`{"paciente_id": "3", "ECG": 72.4, "RPM": 15.1, "ts": "2026-10-27 17:50:12.123"}`. Las
opciones (pacientes, intervalo, probabilidad de anomalías…) se cambian con variables de
entorno, descritas al principio de `generador_sensores.py`.

## Parar el entorno

Desde `docker-compose/`:

```bash
docker compose stop
```

Tus datos se conservan. Para volver, ejecuta otra vez `make run`.

No uses `docker compose down -v` ni `make reset` si no quieres perder lo que has hecho:
borran datos. Para parar sin borrar nada, usa `docker compose stop`.

## Si algo falla

1. Espera un par de minutos y repite `make run`. No borra nada, así que puedes
   ejecutarlo siempre que quieras.
2. Comprueba que ningún otro programa usa los puertos de la tabla.
3. Mira qué dice el servicio que falla, cambiando `kafka` por su nombre:
   `docker compose logs --tail 50 kafka`
4. Si sigue fallando, avisa al profesorado y copia la salida de `make run`.

## Entorno de desarrollo

Te recomendamos utilizar VS Code para desarrollar los scripts y notebooks. Jupyter y
Spark usan Python 3.11, así que conviene instalar esa misma versión en tu máquina, por
ejemplo con conda.
