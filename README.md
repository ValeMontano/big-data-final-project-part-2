# Final Project Part II

Valentina Montaño Sánchez  
Procesamiento de Datos Masivos | ITESO

Aplicación de streaming que genera lecturas ficticias de temperatura y humedad,
las envía a Kafka y guarda resúmenes por minuto y ubicación en PostgreSQL.

## Archivos

- `sensor_producer.py`: genera una lectura cada dos segundos y la envía a Kafka.
- `sensor_consumer.py`: procesa las lecturas con Spark Structured Streaming.
- `schema.sql`: crea las tablas de PostgreSQL.
- `query.sql`: consulta los resúmenes guardados.
- `valentinamontano/spark_utils.py`: utilidad de Spark usada en las prácticas.

## Entorno

Se utilizan los contenedores de las prácticas de clase, conectados a
`spark-cluster_default`: Spark, Kafka, ZooKeeper y PostgreSQL.
El proyecto usa Spark 4.1.3 y el driver PostgreSQL 42.7.13.

Topic: `valentina-sensor-readings`  
Broker dentro de Docker: `kafka:9093`  
Base de datos: `final_streaming_valentina`

Crear el topic una sola vez desde la terminal de la Mac:

```sh
docker exec kafka-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists --zookeeper zookeeper:2181 \
  --replication-factor 1 --partitions 1 \
  --topic valentina-sensor-readings
```

Crear una base nueva y aplicar el esquema desde la carpeta del proyecto:

```sh
docker exec postgres-iteso createdb -U postgres final_streaming_valentina
docker exec -i postgres-iteso psql -U postgres \
  -d final_streaming_valentina < schema.sql
```

La base y las tablas ya están creadas en la computadora utilizada para el reporte.

## Ejecutar el consumidor

Copiar estos archivos a `spark/src/final_streaming_valentina` del repositorio
local del curso. Esa carpeta se monta en el contenedor como
`/opt/spark/work-dir/src/final_streaming_valentina`.

Dentro del contenedor de Spark y desde esa carpeta, instalar las dependencias:

```sh
python3 -m pip install -r requirements.txt
```

Copiar `.env.example` como `.env` y completar los datos de conexión locales.
El archivo `.env` queda excluido del repositorio.

```sh
set -a
. ./.env
set +a
unset PYSPARK_DRIVER_PYTHON_OPTS
export PYSPARK_DRIVER_PYTHON=python3
export PYSPARK_PYTHON=python3

/opt/spark/bin/spark-submit --master 'local[2]' \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3 \
  --jars /opt/spark/work-dir/notebooks/jars/postgresql-42.7.13.jar \
  sensor_consumer.py
```

## Ejecutar el productor

En otra terminal, dentro del mismo contenedor y carpeta:

```sh
python3 -u sensor_producer.py
```

El productor continúa hasta Ctrl+C. La opción `--records 60` limita el envío a
60 lecturas, como en la ejecución del reporte.

## Consultar los resultados

Desde la terminal de la Mac, en la carpeta del proyecto:

```sh
docker exec -i postgres-iteso psql -U postgres \
  -d final_streaming_valentina -P pager=off < query.sql
```

Spark agrupa las lecturas en ventanas de un minuto por ubicación, con un
watermark de 30 segundos. Cada microbatch escribe por JDBC en
`sensor_summary_stage` y después actualiza `sensor_summary` mediante
`INSERT ... ON CONFLICT ... DO UPDATE`.
