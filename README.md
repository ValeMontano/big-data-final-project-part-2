# Final Project Part II

Valentina Montaño Sánchez  
Big Data | ITESO

This project generates fictional temperature and humidity readings, sends them
to Kafka and saves summaries by minute and location in PostgreSQL.

## Files

- `sensor_producer.py`: sends one reading to Kafka every two seconds.
- `sensor_consumer.py`: processes the readings with Spark Structured Streaming.
- `schema.sql`: creates the PostgreSQL tables.
- `query.sql`: reads the saved summaries.
- `valentinamontano/spark_utils.py`: Spark utility used in the class labs.

## Setup

The project uses the class Docker containers for Spark, Kafka, ZooKeeper and
PostgreSQL on the `spark-cluster_default` network. It uses Spark 4.1.3 and the
PostgreSQL JDBC driver 42.7.13.

Topic: `valentina-sensor-readings`  
Broker inside Docker: `kafka:9093`  
Database: `final_streaming_valentina`

Create the topic once from the Mac terminal:

```sh
docker exec kafka-kafka-1 /opt/kafka/bin/kafka-topics.sh \
  --create --if-not-exists --zookeeper zookeeper:2181 \
  --replication-factor 1 --partitions 1 \
  --topic valentina-sensor-readings
```

For a new database, run these commands from the project directory:

```sh
docker exec postgres-iteso createdb -U postgres final_streaming_valentina
docker exec -i postgres-iteso psql -U postgres \
  -d final_streaming_valentina < schema.sql
```

The database and tables already exist on the computer used for the report.

## Run the consumer

Copy the project files to `spark/src/final_streaming_valentina` in the local
course repository. This directory is mounted in the Spark container at
`/opt/spark/work-dir/src/final_streaming_valentina`.

Inside the Spark container, from that directory:

```sh
python3 -m pip install -r requirements.txt
```

Copy `.env.example` to `.env` and enter the local database credentials.
The real `.env` file is excluded from Git.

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

## Run the producer

In a second terminal, inside the same container and directory:

```sh
python3 -u sensor_producer.py
```

The producer runs until Ctrl+C. Use `--records 60` to limit the run to
60 readings, as in the report.

## Read the results

From the Mac terminal, in the project directory:

```sh
docker exec -i postgres-iteso psql -U postgres \
  -d final_streaming_valentina -P pager=off < query.sql
```

Spark groups the readings in one-minute windows by location, with a 30-second
watermark. Each microbatch writes to `sensor_summary_stage` through JDBC.
An `INSERT ... ON CONFLICT ... DO UPDATE` then updates `sensor_summary`.
