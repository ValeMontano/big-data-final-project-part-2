import os

import psycopg2
from pyspark.sql import functions as F
from valentinamontano.spark_utils import SparkUtils


su = SparkUtils("Sensor Streaming - Valentina", "local[2]")
spark = su._spark
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "2")

schema = SparkUtils.generate_schema([
    ("event_time", "string"),
    ("sensor_id", "string"),
    ("location", "string"),
    ("temperature_c", "double"),
    ("humidity_pct", "double"),
])

source = (spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("KAFKA_BROKER", "kafka:9093"))
    .option("subscribe", "valentina-sensor-readings")
    .option("startingOffsets", "earliest")
    .load())

readings = (source.select(F.from_json(F.col("value").cast("string"), schema).alias("reading"))
    .select("reading.*")
    .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
    .withColumn("is_warm", F.when(F.col("temperature_c") >= 30, 1).otherwise(0)))

summary = (readings.withWatermark("event_time", "30 seconds")
    .groupBy(F.window("event_time", "1 minute"), "location")
    .agg(
        F.count("sensor_id").alias("reading_count"),
        F.round(F.avg("temperature_c"), 2).alias("avg_temperature_c"),
        F.max("temperature_c").alias("max_temperature_c"),
        F.round(F.avg("humidity_pct"), 2).alias("avg_humidity_pct"),
        F.sum("is_warm").alias("warm_readings"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "location", "reading_count", "avg_temperature_c",
        "max_temperature_c", "avg_humidity_pct", "warm_readings",
    ))

pg_options = {
    "host": os.getenv("PGHOST", "postgres-iteso"),
    "port": os.getenv("PGPORT", "5432"),
    "dbname": os.getenv("PGDATABASE", "final_streaming_valentina"),
    "user": os.environ["PGUSER"],
    "password": os.environ["PGPASSWORD"],
}
jdbc_url = f"jdbc:postgresql://{pg_options['host']}:{pg_options['port']}/{pg_options['dbname']}"


def save_batch(batch_df, batch_id):
    with psycopg2.connect(**pg_options) as connection:
        with connection.cursor() as cursor:
            cursor.execute("TRUNCATE sensor_summary_stage")
            connection.commit()

            (batch_df.write.format("jdbc")
                .option("url", jdbc_url)
                .option("dbtable", "sensor_summary_stage")
                .option("user", pg_options["user"])
                .option("password", pg_options["password"])
                .option("driver", "org.postgresql.Driver")
                .mode("append")
                .save())

            cursor.execute("""
                INSERT INTO sensor_summary
                SELECT * FROM sensor_summary_stage
                ON CONFLICT (window_start, window_end, location)
                DO UPDATE SET
                    reading_count = EXCLUDED.reading_count,
                    avg_temperature_c = EXCLUDED.avg_temperature_c,
                    max_temperature_c = EXCLUDED.max_temperature_c,
                    avg_humidity_pct = EXCLUDED.avg_humidity_pct,
                    warm_readings = EXCLUDED.warm_readings;
            """)
            print(f"Batch {batch_id}: {cursor.rowcount} summaries saved.", flush=True)


query = (summary.writeStream
    .outputMode("update")
    .foreachBatch(save_batch)
    .option("checkpointLocation", "/opt/spark/work-dir/data/streaming/final_valentina_checkpoint")
    .trigger(processingTime="5 seconds")
    .start())

print("Consumer running: Kafka -> Spark -> PostgreSQL", flush=True)
try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    spark.stop()
