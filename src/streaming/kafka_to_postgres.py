import os
from contextlib import closing
from datetime import datetime, timezone

from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession, functions as F

from src.warehouse.load_gold import (
    WarehouseConfig, _connect, _mark_run, _write_batch, validate_rows,
)

EVENT_SCHEMA = """
    event_id STRING, comment_text STRING, source STRING, language STRING,
    article_id STRING, article_title STRING, article_topic STRING,
    article_date_raw STRING, event_time STRING
"""


def valid_events(frame):
    parsed = frame.select(
        F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event")
    ).select("event.*")
    return parsed.where(
        (F.trim("event_id") != "")
        & (F.trim("comment_text") != "")
        & (F.trim("source") != "")
    )


def score_batch(model, batch, run_id, model_version, preprocessing_version):
    labels = F.array(*(F.lit(label) for label in ("negative", "neutral", "positive")))
    return (
        model.transform(batch.dropDuplicates(["event_id"]))
        .withColumn("scores", F.unwrap_udt("probability").getField("values"))
        .withColumn("prediction", F.col("prediction").cast("int"))
        .withColumn("sentiment", F.element_at(labels, F.col("prediction") + 1))
        .withColumn("prob_negative", F.col("scores")[0])
        .withColumn("prob_neutral", F.col("scores")[1])
        .withColumn("prob_positive", F.col("scores")[2])
        .withColumn("event_time", F.expr("try_cast(event_time AS TIMESTAMP)"))
        .withColumn("predicted_at", F.current_timestamp())
        .withColumn("inference_run_id", F.lit(run_id))
        .withColumn("model_version", F.lit(model_version))
        .withColumn("preprocessing_version", F.lit(preprocessing_version))
        .drop("scores", "probability", "rawPrediction", "features")
    )


def main():
    broker = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic = os.getenv("KAFKA_TOPIC", "comments.raw")
    model_path = os.getenv(
        "SENTIMENT_MODEL_PATH",
        "hdfs://namenode:9000/data/lahjalens/models/sentiment/best_model",
    )
    run_id = os.getenv("STREAMING_RUN_ID", "kafka-sentiment-v1")
    model_version = os.getenv("SENTIMENT_MODEL_VERSION", "afrisenti-nb-20261129")
    preprocessing_version = os.getenv("SENTIMENT_PREPROCESSING_VERSION", model_version)
    checkpoint = "hdfs://namenode:9000/data/lahjalens/checkpoints/" + run_id
    config = WarehouseConfig.from_environment()

    spark = (
        SparkSession.builder.appName("LahjaLens-Kafka-To-PostgreSQL")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    try:
        model = PipelineModel.load(model_path)
        with closing(_connect(config)) as connection, connection:
            _mark_run(
                connection, run_id=run_id, model_version=model_version,
                preprocessing_version=preprocessing_version, source="kafka",
                gold_path=checkpoint, started_at=datetime.now(timezone.utc),
            )

        def write_predictions(batch, batch_id):
            rows = [
                row.asDict(recursive=True)
                for row in score_batch(
                    model, batch, run_id, model_version, preprocessing_version
                ).select(
                    "event_id", "comment_text", "source", "language", "article_id",
                    "article_title", "article_topic", "article_date_raw", "event_time",
                    "prediction", "sentiment", "prob_negative", "prob_neutral",
                    "prob_positive", "predicted_at", "inference_run_id",
                    "model_version", "preprocessing_version",
                ).toLocalIterator()
            ]
            if not rows:
                return
            validate_rows(rows)
            with closing(_connect(config)) as connection, connection:
                with connection.cursor() as cursor:
                    cursor.execute("SET LOCAL TIME ZONE 'UTC'")
                _write_batch(connection, rows)
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        UPDATE lahjalens.inference_runs
                        SET row_count = (
                            SELECT count(*) FROM lahjalens.sentiment_predictions
                            WHERE inference_run_id = %s AND model_version = %s
                        )
                        WHERE run_id = %s
                        """,
                        (run_id, model_version, run_id),
                    )
            print("Micro-lot {} : {} predictions ecrites".format(batch_id, len(rows)), flush=True)

        kafka = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", broker)
            .option("subscribe", topic)
            .option("startingOffsets", "latest")
            .option("maxOffsetsPerTrigger", "500")
            .load()
        )
        query = (
            valid_events(kafka).writeStream.foreachBatch(write_predictions)
            .option("checkpointLocation", checkpoint)
            .trigger(processingTime="5 seconds")
            .start()
        )
        print("Flux actif : {} -> PostgreSQL ({})".format(topic, run_id), flush=True)
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()