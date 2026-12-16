"""Load all Hespress v1 article metadata from HDFS Bronze into PostgreSQL.

This additive loader complements ``load_gold``: Gold contains comment rows, so
articles without comments are absent from Gold and cannot be inserted by that
loader. It only upserts the existing ``lahjalens.articles`` table; it does not
alter the schema or delete rows.
"""

from __future__ import annotations

import argparse
import json
import os
from typing import Any, Sequence

from dotenv import load_dotenv


ARTICLE_FILES = {
    "politique": "stories_politique.csv",
    "economie": "stories_economie.csv",
    "societe": "stories_societe.csv",
    "sport": "stories_sport.csv",
    "art-et-culture": "stories_art-et-culture.csv",
}
ARTICLE_COLUMNS = [
    "source_record",
    "article_id",
    "article_title",
    "article_date_raw",
    "article_author_raw",
    "article_text_raw",
    "source_topic_raw",
]
EXPECTED_ROWS_PER_TOPIC = 1_000


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bronze-path", required=True, help="Dossier Bronze HDFS Hespress v1")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--expected-rows", type=int, default=5_000)
    return parser.parse_args(argv)


def _read_articles(spark: Any, bronze_path: str) -> Any:
    from pyspark.sql import functions as F

    frames = []
    for topic, filename in ARTICLE_FILES.items():
        path = f"{bronze_path.rstrip('/')}/{filename}"
        raw = (
            spark.read.option("header", "true")
            .option("multiLine", "true")
            .option("mode", "FAILFAST")
            .option("encoding", "UTF-8")
            .option("quote", '"')
            .option("escape", '"')
            .csv(path)
        )
        if len(raw.columns) != len(ARTICLE_COLUMNS):
            raise ValueError(f"Colonnes inattendues dans {path}: {raw.columns}")
        frames.append(
            raw.toDF(*ARTICLE_COLUMNS).select(
                F.col("article_id").cast("string").alias("article_id"),
                F.lit(topic).alias("article_topic"),
                F.col("article_title").cast("string").alias("article_title"),
                F.col("article_date_raw").cast("string").alias("article_date_raw"),
            )
        )

    articles = frames[0]
    for frame in frames[1:]:
        articles = articles.unionByName(frame)
    return articles


def _connect() -> Any:
    import psycopg2

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=int(os.getenv("POSTGRES_PORT", "5434")),
        dbname=os.getenv("POSTGRES_DB", "lahjalens_db"),
        user=os.getenv("POSTGRES_USER", "lahja_user"),
        password=os.getenv("POSTGRES_PASSWORD", "change_me"),
    )


def load_articles(
    bronze_path: str,
    batch_size: int = 500,
    expected_rows: int = 5_000,
) -> dict[str, Any]:
    """Validate Bronze, then atomically upsert its articles into PostgreSQL."""

    from pyspark.sql import SparkSession, functions as F
    from psycopg2.extras import execute_values

    if batch_size < 1:
        raise ValueError("batch_size doit être positif")

    load_dotenv()
    spark_master = os.getenv("SPARK_MASTER_URL", "spark://spark-master:7077")
    driver_host = os.getenv("SPARK_DRIVER_HOST", "warehouse-loader")
    spark = (
        SparkSession.builder.appName("LahjaLens-Hespress-Bronze-Articles-To-PostgreSQL")
        .master(spark_master)
        .config("spark.driver.host", driver_host)
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    articles = None
    connection = None
    try:
        articles = _read_articles(spark, bronze_path).cache()
        row_count = articles.count()
        topic_counts = {
            row["article_topic"]: int(row["count"])
            for row in articles.groupBy("article_topic").count().collect()
        }
        distinct_ids = articles.select("article_id").distinct().count()
        invalid_ids = articles.where(
            F.col("article_id").isNull() | (F.length(F.trim("article_id")) == 0)
        ).count()
        duplicate_ids = row_count - distinct_ids

        expected_topics = set(ARTICLE_FILES)
        if row_count != expected_rows:
            raise ValueError(f"Volume articles inattendu: {row_count} != {expected_rows}")
        if set(topic_counts) != expected_topics or any(
            count != EXPECTED_ROWS_PER_TOPIC for count in topic_counts.values()
        ):
            raise ValueError(f"Répartition des articles inattendue: {topic_counts}")
        if invalid_ids or duplicate_ids:
            raise ValueError(
                f"Identifiants articles invalides={invalid_ids}, doublons={duplicate_ids}"
            )

        connection = _connect()
        processed = 0
        batch: list[tuple[str, str, str | None, str | None]] = []
        sql = """
            INSERT INTO lahjalens.articles
                (article_id, article_topic, article_title, article_date_raw)
            VALUES %s
            ON CONFLICT (article_id) DO UPDATE SET
                article_topic = EXCLUDED.article_topic,
                article_title = EXCLUDED.article_title,
                article_date_raw = EXCLUDED.article_date_raw,
                updated_at = CURRENT_TIMESTAMP
        """

        for row in articles.select(
            "article_id", "article_topic", "article_title", "article_date_raw"
        ).toLocalIterator():
            batch.append(
                (
                    row["article_id"],
                    row["article_topic"],
                    row["article_title"],
                    row["article_date_raw"],
                )
            )
            if len(batch) >= batch_size:
                with connection.cursor() as cursor:
                    execute_values(cursor, sql, batch, page_size=batch_size)
                processed += len(batch)
                batch = []

        if batch:
            with connection.cursor() as cursor:
                execute_values(cursor, sql, batch, page_size=batch_size)
            processed += len(batch)

        if processed != row_count:
            raise ValueError(f"Lignes traitées incohérentes: {processed} != {row_count}")

        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT COUNT(*), COUNT(DISTINCT article_id) "
                "FROM lahjalens.articles WHERE article_topic = ANY(%s)",
                (list(ARTICLE_FILES),),
            )
            persisted_rows, persisted_ids = map(int, cursor.fetchone())
        if persisted_rows != expected_rows or persisted_ids != expected_rows:
            raise ValueError(
                f"Vérification PostgreSQL incohérente: rows={persisted_rows}, "
                f"distinct_ids={persisted_ids}, expected={expected_rows}"
            )

        connection.commit()
        return {
            "status": "completed",
            "bronze_path": bronze_path,
            "spark_master": spark.sparkContext.master,
            "spark_application_id": spark.sparkContext.applicationId,
            "source_rows": row_count,
            "processed_rows": processed,
            "persisted_rows": persisted_rows,
            "distinct_article_ids": persisted_ids,
            "rows_by_topic": topic_counts,
            "batch_size": batch_size,
            "transactional": True,
        }
    except Exception:
        if connection is not None:
            connection.rollback()
        raise
    finally:
        if connection is not None:
            connection.close()
        if articles is not None:
            articles.unpersist()
        spark.stop()


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    result = load_articles(
        bronze_path=args.bronze_path,
        batch_size=args.batch_size,
        expected_rows=args.expected_rows,
    )
    print(json.dumps(result, ensure_ascii=True, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
