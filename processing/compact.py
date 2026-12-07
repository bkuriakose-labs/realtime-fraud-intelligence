"""Merge the many small files the stream writes, and expire old table snapshots.

docker compose --profile streaming run --rm spark \
    /opt/spark/bin/spark-submit --master local[2] --driver-memory 800m /app/processing/compact.py
"""

from __future__ import annotations

from datetime import datetime, timezone

from streaming.job import LABELS, RAW, build_session


def main() -> None:
    spark = build_session()
    spark.sparkContext.setLogLevel("WARN")
    # CALL takes literals only. Spark's image runs Python 3.10, which has no datetime.UTC.
    now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")  # noqa: UP017
    for table in (RAW, LABELS):
        name = table.removeprefix("lake.")
        before = spark.sql(f"SELECT count(*) n FROM {table}.files").first().n
        # Iceberg's default needs five small files in a partition before it merges any.
        spark.sql(
            f"CALL lake.system.rewrite_data_files(table => '{name}', "
            "options => map('min-input-files', '2'))"
        ).collect()
        spark.sql(
            f"CALL lake.system.expire_snapshots(table => '{name}', "
            f"older_than => TIMESTAMP '{now}', retain_last => 1)"
        ).collect()
        after = spark.sql(f"SELECT count(*) n FROM {table}.files").first().n
        print(f"compacted {name}: {before} -> {after} files", flush=True)


if __name__ == "__main__":
    main()
