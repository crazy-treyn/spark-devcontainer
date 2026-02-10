from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from delta import *


def test_spark_connectivity(spark: SparkSession):
    df = spark.sql("SELECT 1 AS ok")
    row = df.collect()[0]
    assert row.ok == 1


def get_delta_spark(app_name: str = "MyApp") -> SparkSession:
    """Create a SparkSession configured for Delta Lake (via the `delta-spark` pip package)."""
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def write_sample_delta_table(
        spark: SparkSession,
        *,
        table_name: str = "sample_delta",
        delta_path: str | Path | None = None,
) -> Path:
    """Create a sample DataFrame, write it as a local Delta table, and register a Spark table."""
    base_dir = Path(delta_path) if delta_path is not None else (
        Path(__file__).resolve().parent / "delta" / table_name)
    base_dir.mkdir(parents=True, exist_ok=True)

    rows = [(i, f"user_{i % 5}", float(i) * 1.25) for i in range(1, 26)]
    df = spark.createDataFrame(rows, schema=["id", "user", "amount"])
    df = df.withColumn("ingested_at", F.current_timestamp())

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(base_dir))
    )

    # Register a named table pointing at this local Delta location.
    spark.sql(f"DROP TABLE IF EXISTS {table_name}")
    spark.sql(
        f"CREATE TABLE {table_name} USING DELTA LOCATION '{str(base_dir)}'")
    return base_dir


def show_top10_from_delta_table(
        spark: SparkSession,
        *,
        table_name: str = "sample_delta",
        delta_path: str | Path | None = None,
) -> None:
    """Query the Delta table and print the top 10 records to the console."""
    if delta_path is not None:
        df = spark.read.format("delta").load(str(delta_path))
    else:
        df = spark.table(table_name)

    df.orderBy(F.col("id").asc()).show(10, truncate=False)


if __name__ == "__main__":
    spark = get_delta_spark()
    try:
        test_spark_connectivity(spark)
        print("Spark connectivity test passed.")

        delta_dir = write_sample_delta_table(spark)
        print(f"Wrote local Delta table to: {delta_dir}")
        show_top10_from_delta_table(spark)
    finally:
        spark.stop()
