import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder.appName("FIRMS-Batch-Analysis")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    t_total = time.perf_counter()
    path = "s3a://firms-data/firms-detections/"

    df = (
        spark.read.option("recursiveFileLookup", "true")
        .parquet(path)
        .withColumn("lat_cell", F.floor(F.col("latitude")))
        .withColumn("lon_cell", F.floor(F.col("longitude")))
        .withColumn("acq_month", F.substring(F.col("acq_date"), 1, 7))
        .withColumn(
            "region",
            F.when((F.col("latitude") >= 15) & (F.col("longitude") < -30), "North_America")
            .when((F.col("latitude") < 15) & (F.col("longitude") < -30), "South_America")
            .when((F.col("latitude") >= 35) & (F.col("longitude").between(-30, 60)), "Europe")
            .when((F.col("latitude") < 35) & (F.col("longitude").between(-30, 55)), "Africa")
            .when((F.col("latitude") >= -10) & (F.col("longitude") > 55), "Asia")
            .otherwise("Oceania_Other"),
        )
    )

    num_files = len(df.inputFiles())
    num_partitions = df.rdd.getNumPartitions()
    total_rows = df.count()
    print(f"LAYOUT | files={num_files} | spark_input_partitions={num_partitions} | rows={total_rows:,}")

    # Job 1: Hotspot count and mean/max FRP per 1x1 grid cell per day (shuffle-heavy)
    t1 = time.perf_counter()
    daily_grid = (
        df.groupBy("acq_date", "lat_cell", "lon_cell")
        .agg(
            F.count("*").alias("hotspot_count"),
            F.avg("frp").alias("mean_frp"),
            F.max("frp").alias("max_frp"),
        )
    )
    j1_groups = daily_grid.count()
    j1_time = time.perf_counter() - t1
    print(f"JOB1 (daily grid stats) | groups={j1_groups:,} | time={j1_time:.2f}s")

    # Job 2: Top-20 grid cells by cumulative FRP over the whole period
    t2 = time.perf_counter()
    top_cells = (
        df.groupBy("lat_cell", "lon_cell")
        .agg(
            F.sum("frp").alias("cumulative_frp"),
            F.count("*").alias("total_hotspots"),
        )
        .orderBy(F.desc("cumulative_frp"))
        .limit(20)
        .collect()
    )
    j2_time = time.perf_counter() - t2
    print(f"JOB2 (top-20 grid cells) | top1={top_cells[0] if top_cells else None} | time={j2_time:.2f}s")

    # Job 3: Monthly trend of detections per region
    t3 = time.perf_counter()
    monthly_region = (
        df.groupBy("acq_month", "region")
        .agg(
            F.count("*").alias("detections"),
            F.avg("frp").alias("mean_frp"),
        )
        .orderBy("acq_month", "region")
        .collect()
    )
    j3_time = time.perf_counter() - t3
    print(f"JOB3 (monthly regional trend) | rows={len(monthly_region)} | time={j3_time:.2f}s")

    total_time = time.perf_counter() - t_total
    print(f"TOTAL_BATCH_TIME={total_time:.2f}s")

    spark.stop()


if __name__ == "__main__":
    main()
