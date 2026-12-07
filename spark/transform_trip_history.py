"""Spark batch transform. Naive Divvy timestamps are interpreted as America/Chicago local time."""
import argparse
from pyspark.sql import SparkSession, functions as F


def blank_or_null(column):
    return column.isNull() | (F.length(F.trim(column)) == 0)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="gs://bucket/bronze/trips/month=*/trips.csv")
    parser.add_argument("--output", required=True, help="gs://bucket/silver/trips")
    parser.add_argument("--quality-output", required=True, help="gs://bucket/silver/trip_quality")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("Divvy-Trip-History-Silver")
             .config("spark.sql.session.timeZone", "America/Chicago")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.option("header", "true").option("mode", "PERMISSIVE").csv(args.input)
    required = ["ride_id", "started_at", "ended_at", "start_station_id", "end_station_id", "member_casual"]
    missing = [c for c in required if c not in raw.columns]
    if missing:
        raise RuntimeError(f"Trip file is missing expected columns: {missing}. Found: {raw.columns}")

    parsed = (raw
        .select(
            F.col("ride_id").cast("string").alias("ride_id"),
            F.col("rideable_type").cast("string").alias("rideable_type"),
            F.to_timestamp("started_at").alias("started_at"),
            F.to_timestamp("ended_at").alias("ended_at"),
            F.col("start_station_name").cast("string").alias("start_station_name"),
            F.col("start_station_id").cast("string").alias("start_station_id"),
            F.col("end_station_name").cast("string").alias("end_station_name"),
            F.col("end_station_id").cast("string").alias("end_station_id"),
            F.col("start_lat").cast("double").alias("start_lat"),
            F.col("start_lng").cast("double").alias("start_lng"),
            F.col("end_lat").cast("double").alias("end_lat"),
            F.col("end_lng").cast("double").alias("end_lng"),
            F.lower(F.col("member_casual")).alias("member_casual"),
            F.col("ride_id").alias("_raw_ride_id"),
            F.col("started_at").alias("_raw_started_at"),
            F.col("ended_at").alias("_raw_ended_at"),
            F.col("start_station_id").alias("_raw_start_station_id"),
            F.col("end_station_id").alias("_raw_end_station_id"),
        )
        .withColumn("duration_seconds", F.col("ended_at").cast("long") - F.col("started_at").cast("long"))
        .withColumn("duration_outlier", F.col("duration_seconds") > 86400)
        .withColumn("trip_month", F.date_format("started_at", "yyyy-MM")))

    # Capture missingness/outliers before invalid records are filtered from the analysis table.
    quality_row = parsed.agg(
        F.count("*").alias("raw_trip_rows"),
        F.count(F.when(blank_or_null(F.col("_raw_ride_id")), 1)).alias("raw_trip_missing_ride_id"),
        F.count(F.when(blank_or_null(F.col("_raw_started_at")), 1)).alias("raw_trip_missing_started_at"),
        F.count(F.when(blank_or_null(F.col("_raw_ended_at")), 1)).alias("raw_trip_missing_ended_at"),
        F.count(F.when(F.col("_raw_started_at").isNotNull() & F.col("started_at").isNull(), 1)).alias("raw_trip_malformed_started_at"),
        F.count(F.when(F.col("_raw_ended_at").isNotNull() & F.col("ended_at").isNull(), 1)).alias("raw_trip_malformed_ended_at"),
        F.count(F.when(blank_or_null(F.col("_raw_start_station_id")), 1)).alias("raw_trip_missing_start_station_id"),
        F.count(F.when(blank_or_null(F.col("_raw_end_station_id")), 1)).alias("raw_trip_missing_end_station_id"),
        F.count(F.when(F.col("duration_seconds") <= 0, 1)).alias("raw_trip_nonpositive_duration"),
        F.count(F.when(F.col("duration_outlier") == True, 1)).alias("raw_trip_duration_over_24h"),
        (F.count(F.col("ride_id")) - F.countDistinct("ride_id")).alias("raw_trip_duplicate_ride_ids"),
    ).first().asDict()

    trips = (parsed
        .filter(~blank_or_null(F.col("ride_id")) & F.col("started_at").isNotNull() &
                F.col("ended_at").isNotNull() & (F.col("duration_seconds") > 0))
        .dropDuplicates(["ride_id"])
        .drop("_raw_ride_id", "_raw_started_at", "_raw_ended_at", "_raw_start_station_id", "_raw_end_station_id"))

    cleaned_rows = trips.count()
    quality_row["clean_trip_rows_after_dedup"] = int(cleaned_rows)
    quality_row["trip_rows_removed_or_deduplicated"] = int(quality_row["raw_trip_rows"] - cleaned_rows)
    spark.createDataFrame([quality_row]).coalesce(1).write.mode("overwrite").json(args.quality_output)

    (trips.write.mode("overwrite").partitionBy("trip_month").parquet(args.output))
    print(f"silver trip rows={cleaned_rows}", flush=True)
    print(f"trip quality={quality_row}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
