"""Spark Structured Streaming: GCS Bronze GBFS JSON -> Silver Parquet + MongoDB Atlas.

The Cloud Scheduler job invokes Cloud Run once per minute. Spark consumes each
completed GCS JSON object as a file stream. GCS object uploads are atomic from
readers' perspective, matching Spark's file-source requirement.
"""
import argparse
import os
from google.cloud import secretmanager
from google.auth import default as google_auth_default
from pymongo import MongoClient, UpdateOne, ASCENDING
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType, DoubleType,
    BooleanType, ArrayType
)

BIKE_TYPES = StructType([
    StructField("mechanical", IntegerType(), True),
    StructField("ebike", IntegerType(), True),
])
STATUS_STATION = StructType([
    StructField("station_id", StringType(), True),
    StructField("num_bikes_available", IntegerType(), True),
    StructField("num_bikes_available_types", BIKE_TYPES, True),
    StructField("num_docks_available", IntegerType(), True),
    StructField("is_installed", IntegerType(), True),
    StructField("is_renting", IntegerType(), True),
    StructField("is_returning", IntegerType(), True),
    StructField("last_reported", LongType(), True),
])
FEED_SCHEMA = StructType([
    StructField("last_updated", LongType(), True),
    StructField("ttl", IntegerType(), True),
    StructField("version", StringType(), True),
    StructField("data", StructType([StructField("stations", ArrayType(STATUS_STATION), True)]), True),
])
ENVELOPE_SCHEMA = StructType([
    StructField("collected_at", StringType(), True),
    StructField("feed", FEED_SCHEMA, True),
])


def get_secret(secret_name: str) -> str:
    _, project_id = google_auth_default()
    if not project_id:
        project_id = os.environ.get("GOOGLE_CLOUD_PROJECT")
    if not project_id:
        raise RuntimeError("Could not determine GCP project for Secret Manager")
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project_id}/secrets/{secret_name}/versions/latest"
    return client.access_secret_version(request={"name": name}).payload.data.decode("utf-8")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True)
    parser.add_argument("--metadata", required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--mongo-secret", default="divvy-mongodb-uri")
    parser.add_argument("--mongo-db", default="divvy")
    args = parser.parse_args()

    mongo_uri = os.environ.get("MONGODB_URI") or get_secret(args.mongo_secret)
    mongo_client = MongoClient(mongo_uri, serverSelectionTimeoutMS=15000)
    mongo_client.admin.command("ping")
    db = mongo_client[args.mongo_db]
    status_collection = db["station_status"]
    station_collection = db["stations"]
    status_collection.create_index([("station_id", ASCENDING), ("snapshot_ts", ASCENDING)], unique=True)
    status_collection.create_index([("snapshot_ts", ASCENDING)], expireAfterSeconds=5400)
    station_collection.create_index([("station_id", ASCENDING)], unique=True)

    spark = (SparkSession.builder.appName("Divvy-GBFS-Structured-Streaming")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # One daily reference snapshot is stored at latest.json by the collector.
    metadata_envelope = spark.read.option("multiLine", "true").json(args.metadata)

    # is_virtual_station is optional in the current GBFS metadata.
    station_schema = (
        metadata_envelope.schema["feed"].dataType["data"]
        .dataType["stations"].dataType.elementType
    )
    station_fields = set(station_schema.fieldNames())

    if "is_virtual_station" in station_fields:
        virtual_expr = F.col("s.is_virtual_station").cast("boolean")
    else:
        virtual_expr = F.lit(False)

    stations = (metadata_envelope
        .select(F.explode("feed.data.stations").alias("s"))
        .select(
            F.col("s.station_id").cast("string").alias("station_id"),
            F.col("s.name").alias("station_name"),
            F.col("s.lat").cast("double").alias("latitude"),
            F.col("s.lon").cast("double").alias("longitude"),
            F.col("s.capacity").cast("int").alias("capacity"),
            virtual_expr.alias("is_virtual_station"),
        ).dropDuplicates(["station_id"]))

    # Refresh the Atlas station dimension before starting the stream.
    station_ops = []
    for row in stations.toLocalIterator():
        doc = row.asDict(recursive=True)
        station_ops.append(UpdateOne({"station_id": doc["station_id"]}, {"$set": doc}, upsert=True))
        if len(station_ops) >= 500:
            station_collection.bulk_write(station_ops, ordered=False)
            station_ops = []
    if station_ops:
        station_collection.bulk_write(station_ops, ordered=False)
    stations.write.mode("overwrite").parquet(args.output.rstrip("/") + "_stations")

    raw_stream = (spark.readStream.schema(ENVELOPE_SCHEMA)
        .option("multiLine", "true")
        .option("recursiveFileLookup", "true")
        .option("maxFilesPerTrigger", 30)
        .json(args.input))

    exploded = raw_stream.select(
        F.to_timestamp("collected_at").alias("snapshot_ts"),
        F.explode("feed.data.stations").alias("s"),
    ).select(
        F.col("s.station_id").cast("string").alias("station_id"),
        "snapshot_ts",
        F.col("s.last_reported").cast("long").alias("last_reported_epoch"),
        F.col("s.num_bikes_available").cast("int").alias("reported_bikes"),
        F.col("s.num_bikes_available_types.mechanical").cast("int").alias("mechanical_bikes"),
        F.col("s.num_bikes_available_types.ebike").cast("int").alias("ebikes"),
        F.col("s.num_docks_available").cast("int").alias("docks_available"),
        F.col("s.is_installed").cast("int").alias("is_installed"),
        F.col("s.is_renting").cast("int").alias("is_renting"),
        F.col("s.is_returning").cast("int").alias("is_returning"),
    )
    joined = exploded.join(F.broadcast(stations), on="station_id", how="left")
    mechanical = F.col("mechanical_bikes")
    ebikes = F.col("ebikes")
    typed_total = F.when(
        mechanical.isNotNull() | ebikes.isNotNull(),
        F.coalesce(mechanical, F.lit(0)) + F.coalesce(ebikes, F.lit(0)),
    )
    bikes = F.coalesce(F.col("reported_bikes"), typed_total)
    is_physical = F.coalesce(F.col("is_virtual_station"), F.lit(False)) == F.lit(False)
    report_age_seconds = F.unix_timestamp("snapshot_ts") - F.col("last_reported_epoch")
    is_stale = F.col("last_reported_epoch").isNull() | (report_age_seconds > 300) | (report_age_seconds < -60)
    is_valid = (is_physical & (F.col("is_installed") == 1) &
                (F.col("is_renting") == 1) & bikes.isNotNull() & (bikes >= 0) & ~is_stale)
    clean = (joined
        .withColumn("bikes_available", bikes)
        .withColumn("last_reported_ts", F.to_timestamp(F.from_unixtime("last_reported_epoch")))
        .withColumn("report_age_seconds", report_age_seconds.cast("long"))
        .withColumn("is_stale_report", is_stale)
        .withColumn("is_physical", is_physical)
        .withColumn("is_valid_snapshot", is_valid)
        .withColumn("shortage_flag", is_valid & (F.col("bikes_available") <= 2))
        .withColumn("event_date", F.to_date("snapshot_ts"))
        .select("station_id", "station_name", "latitude", "longitude", "capacity",
                "snapshot_ts", "last_reported_ts", "bikes_available", "docks_available",
                "is_installed", "is_renting", "is_returning", "is_virtual_station",
                "report_age_seconds", "is_stale_report", "is_physical", "is_valid_snapshot", "shortage_flag", "event_date"))

    def write_batch(batch_df, batch_id: int):
        batch = batch_df.dropDuplicates(["station_id", "snapshot_ts"]).persist()
        row_count = batch.count()
        if row_count == 0:
            batch.unpersist()
            return
        # Deterministic batch path makes retries idempotent for the Parquet sink.
        batch_path = args.output.rstrip("/") + f"/batch_id={batch_id}"
        batch.write.mode("overwrite").partitionBy("event_date").parquet(batch_path)

        ops = []
        recent = batch.filter(
            F.col("snapshot_ts") >=
            F.current_timestamp() - F.expr("INTERVAL 90 MINUTES")
        )
        for row in recent.toLocalIterator():
            doc = row.asDict(recursive=True)
            # PyMongo stores the UTC Spark timestamp as a BSON Date.
            doc["snapshot_ts"] = doc["snapshot_ts"].replace(tzinfo=None)
            if doc.get("last_reported_ts") is not None:
                doc["last_reported_ts"] = doc["last_reported_ts"].replace(tzinfo=None)
            if doc.get("event_date") is not None:
                doc["event_date"] = str(doc["event_date"])
            key = {"station_id": doc["station_id"], "snapshot_ts": doc["snapshot_ts"]}
            ops.append(UpdateOne(key, {"$set": doc}, upsert=True))
            if len(ops) >= 500:
                status_collection.bulk_write(ops, ordered=False)
                ops = []
        if ops:
            status_collection.bulk_write(ops, ordered=False)
        print(f"batch_id={batch_id} rows={row_count}", flush=True)
        batch.unpersist()

    query = (clean.writeStream
        .foreachBatch(write_batch)
        .option("checkpointLocation", args.checkpoint)
        .trigger(processingTime="30 seconds")
        .start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
