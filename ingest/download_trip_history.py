"""Download monthly Divvy trip ZIPs and place extracted CSVs in GCS Bronze.

Example:
  python ingest/download_trip_history.py --months 202510,202511,202512 --bucket BUCKET

Raw provider data is deliberately not committed to GitHub or the submission ZIP.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests
from google.cloud import storage
from google.cloud.storage.retry import DEFAULT_RETRY

BASE_URL = "https://divvy-tripdata.s3.amazonaws.com/{month}-divvy-tripdata.zip"


def parse_months(value: str) -> list[str]:
    months = [part.strip() for part in value.split(",") if part.strip()]
    if not months or any(len(m) != 6 or not m.isdigit() or not 1 <= int(m[4:]) <= 12 for m in months):
        raise argparse.ArgumentTypeError("Use comma-separated YYYYMM values, for example 202510,202511")
    if len(months) != len(set(months)):
        raise argparse.ArgumentTypeError("Month values must be unique")
    return months


def download_one(month: str, bucket, session: requests.Session) -> dict:
    object_name = f"bronze/trips/month={month}/trips.csv"
    manifest_name = f"bronze/trips/month={month}/manifest.json"
    manifest_blob = bucket.blob(manifest_name)
    if manifest_blob.exists() and bucket.blob(object_name).exists():
        print(f"Reusing existing Bronze trip file for {month}")
        return json.loads(manifest_blob.download_as_text())

    url = BASE_URL.format(month=month)
    response = session.get(url, timeout=(10, 180), stream=True)
    if response.status_code == 404:
        raise RuntimeError(f"Divvy trip file {month} is not published at {url}")
    response.raise_for_status()
    digest = hashlib.sha256()

    with tempfile.TemporaryDirectory() as tmp:
        zip_path = Path(tmp) / f"{month}-divvy-tripdata.zip"
        with zip_path.open("wb") as out:
            for chunk in response.iter_content(chunk_size=1024 * 1024):
                if chunk:
                    out.write(chunk)
                    digest.update(chunk)
        with zipfile.ZipFile(zip_path) as archive:
            csv_members = [name for name in archive.namelist() if name.lower().endswith(".csv")]
            if not csv_members:
                raise RuntimeError(f"No CSV found in {month} archive")
            member = csv_members[0]
            csv_path = Path(tmp) / Path(member).name
            with archive.open(member) as src, csv_path.open("wb") as dst:
                while True:
                    chunk = src.read(1024 * 1024)
                    if not chunk:
                        break
                    dst.write(chunk)

        # Count rows in a streaming pass; do not load the monthly file into memory.
        with csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
            row_count = max(0, sum(1 for _ in csv.reader(handle)) - 1)

        trip_blob = bucket.blob(object_name)
        trip_blob.chunk_size = 8 * 1024 * 1024
        trip_blob.upload_from_filename(
            str(csv_path),
            content_type="text/csv",
            timeout=300,
            retry=DEFAULT_RETRY.with_deadline(1800),
        )
        manifest = {
            "source_url": url,
            "month": month,
            "csv_member": member,
            "trip_rows_excluding_header": row_count,
            "zip_bytes": zip_path.stat().st_size,
            "csv_bytes": csv_path.stat().st_size,
            "zip_sha256": digest.hexdigest(),
            "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
            "gcs_object": f"gs://{bucket.name}/{object_name}",
        }
        manifest_blob.upload_from_string(json.dumps(manifest, indent=2), content_type="application/json")
        return manifest


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--months", required=True, type=parse_months,
                        help="Comma-separated YYYYMM months; use only published files")
    parser.add_argument("--bucket", required=True)
    args = parser.parse_args()

    client = storage.Client()
    bucket = client.bucket(args.bucket)
    session = requests.Session()
    results = []
    for month in args.months:
        result = download_one(month, bucket, session)
        results.append(result)
        print(json.dumps(result, indent=2))

    summary = {
        "months": args.months,
        "total_trip_rows": sum(item["trip_rows_excluding_header"] for item in results),
        "total_zip_bytes": sum(item["zip_bytes"] for item in results),
        "total_csv_bytes": sum(item["csv_bytes"] for item in results),
        "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
        "monthly_manifests": [f"gs://{bucket.name}/bronze/trips/month={m}/manifest.json" for m in args.months],
    }
    bucket.blob("bronze/trips/ingest_summary.json").upload_from_string(
        json.dumps(summary, indent=2), content_type="application/json")
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
