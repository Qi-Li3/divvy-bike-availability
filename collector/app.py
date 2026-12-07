"""Cloud Run collector for the public Divvy GBFS feeds.

Cloud Scheduler calls POST /collect once per minute. Raw responses are kept in
GCS Bronze so Spark can replay them from the beginning using a checkpoint.
"""
from __future__ import annotations

import datetime as dt
import json
import os
from typing import Any

import requests
from flask import Flask, jsonify
from google.cloud import storage

app = Flask(__name__)
DIRECTORY_URL = "https://gbfs.divvybikes.com/gbfs/2.3/gbfs.json"
USER_AGENT = "ADSP32030-Divvy-Availability-Project/1.0"
HTTP = requests.Session()
HTTP.headers.update({"User-Agent": USER_AGENT})


def get_json(url: str) -> dict[str, Any]:
    response = HTTP.get(url, timeout=(5, 25))
    response.raise_for_status()
    payload = response.json()
    if not isinstance(payload, dict):
        raise ValueError(f"Expected a JSON object from {url}")
    return payload


def discover_feeds() -> dict[str, str]:
    """Resolve current English feed URLs from the official GBFS directory."""
    directory = get_json(DIRECTORY_URL)
    try:
        feeds = directory["data"]["en"]["feeds"]
    except (KeyError, TypeError) as exc:
        raise ValueError("GBFS directory did not contain data.en.feeds") from exc
    result = {item["name"]: item["url"] for item in feeds if item.get("name") and item.get("url")}
    for required in ("station_information", "station_status"):
        if required not in result:
            raise ValueError(f"GBFS directory is missing the {required} feed")
    return result


def upload_json(bucket, object_name: str, payload: dict[str, Any]) -> None:
    bucket.blob(object_name).upload_from_string(
        json.dumps(payload, separators=(",", ":"), ensure_ascii=False),
        content_type="application/json",
    )


def collect_once() -> dict[str, Any]:
    bucket_name = os.environ["GCS_BUCKET"]
    bucket = storage.Client().bucket(bucket_name)
    feeds = discover_feeds()
    now = dt.datetime.now(dt.timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%S%fZ")
    day = now.strftime("%Y-%m-%d")

    # Station metadata changes slowly; refresh at most once per day.
    latest = bucket.blob("bronze/gbfs/station_information/latest.json")
    metadata_exists = latest.exists()
    refresh_metadata = not metadata_exists
    if metadata_exists:
        latest.reload()
        updated = latest.updated
        if updated is not None:
            if updated.tzinfo is None:
                updated = updated.replace(tzinfo=dt.timezone.utc)
            refresh_metadata = (now - updated).total_seconds() >= 86_400

    if refresh_metadata:
        station_info = get_json(feeds["station_information"])
        station_rows = station_info.get("data", {}).get("stations", [])
        info_envelope = {
            "collected_at": now.isoformat(),
            "source_url": feeds["station_information"],
            "station_records": len(station_rows),
            "feed": station_info,
        }
        dated_info = f"bronze/gbfs/station_information/dt={day}/stations_{stamp}.json"
        upload_json(bucket, dated_info, info_envelope)
        upload_json(bucket, "bronze/gbfs/station_information/latest.json", info_envelope)

    status = get_json(feeds["station_status"])
    status_rows = status.get("data", {}).get("stations", [])
    status_envelope = {
        "collected_at": now.isoformat(),
        "source_url": feeds["station_status"],
        "station_records": len(status_rows),
        "feed": status,
    }
    status_path = f"bronze/gbfs/station_status/dt={day}/status_{stamp}.json"
    upload_json(bucket, status_path, status_envelope)
    return {
        "ok": True,
        "collected_at": now.isoformat(),
        "station_records": len(status_rows),
        "status_object": f"gs://{bucket_name}/{status_path}",
        "metadata_refreshed": refresh_metadata,
    }


@app.get("/healthz")
def healthz():
    return jsonify({"ok": True})


@app.post("/collect")
def collect():
    try:
        return jsonify(collect_once()), 200
    except Exception as exc:  # logged for Cloud Run debugging; never returns credentials
        app.logger.exception("GBFS collection failed")
        return jsonify({"ok": False, "error_type": type(exc).__name__}), 502


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8080")))
