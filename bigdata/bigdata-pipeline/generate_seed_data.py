#!/usr/bin/env python3
"""
Synthetic Seed Data Generator for Cloud Drive Mini + Big Data Pipeline.

Generates realistic file metadata & access-event records for:
  1. Local NDJSON / Parquet staging files
  2. Optional direct upload to GCS Data Lake (gs://minidrive-yehezkiel-2026/datalake/raw/)
  3. Optional seeding into MongoDB Atlas operational collection

Authentication uses GCP Application Default Credentials (IAM Service Account).
"""

import argparse
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv

load_dotenv()

DEFAULT_BUCKET = os.getenv("GCS_BUCKET_NAME", "minidrive-yehezkiel-2026")
DEFAULT_PREFIX = os.getenv("GCS_DATALAKE_PREFIX", "datalake")
DEFAULT_COUNT = int(os.getenv("SEED_RECORD_COUNT", "10000"))
DEFAULT_OUT_DIR = os.getenv("SEED_OUTPUT_DIR", "./seed_output")

OWNERS = [
    "yehezkiel",
    "budi_santoso",
    "siti_rahma",
    "andi_wijaya",
    "dewi_lestari",
    "rizky_pratama",
    "nadia_putri",
    "kevin_tan",
]

FOLDERS = ["documents", "projects", "backups", "media", "datasets", "invoices", "shared"]
INSTANCES = ["vm-cloud-drive-1", "vm-cloud-drive-2"]

FILE_TEMPLATES = [
    ("report", "pdf", "application/pdf", "document", (50_000, 8_000_000)),
    ("presentation", "pptx", "application/vnd.openxmlformats-officedocument.presentationml.presentation", "document", (200_000, 25_000_000)),
    ("spreadsheet", "xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", "document", (20_000, 12_000_000)),
    ("notes", "txt", "text/plain", "document", (1_000, 500_000)),
    ("photo", "jpg", "image/jpeg", "image", (150_000, 10_000_000)),
    ("diagram", "png", "image/png", "image", (80_000, 6_000_000)),
    ("recording", "mp4", "video/mp4", "video", (5_000_000, 150_000_000)),
    ("podcast", "mp3", "audio/mpeg", "audio", (2_000_000, 40_000_000)),
    ("archive", "zip", "application/zip", "archive", (500_000, 80_000_000)),
    ("dataset", "csv", "text/csv", "document", (100_000, 50_000_000)),
]


def generate_records(count: int, days_back: int = 90) -> list[dict]:
    """Generate `count` synthetic Cloud Drive file metadata records."""
    now = datetime.now(timezone.utc)
    records = []

    for idx in range(count):
        stem, ext, mime_type, category, (min_sz, max_sz) = random.choice(FILE_TEMPLATES)
        file_id = str(uuid.uuid4())
        folder = random.choice(FOLDERS)
        owner_id = random.choice(OWNERS)
        original_name = f"{stem}_{idx + 1:05d}.{ext}"
        uploaded_at = now - timedelta(
            days=random.randint(0, days_back),
            hours=random.randint(0, 23),
            minutes=random.randint(0, 59),
            seconds=random.randint(0, 59),
        )

        records.append(
            {
                "fileId": file_id,
                "originalName": original_name,
                "safeName": original_name,
                "gcsBucket": DEFAULT_BUCKET,
                "gcsObjectPath": f"uploads/{folder}/{file_id}-{original_name}",
                "mimeType": mime_type,
                "category": category,
                "sizeBytes": random.randint(min_sz, max_sz),
                "folder": folder,
                "ownerId": owner_id,
                "instanceServedBy": random.choice(INSTANCES),
                "downloadCount": int(random.paretovariate(1.8)) - 1,
                "uploadedAt": uploaded_at.isoformat(),
                "updatedAt": uploaded_at.isoformat(),
            }
        )

    return records


def write_ndjson(records: list[dict], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    with output_path.open("w", encoding="utf-8") as f:
        for row in records:
            f.write(json.dumps(row) + "\n")
    print(f"[Seed] Wrote {len(records)} NDJSON records to {output_path}")


def upload_to_gcs(local_path: Path, bucket_name: str, blob_path: str) -> None:
    from google.cloud import storage

    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(blob_path)
    blob.upload_from_filename(str(local_path))
    print(f"[GCS] Uploaded {local_path} -> gs://{bucket_name}/{blob_path}")


def seed_mongodb(records: list[dict], uri: str, db_name: str, coll_name: str) -> None:
    from pymongo import MongoClient

    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    collection = client[db_name][coll_name]

    docs = []
    for r in records:
        doc = dict(r)
        doc["uploadedAt"] = datetime.fromisoformat(r["uploadedAt"])
        doc["updatedAt"] = datetime.fromisoformat(r["updatedAt"])
        docs.append(doc)

    # Insert in batches of 1000
    batch_size = 1000
    for i in range(0, len(docs), batch_size):
        collection.insert_many(docs[i : i + batch_size], ordered=False)

    print(f"[MongoDB] Inserted {len(docs)} documents into {db_name}.{coll_name}")
    client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate seed data for Cloud Drive Mini Big Data")
    parser.add_argument("--count", type=int, default=DEFAULT_COUNT, help="Number of records to generate")
    parser.add_argument("--days-back", type=int, default=90, help="Spread timestamps across N past days")
    parser.add_argument("--output-dir", type=str, default=DEFAULT_OUT_DIR, help="Local output directory")
    parser.add_argument("--upload-gcs", action="store_true", help="Upload generated NDJSON to GCS datalake/raw/")
    parser.add_argument("--seed-mongo", action="store_true", help="Insert generated records into MongoDB Atlas")
    args = parser.parse_args()

    records = generate_records(args.count, args.days_back)
    date_tag = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    out_file = Path(args.output_dir) / f"seed_files_{date_tag}.ndjson"
    write_ndjson(records, out_file)

    if args.upload_gcs:
        blob_path = f"{DEFAULT_PREFIX}/raw/dt={date_tag}/{out_file.name}"
        upload_to_gcs(out_file, DEFAULT_BUCKET, blob_path)

    if args.seed_mongo:
        mongo_uri = os.getenv("MONGODB_URI")
        if not mongo_uri:
            raise RuntimeError("MONGODB_URI environment variable is required for --seed-mongo")
        db_name = os.getenv("MONGODB_DB_NAME", "cloud_drive")
        coll_name = os.getenv("MONGODB_COLLECTION", "files")
        seed_mongodb(records, mongo_uri, db_name, coll_name)


if __name__ == "__main__":
    main()
