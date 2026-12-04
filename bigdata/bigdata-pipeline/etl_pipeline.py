#!/usr/bin/env python3
"""
Cloud Drive Mini — Big Data ETL Pipeline (MongoDB Atlas + GCS Data Lake -> BigQuery).

Pipeline Stages:
  1. Extract  : Reads operational file metadata from MongoDB Atlas (or local/GCS NDJSON).
  2. Transform: Cleanses, deduplicates, classifies size tiers, and enriches date partitions.
  3. Stage    : Writes Parquet to GCS Data Lake (gs://minidrive-yehezkiel-2026/datalake/processed/).
  4. Load     : Loads into BigQuery dataset `cloud_drive_dw` (region `asia-southeast2`):
                - `fact_file_events` (partitioned by event_date, clustered by category, owner_id)
                - `fact_file_events_unpartitioned` (for benchmark comparison)
                - `agg_daily_storage` (aggregated daily summary table)

Authentication uses GCP Application Default Credentials (VM IAM Service Account).
"""

import argparse
import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery, storage

load_dotenv()

GCP_PROJECT_ID = os.getenv("GCP_PROJECT_ID")
GCS_BUCKET_NAME = os.getenv("GCS_BUCKET_NAME", "minidrive-yehezkiel-2026")
GCS_DATALAKE_PREFIX = os.getenv("GCS_DATALAKE_PREFIX", "datalake")
BQ_DATASET = os.getenv("BQ_DATASET", "cloud_drive_dw")
BQ_LOCATION = os.getenv("BQ_LOCATION", "asia-southeast2")
MONGODB_URI = os.getenv("MONGODB_URI")
MONGODB_DB_NAME = os.getenv("MONGODB_DB_NAME", "cloud_drive")
MONGODB_COLLECTION = os.getenv("MONGODB_COLLECTION", "files")


def extract_from_mongodb() -> pd.DataFrame:
    """Extract file metadata documents from MongoDB Atlas."""
    from pymongo import MongoClient

    if not MONGODB_URI:
        raise RuntimeError("MONGODB_URI is not configured.")

    client = MongoClient(MONGODB_URI, serverSelectionTimeoutMS=10000)
    collection = client[MONGODB_DB_NAME][MONGODB_COLLECTION]
    cursor = collection.find({}, {"_id": 0})
    rows = list(cursor)
    client.close()

    print(f"[Extract] Loaded {len(rows)} records from MongoDB Atlas.")
    return pd.DataFrame(rows)


def extract_from_ndjson(ndjson_path: str) -> pd.DataFrame:
    """Extract records from a local NDJSON file or gs:// URI."""
    if ndjson_path.startswith("gs://"):
        _, rest = ndjson_path.split("gs://", 1)
        bucket_name, blob_name = rest.split("/", 1)
        gcs_client = storage.Client(project=GCP_PROJECT_ID)
        content = gcs_client.bucket(bucket_name).blob(blob_name).download_as_text()
        rows = [json.loads(line) for line in content.splitlines() if line.strip()]
    else:
        with Path(ndjson_path).open("r", encoding="utf-8") as f:
            rows = [json.loads(line) for line in f if line.strip()]

    print(f"[Extract] Loaded {len(rows)} records from {ndjson_path}.")
    return pd.DataFrame(rows)


def classify_size_tier(size_bytes: int) -> str:
    """Categorize file size into analytics tiers."""
    if size_bytes < 100 * 1024:
        return "tiny (<100KB)"
    if size_bytes < 10 * 1024 * 1024:
        return "small (100KB-10MB)"
    if size_bytes < 100 * 1024 * 1024:
        return "medium (10MB-100MB)"
    return "large (>=100MB)"


def transform(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Clean, enrich, and aggregate file metadata."""
    if df.empty:
        raise ValueError("Input DataFrame is empty; nothing to transform.")

    df = df.drop_duplicates(subset=["fileId"]).copy()

    # Standardize column names to snake_case for BigQuery
    rename_map = {
        "fileId": "file_id",
        "originalName": "original_name",
        "gcsBucket": "gcs_bucket",
        "gcsObjectPath": "gcs_object_path",
        "mimeType": "mime_type",
        "sizeBytes": "size_bytes",
        "ownerId": "owner_id",
        "instanceServedBy": "instance_served_by",
        "downloadCount": "download_count",
        "uploadedAt": "uploaded_at",
        "updatedAt": "updated_at",
    }
    df = df.rename(columns=rename_map)

    df["uploaded_at"] = pd.to_datetime(df["uploaded_at"], utc=True)
    df["updated_at"] = pd.to_datetime(df["updated_at"], utc=True)
    df["event_date"] = df["uploaded_at"].dt.date
    df["size_bytes"] = pd.to_numeric(df["size_bytes"], errors="coerce").fillna(0).astype("int64")
    df["size_mb"] = (df["size_bytes"] / (1024.0 * 1024.0)).round(4)
    df["download_count"] = pd.to_numeric(df["download_count"], errors="coerce").fillna(0).astype("int64")
    df["size_tier"] = df["size_bytes"].apply(classify_size_tier)
    df["category"] = df["category"].fillna("other").astype(str)
    df["folder"] = df["folder"].fillna("root").astype(str)
    df["owner_id"] = df["owner_id"].fillna("anonymous").astype(str)
    df["instance_served_by"] = df["instance_served_by"].fillna("unknown").astype(str)
    df["etl_loaded_at"] = pd.Timestamp.now(tz="UTC")

    fact_cols = [
        "file_id",
        "original_name",
        "gcs_bucket",
        "gcs_object_path",
        "mime_type",
        "category",
        "size_bytes",
        "size_mb",
        "size_tier",
        "folder",
        "owner_id",
        "instance_served_by",
        "download_count",
        "event_date",
        "uploaded_at",
        "updated_at",
        "etl_loaded_at",
    ]
    fact_df = df[fact_cols].copy()

    # Daily storage aggregation
    agg_df = (
        fact_df.groupby(["event_date", "category", "folder"], as_index=False)
        .agg(
            total_files=("file_id", "count"),
            total_bytes=("size_bytes", "sum"),
            total_mb=("size_mb", "sum"),
            total_downloads=("download_count", "sum"),
            unique_owners=("owner_id", "nunique"),
        )
    )
    agg_df["etl_loaded_at"] = pd.Timestamp.now(tz="UTC")

    print(f"[Transform] Prepared {len(fact_df)} fact rows and {len(agg_df)} daily summary rows.")
    return fact_df, agg_df


def stage_parquet_to_gcs(df: pd.DataFrame, prefix_subpath: str, batch_date: str) -> str:
    """Write DataFrame as Parquet to GCS Data Lake staging prefix."""
    gcs_client = storage.Client(project=GCP_PROJECT_ID)
    bucket = gcs_client.bucket(GCS_BUCKET_NAME)
    blob_path = f"{GCS_DATALAKE_PREFIX}/processed/{prefix_subpath}/dt={batch_date}/data.parquet"

    buf = io.BytesIO()
    df.to_parquet(buf, index=False, engine="pyarrow")
    buf.seek(0)

    blob = bucket.blob(blob_path)
    blob.upload_from_file(buf, content_type="application/octet-stream")
    gcs_uri = f"gs://{GCS_BUCKET_NAME}/{blob_path}"
    print(f"[Stage] Staged Parquet to {gcs_uri}")
    return gcs_uri


def ensure_bq_dataset(bq_client: bigquery.Client) -> None:
    """Create BigQuery dataset in asia-southeast2 if it does not exist."""
    dataset_ref = bigquery.DatasetReference(bq_client.project, BQ_DATASET)
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = BQ_LOCATION
    bq_client.create_dataset(dataset, exists_ok=True)
    print(f"[BigQuery] Verified dataset {bq_client.project}.{BQ_DATASET} ({BQ_LOCATION})")


def load_to_bigquery(fact_df: pd.DataFrame, agg_df: pd.DataFrame, include_unpartitioned: bool) -> None:
    """Load transformed DataFrames into BigQuery Data Warehouse."""
    bq_client = bigquery.Client(project=GCP_PROJECT_ID, location=BQ_LOCATION)
    ensure_bq_dataset(bq_client)

    # 1. Partitioned & Clustered Fact Table
    fact_table_id = f"{bq_client.project}.{BQ_DATASET}.fact_file_events"
    fact_job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="event_date",
        ),
        clustering_fields=["category", "owner_id"],
    )
    job = bq_client.load_table_from_dataframe(fact_df, fact_table_id, job_config=fact_job_config)
    job.result()
    print(f"[BigQuery] Loaded {len(fact_df)} rows into {fact_table_id} (partitioned + clustered)")

    # 2. Optional Unpartitioned Table for Query Benchmark Comparison
    if include_unpartitioned:
        unpart_table_id = f"{bq_client.project}.{BQ_DATASET}.fact_file_events_unpartitioned"
        unpart_config = bigquery.LoadJobConfig(
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        )
        job_u = bq_client.load_table_from_dataframe(fact_df, unpart_table_id, job_config=unpart_config)
        job_u.result()
        print(f"[BigQuery] Loaded {len(fact_df)} rows into {unpart_table_id} (unpartitioned baseline)")

    # 3. Aggregated Daily Storage Summary Table
    agg_table_id = f"{bq_client.project}.{BQ_DATASET}.agg_daily_storage"
    agg_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        time_partitioning=bigquery.TimePartitioning(
            type_=bigquery.TimePartitioningType.DAY,
            field="event_date",
        ),
    )
    job_agg = bq_client.load_table_from_dataframe(agg_df, agg_table_id, job_config=agg_config)
    job_agg.result()
    print(f"[BigQuery] Loaded {len(agg_df)} rows into {agg_table_id}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run Cloud Drive Mini Big Data ETL Pipeline")
    parser.add_argument(
        "--source",
        choices=["mongodb", "ndjson"],
        default="mongodb",
        help="Extract source: operational MongoDB Atlas or NDJSON file/GCS URI",
    )
    parser.add_argument(
        "--ndjson-path",
        type=str,
        default=None,
        help="Local path or gs:// URI when --source=ndjson",
    )
    parser.add_argument(
        "--skip-gcs-stage",
        action="store_true",
        help="Skip staging Parquet files to GCS Data Lake",
    )
    parser.add_argument(
        "--skip-bq",
        action="store_true",
        help="Skip loading tables into BigQuery",
    )
    parser.add_argument(
        "--with-benchmark-baseline",
        action="store_true",
        help="Also load unpartitioned table `fact_file_events_unpartitioned` for benchmarking",
    )
    args = parser.parse_args()

    batch_date = os.getenv("ETL_BATCH_DATE", datetime.now(timezone.utc).strftime("%Y-%m-%d"))

    if args.source == "mongodb":
        raw_df = extract_from_mongodb()
    else:
        if not args.ndjson_path:
            raise ValueError("--ndjson-path is required when --source=ndjson")
        raw_df = extract_from_ndjson(args.ndjson_path)

    fact_df, agg_df = transform(raw_df)

    if not args.skip_gcs_stage:
        stage_parquet_to_gcs(fact_df, "fact_file_events", batch_date)
        stage_parquet_to_gcs(agg_df, "agg_daily_storage", batch_date)

    if not args.skip_bq:
        load_to_bigquery(fact_df, agg_df, include_unpartitioned=args.with_benchmark_baseline)

    print("[Pipeline] ETL run completed successfully.")


if __name__ == "__main__":
    main()
