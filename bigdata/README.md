# Cloud Drive Mini + Big Data Warehouse (`cloud-drive-mini-bigdata`)

Full-stack Cloud Computing & Big Data Warehouse project built on **Google Cloud Platform (GCP)** and **MongoDB Atlas**.

## 1. Architecture Overview

```mermaid
flowchart LR
  User["User Browser"] --> LB["GCP External Application Load Balancer"]
  LB --> VM1["Ubuntu VM 1 (Docker: web-app)"]
  LB --> VM2["Ubuntu VM 2 (Docker: web-app)"]

  VM1 -->|IAM Service Account / ADC| GCS["GCS Bucket: minidrive-yehezkiel-2026"]
  VM2 -->|IAM Service Account / ADC| GCS
  VM1 --> Atlas["MongoDB Atlas (Operational Metadata)"]
  VM2 --> Atlas

  Atlas -->|Extract| ETL["bigdata-pipeline/etl_pipeline.py"]
  ETL -->|Stage Parquet: datalake/| GCS
  ETL -->|Load| BQ["BigQuery: cloud_drive_dw (asia-southeast2)"]
```

### Key Infrastructure Components
- **Compute & Load Balancing:** 2 Ubuntu Compute Engine VMs running Docker containers behind a **GCP External Application Load Balancer** with HTTP health checks on `/health`.
- **Zero-Key Authentication:** Uses **IAM Service Account** attached to the Compute Engine VMs via Application Default Credentials (ADC) — no hardcoded JSON key files.
- **Object Storage & Data Lake:** Google Cloud Storage bucket `minidrive-yehezkiel-2026` (`uploads/` for operational files, `datalake/` for raw & processed Parquet staging).
- **Operational Database:** MongoDB Atlas storing file metadata (`fileId`, `originalName`, `gcsObjectPath`, `sizeBytes`, `category`, `folder`, `ownerId`, `instanceServedBy`, `downloadCount`, timestamps).
- **Data Warehouse:** BigQuery dataset `cloud_drive_dw` in region `asia-southeast2` with partitioned & clustered tables (`fact_file_events`, `agg_daily_storage`).

---

## 2. Project Structure

```text
cloud-drive-mini-bigdata/
├── .env.example
├── Dockerfile
├── docker-compose.yml
├── README.md
├── web-app/
│   ├── package.json
│   ├── server.js
│   └── public/
│       └── index.html
└── bigdata-pipeline/
    ├── requirements.txt
    ├── generate_seed_data.py
    ├── etl_pipeline.py
    └── benchmark_queries.sql
```

---

## 3. Setup & Deployment

### A. Configure Environment
Copy `.env.example` to `.env` and fill in your `GCP_PROJECT_ID` and `MONGODB_URI`:

```bash
cp .env.example .env
```

> **Security Note:** Never commit `.env` or service account JSON files. On Compute Engine VMs, attach an IAM Service Account with `roles/storage.objectAdmin` and `roles/bigquery.dataEditor` + `roles/bigquery.jobUser`.

### B. Run Web Application with Docker Compose (on each Ubuntu VM)

```bash
# Set INSTANCE_NAME=vm-cloud-drive-1 on VM 1, vm-cloud-drive-2 on VM 2
docker compose up -d --build
```

Verify the container and Load Balancer health endpoint:

```bash
curl http://localhost:8080/health
```

### C. Local Development (Without Docker)

```bash
# Authenticate ADC locally
gcloud auth application-default login

cd web-app
npm install
npm start
```

---

## 4. Big Data Pipeline & BigQuery Benchmark

### Install Python Dependencies

```bash
cd bigdata-pipeline
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### Step 1: Generate Synthetic Seed Data

Generate 10,000 synthetic file records, stage raw NDJSON to `gs://minidrive-yehezkiel-2026/datalake/raw/`, and optionally seed MongoDB Atlas:

```bash
python generate_seed_data.py --count 10000 --upload-gcs --seed-mongo
```

### Step 2: Run the ETL Pipeline

Extract from MongoDB Atlas (or `--source ndjson --ndjson-path ...`), stage Parquet to `gs://minidrive-yehezkiel-2026/datalake/processed/`, and load into BigQuery `cloud_drive_dw` (`asia-southeast2`):

```bash
python etl_pipeline.py --source mongodb --with-benchmark-baseline
```

### Step 3: Run Analytical & Benchmark Queries

Open BigQuery Console (region `asia-southeast2`) and run the queries in [`bigdata-pipeline/benchmark_queries.sql`](bigdata-pipeline/benchmark_queries.sql) to inspect storage trends, Load Balancer VM distribution, and compare **unpartitioned full-scan** vs **partitioned + clustered** query performance.
