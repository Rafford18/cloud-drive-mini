-- ==============================================================================
-- Cloud Drive Mini — BigQuery Data Warehouse Analytical & Benchmark Queries
-- Dataset : cloud_drive_dw
-- Location: asia-southeast2
-- ==============================================================================

-- 1. Storage Usage & Upload Volume by Category (Partition-Pruned)
SELECT
  category,
  COUNT(*) AS total_files,
  ROUND(SUM(size_bytes) / POW(1024, 3), 3) AS total_gb,
  ROUND(AVG(size_mb), 2) AS avg_file_mb,
  SUM(download_count) AS total_downloads
FROM `cloud_drive_dw.fact_file_events`
WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY category
ORDER BY total_gb DESC;


-- 2. Top 10 Storage Consumers (Owners) with Size Tier Breakdown
SELECT
  owner_id,
  COUNT(*) AS file_count,
  ROUND(SUM(size_mb), 2) AS total_mb,
  SUM(download_count) AS total_downloads,
  COUNTIF(size_tier = 'large (>=100MB)') AS large_files
FROM `cloud_drive_dw.fact_file_events`
GROUP BY owner_id
ORDER BY total_mb DESC
LIMIT 10;


-- 3. Daily Storage Growth Trend (Using Pre-Aggregated Table)
SELECT
  event_date,
  SUM(total_files) AS files_uploaded,
  ROUND(SUM(total_mb) / 1024.0, 3) AS daily_gb_added,
  SUM(total_downloads) AS downloads
FROM `cloud_drive_dw.agg_daily_storage`
WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 30 DAY)
GROUP BY event_date
ORDER BY event_date ASC;


-- 4. External Load Balancer Distribution Across Compute Engine VMs
SELECT
  instance_served_by,
  COUNT(*) AS requests_handled,
  ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS traffic_share_pct,
  ROUND(SUM(size_mb), 2) AS total_mb_ingested
FROM `cloud_drive_dw.fact_file_events`
GROUP BY instance_served_by
ORDER BY requests_handled DESC;


-- ==============================================================================
-- 5. BENCHMARK: Unpartitioned Baseline vs. Partitioned + Clustered Table
-- Run with "Use Cached Results" DISABLED in BigQuery Console to compare
-- Bytes Processed and Slot Milliseconds.
-- ==============================================================================

-- 5A. Baseline (Full Table Scan on Unpartitioned Table)
SELECT
  owner_id,
  category,
  COUNT(*) AS file_count,
  SUM(size_bytes) AS total_bytes
FROM `cloud_drive_dw.fact_file_events_unpartitioned`
WHERE event_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
  AND category = 'document'
GROUP BY owner_id, category;

-- 5B. Optimized (Partition Pruning + Clustering on `category, owner_id`)
SELECT
  owner_id,
  category,
  COUNT(*) AS file_count,
  SUM(size_bytes) AS total_bytes
FROM `cloud_drive_dw.fact_file_events`
WHERE event_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
  AND category = 'document'
GROUP BY owner_id, category;
