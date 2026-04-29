# BeejanRide Analytics Platform — Airflow Orchestration

## Architecture
PostgreSQL (Supabase) → Airbyte → BigQuery → dbt → BI Tools
                                      ↑
                               Apache Airflow (orchestrates everything)

## DAG Design
- DAG ID: beejanride_elt_pipeline
- Schedule: Daily at 06:00 UTC
- Tasks in order:
  1. trigger_airbyte_sync — triggers Airbyte ingestion
  2. dbt_seed — loads seed/raw data
  3. dbt_run — runs all dbt models
  4. dbt_test — runs all data quality tests
  5. dbt_snapshot — runs SCD Type 2 snapshot
- Retries: 2 retries with 5-minute delay
- catchup=True enables backfilling historical runs

## Idempotency
- dbt incremental models use date watermarks (trip_date, event_date)
- Re-running the same date window always produces the same result
- dbt seed uses full replace — safe to re-run
- Airflow task instances are tied to execution_date, preventing duplicate runs

## Failure Handling
- on_failure_callback logs task ID and DAG ID on every failure
- 2 automatic retries before marking task as failed
- In production: callback would POST alert to Slack webhook

## Backfill
- Supported via catchup=True and manual backfill command
- airflow dags backfill -s YYYY-MM-DD -e YYYY-MM-DD beejanride_elt_pipeline

## Setup
1. cd airflow && docker compose up -d
2. Open http://localhost:8081
3. Login: airflow / airflow
4. Add Google Cloud connection in Admin → Connections
5. DAG will appear automatically from dags/ folder
