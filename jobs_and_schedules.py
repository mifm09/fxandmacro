from dagster import define_asset_job, ScheduleDefinition

# ==============================================================================
# JOBS (Grouping of Assets to run together)
# ==============================================================================

# 1. A job that runs the entire pipeline end-to-end (Ingestion -> Transform -> ML)
run_all_job = define_asset_job("run_all_job", selection="*")

# 2. A job that runs daily ingestion and transformation, but skips ML retraining
# (Often, you want to ingest daily but only retrain heavy ML models weekly)
daily_ingestion_job = define_asset_job(
    "daily_ingestion_job", 
    selection=["raw_fx_data", "raw_commodity_data", "raw_macro_metrics", "raw_economic_events", "srv_advanced_analytics"]
)

# ==============================================================================
# SCHEDULES
# ==============================================================================

# Run the ingestion job daily at midnight
daily_schedule = ScheduleDefinition(
    job=daily_ingestion_job,
    cron_schedule="0 0 * * *", # Every day at 00:00
)

# Run the full pipeline (including ML retraining) every Sunday at 2 AM
weekly_ml_schedule = ScheduleDefinition(
    job=run_all_job,
    cron_schedule="0 2 * * 0", # Every Sunday at 02:00
)
