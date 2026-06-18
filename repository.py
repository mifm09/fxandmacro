from dagster import Definitions, load_assets_from_modules

import assets_ingestion
import assets_transformation
import assets_ml
from jobs_and_schedules import run_all_job, daily_ingestion_job, daily_schedule, weekly_ml_schedule

# 1. Load all assets automatically from our modules
ingestion_assets = load_assets_from_modules([assets_ingestion])
transformation_assets = load_assets_from_modules([assets_transformation])
ml_assets = load_assets_from_modules([assets_ml])

all_assets = ingestion_assets + transformation_assets + ml_assets

# 2. The Definitions object is the core entry point for the Dagster UI/Webserver
# It tells Dagster what assets, jobs, and schedules exist in the workspace.
defs = Definitions(
    assets=all_assets,
    jobs=[run_all_job, daily_ingestion_job],
    schedules=[daily_schedule, weekly_ml_schedule],
)
