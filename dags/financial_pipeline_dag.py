"""Generate, load, and verify one batch of transactions every 12 hours."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task

from src.bronze.batches import generate_batch
from src.notifications import notify_pipeline_failure
from src.silver.mysql import load_batch, verify_batch


@dag(
    dag_id="financial_data_pipeline",
    description="Load and verify synthetic Kitebridge Payments transactions",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule="0 */12 * * *",
    catchup=False,
    max_active_runs=1,
    on_failure_callback=notify_pipeline_failure,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
)
def pipeline():
    @task
    def generate_data() -> dict:
        context = get_current_context()
        batch_time = context.get("logical_date") or context["dag_run"].run_after
        return generate_batch(batch_time, context.get("data_interval_end"))

    @task
    def load_to_mysql(batch: dict) -> dict:
        count = load_batch(Path(batch["path"]), batch["batch_id"], batch["count"])
        print(f"Loaded {count} transactions for batch {batch['batch_id']}")
        return {"batch_id": batch["batch_id"], "rows_loaded": count}

    @task
    def verify_load(batch: dict) -> int:
        count = verify_batch(batch["batch_id"], batch["rows_loaded"])
        print(f"Verified {count} transactions for batch {batch['batch_id']}")
        return count

    # Each task passes its result to the next task.
    generated_batch = generate_data()
    loaded_batch = load_to_mysql(generated_batch)
    verify_load(loaded_batch)


pipeline()
