from datetime import datetime
from airflow.sdk import dag, task
from src.quality.environment import check_dependencies

@dag(
    dag_id="check_env",
    description="Validate the environment and check if all dependencies are installed",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["setup", "validation"],
)

def check_env():
    @task
    def start():
        print("Starting environment validation...")

    @task
    def check_dependencies_task():
        check_dependencies()

    @task
    def end():
        print("Environment validation completed.")

    start() >> check_dependencies_task() >> end()

check_env()