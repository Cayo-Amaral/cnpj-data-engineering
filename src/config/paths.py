from pathlib import Path

# Root data directory
BASE_PATH = Path("/opt/airflow/data")

# Data lake layers
BRONZE_PATH = BASE_PATH / "bronze"
SILVER_PATH = BASE_PATH / "silver"
GOLD_PATH = BASE_PATH / "gold"
