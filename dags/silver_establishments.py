import logging
import pendulum

from airflow.sdk import dag, task

from src.config.paths import QUARANTINE_ESTABLISHMENTS_PATH
from src.processing.build_silver import build_silver as build_silver_dataset
from src.quality.data_quality import split_establishments_records
from src.schemas.establishments import establishments_schema
from src.transformations.silver_establishments import transform_establishments


logger = logging.getLogger(__name__)


@dag(
    dag_id="silver_establishments",
    description="Build Silver establishments dataset from Bronze data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["silver", "establishments", "pyspark"],
)
def silver_establishments():

    @task
    def build_silver():
        logger.info("Starting Silver Establishments DAG task")

        build_silver_dataset(
            dataset_name="establishments",
            file_pattern="*.ESTABELE",
            schema=establishments_schema,
            transformation=transform_establishments,
            record_splitter=split_establishments_records,
            quarantine_path=QUARANTINE_ESTABLISHMENTS_PATH,
        )

        logger.info("Silver Establishments DAG task completed")

    build_silver()


silver_establishments()
