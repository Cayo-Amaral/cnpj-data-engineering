import logging
import pendulum

from airflow.sdk import dag, task

from src.processing.build_silver import build_silver as build_silver_dataset
from src.quality.data_quality import validate_partners
from src.schemas.partners import partners_schema
from src.transformations.silver_partners import transform_partners

logger = logging.getLogger(__name__)


@dag(
    dag_id="silver_partners",
    description="Build Silver partners dataset from Bronze data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["silver", "partners", "pyspark"],
)
def silver_partners():

    @task
    def build_silver():
        logger.info("Starting Silver Partners DAG task")

        build_silver_dataset(
            dataset_name="partners",
            file_pattern="*.SOCIOCSV",
            schema=partners_schema,
            transformation=transform_partners,
            validator=validate_partners,
        )

        logger.info("Silver Partners DAG task completed")

    build_silver()


silver_partners()
