# Airflow DAG for CNPJ Silver companies processing

import logging
import pendulum

from airflow.sdk import dag, task

from src.processing.build_silver import build_silver as build_silver_dataset
from src.schemas.companies import companies_schema
from src.transformations.silver_companies import transform_companies


logger = logging.getLogger(__name__)


@dag(
    dag_id="silver_companies",
    description="Build Silver companies dataset from Bronze data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["silver", "companies", "pyspark"],
)
def silver_companies():

    @task
    def build_silver():
        logger.info("Starting Silver Companies DAG task")

        build_silver_dataset(
            dataset_name="companies",
            file_pattern="*.EMPRECSV",
            schema=companies_schema,
            transformation=transform_companies,
        )

        logger.info("Silver Companies DAG task completed")

    build_silver()


silver_companies()
