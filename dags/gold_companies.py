
import logging

import pendulum

from airflow.sdk import dag, task

from src.processing.build_gold import build_gold_companies

logger = logging.getLogger(__name__)


@dag(
    dag_id="gold_companies",
    description="Build Gold analytical datasets from Silver companies data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["gold", "companies", "pyspark"],
)
def gold_companies():

    @task
    def build_gold():
        logger.info("Starting Gold Companies DAG task")
        build_gold_companies()
        logger.info("Gold Companies DAG task completed")

    build_gold()


gold_companies()
