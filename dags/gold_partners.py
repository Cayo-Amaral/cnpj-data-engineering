# BUILD GOLD PARTNERS DAG
import logging

import pendulum

from airflow.sdk import dag, task

from src.processing.build_gold_partners import (
    build_gold_partners,
)


logger = logging.getLogger(__name__)


@dag(
    dag_id="gold_partners",
    description="Build Gold analytical datasets from Silver partners data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["gold", "partners", "pyspark"],
)
def gold_partners():

    @task
    def build_gold():
        logger.info("Starting Gold Partners DAG task")

        build_gold_partners()

        logger.info("Gold Partners DAG task completed")

    build_gold()


gold_partners()
