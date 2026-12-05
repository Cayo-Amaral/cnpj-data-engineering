# Integrated Gold DAG
import logging

import pendulum

from airflow.sdk import dag, task

from src.processing.build_gold_integrated import (
    build_gold_integrated,
)


logger = logging.getLogger(__name__)


@dag(
    dag_id="gold_integrated",
    description="Build integrated Gold datasets from Silver data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["gold", "integrated", "pyspark"],
)
def gold_integrated():

    @task
    def build_gold():
        logger.info("Starting Gold Integrated DAG task")

        build_gold_integrated()

        logger.info("Gold Integrated DAG task completed")

    build_gold()


gold_integrated()
