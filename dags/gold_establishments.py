# BUILD GOLD ESTABLISHMENTS DAG
import logging

import pendulum

from airflow.sdk import dag, task

from src.processing.build_gold_establishments import (
    build_gold_establishments,
)


logger = logging.getLogger(__name__)


@dag(
    dag_id="gold_establishments",
    description="Build Gold analytical datasets from Silver establishments data",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["gold", "establishments", "pyspark"],
)
def gold_establishments():

    @task
    def build_gold():
        logger.info("Starting Gold Establishments DAG task")

        build_gold_establishments()

        logger.info("Gold Establishments DAG task completed")

    build_gold()


gold_establishments()
