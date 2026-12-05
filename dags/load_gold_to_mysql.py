# Airflow DAG for loading Gold datasets into MySQL

import logging
import pendulum

from airflow.sdk import dag, task
from src.processing.load_gold import load_gold_to_mysql

logger = logging.getLogger(__name__)


@dag(
    dag_id="load_gold_to_mysql",
    description="Load Gold datasets into MySQL tables",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["gold", "mysql", "load"],
)
def gold_to_mysql():

    @task
    def load_gold():
        logger.info("Starting Gold to MySQL task")
        load_gold_to_mysql()
        logger.info("Gold to MySQL task completed")

    load_gold()


gold_to_mysql()