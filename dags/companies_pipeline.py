import pendulum

from airflow.sdk import dag
from airflow.providers.standard.operators.trigger_dagrun import (
    TriggerDagRunOperator,
)


@dag(
    dag_id="companies_pipeline",
    description="Orchestrate the complete CNPJ data pipeline",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 3, tz="America/Sao_Paulo"),
    catchup=False,
    tags=["cnpj", "pipeline", "orchestration"],
)
def companies_pipeline():

    # BRONZE

    bronze = TriggerDagRunOperator(
        task_id="run_bronze",
        trigger_dag_id="bronze_ingestion",
        wait_for_completion=True,
        deferrable=True,
    )

    # SILVER

    silver_companies = TriggerDagRunOperator(
        task_id="run_silver_companies",
        trigger_dag_id="silver_companies",
        wait_for_completion=True,
        deferrable=True,
    )

    silver_establishments = TriggerDagRunOperator(
        task_id="run_silver_establishments",
        trigger_dag_id="silver_establishments",
        wait_for_completion=True,
        deferrable=True,
    )

    silver_partners = TriggerDagRunOperator(
        task_id="run_silver_partners",
        trigger_dag_id="silver_partners",
        wait_for_completion=True,
        deferrable=True,
    )

    # GOLD

    gold_companies = TriggerDagRunOperator(
        task_id="run_gold_companies",
        trigger_dag_id="gold_companies",
        wait_for_completion=True,
        deferrable=True,
    )

    gold_establishments = TriggerDagRunOperator(
        task_id="run_gold_establishments",
        trigger_dag_id="gold_establishments",
        wait_for_completion=True,
        deferrable=True,
    )

    gold_partners = TriggerDagRunOperator(
        task_id="run_gold_partners",
        trigger_dag_id="gold_partners",
        wait_for_completion=True,
        deferrable=True,
    )

    # INTEGRATED GOLD

    gold_integrated = TriggerDagRunOperator(
        task_id="run_gold_integrated",
        trigger_dag_id="gold_integrated",
        wait_for_completion=True,
        deferrable=True,
    )

    # MYSQL

    mysql = TriggerDagRunOperator(
        task_id="run_mysql",
        trigger_dag_id="load_gold_to_mysql",
        wait_for_completion=True,
        deferrable=True,
    )

    # DEPENDENCIES

    bronze >> [
        silver_companies,
        silver_establishments,
        silver_partners,
    ]

    silver_companies >> gold_companies
    silver_establishments >> gold_establishments
    silver_partners >> gold_partners

    [
        silver_companies,
        silver_establishments,
        silver_partners,
    ] >> gold_integrated

    [
        gold_companies,
        gold_establishments,
        gold_partners,
        gold_integrated,
    ] >> mysql


companies_pipeline()
