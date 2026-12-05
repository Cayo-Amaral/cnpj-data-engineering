import logging

from src.config.paths import (
    SILVER_PATH,
    GOLD_ESTABLISHMENTS_BY_UF,
    GOLD_ESTABLISHMENTS_BY_STATUS,
    GOLD_ESTABLISHMENTS_BY_CNAE,
)
from src.processing.read_files import read_parquet
from src.processing.write_parquet import write_parquet
from src.processing.run_gold import run_gold
from src.transformations.gold_establishments import (
    aggregate_establishments_by_uf,
    aggregate_establishments_by_status,
    aggregate_establishments_by_cnae,
)

logger = logging.getLogger(__name__)


def _process_gold_establishments(spark) -> None:
    """
    Read Silver establishments data and generate Gold aggregations.
    """

    # Read Silver data
    silver_establishments_path = SILVER_PATH / "establishments"
    df_silver = read_parquet(spark, silver_establishments_path)

    # Aggregate establishments by UF
    logger.info("Building establishments by UF")
    df_by_uf = aggregate_establishments_by_uf(df_silver)
    write_parquet(df_by_uf, GOLD_ESTABLISHMENTS_BY_UF)

    # Aggregate establishments by registration status
    logger.info("Building establishments by status")
    df_by_status = aggregate_establishments_by_status(df_silver)
    write_parquet(df_by_status, GOLD_ESTABLISHMENTS_BY_STATUS)

    # Aggregate establishments by main CNAE
    logger.info("Building establishments by CNAE")
    df_by_cnae = aggregate_establishments_by_cnae(df_silver)
    write_parquet(df_by_cnae, GOLD_ESTABLISHMENTS_BY_CNAE)


def build_gold_establishments() -> None:
    run_gold(
        process_name="establishments",
        processing_function=_process_gold_establishments,
    )
