import logging

from src.config.paths import (
    SILVER_PATH,
    GOLD_ESTABLISHMENTS_BY_COMPANY_SIZE,
    GOLD_PARTNERS_BY_COMPANY_SIZE,
)
from src.processing.read_files import read_parquet
from src.processing.write_parquet import write_parquet
from src.processing.run_gold import run_gold
from src.transformations.gold_integrated import (
    aggregate_establishments_by_company_size,
    aggregate_partners_by_company_size,
)

logger = logging.getLogger(__name__)


def _process_gold_integrated(spark) -> None:
    """
    Read Silver datasets and generate integrated Gold aggregations.
    """

    # Read Silver data
    logger.info("Reading Silver companies")
    df_companies = read_parquet(
        spark,
        SILVER_PATH / "companies",
    )

    logger.info("Reading Silver establishments")
    df_establishments = read_parquet(
        spark,
        SILVER_PATH / "establishments",
    )

    logger.info("Reading Silver partners")
    df_partners = read_parquet(
        spark,
        SILVER_PATH / "partners",
    )

    # Aggregate establishments by company size
    logger.info("Building establishments by company size")
    df_establishments_by_size = aggregate_establishments_by_company_size(
        df_companies,
        df_establishments,
    )
    write_parquet(
        df_establishments_by_size,
        GOLD_ESTABLISHMENTS_BY_COMPANY_SIZE,
    )

    # Aggregate partners by company size
    logger.info("Building partners by company size")
    df_partners_by_size = aggregate_partners_by_company_size(
        df_companies,
        df_partners,
    )
    write_parquet(
        df_partners_by_size,
        GOLD_PARTNERS_BY_COMPANY_SIZE,
    )


def build_gold_integrated() -> None:
    run_gold(
        process_name="integrated",
        processing_function=_process_gold_integrated,
    )
