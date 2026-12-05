import logging

from src.config.paths import (
    SILVER_PATH,
    GOLD_COMPANIES_BY_SIZE,
    GOLD_COMPANIES_BY_LEGAL_NATURE,
    GOLD_CAPITAL_BY_SIZE,
    GOLD_COMPANIES_BY_SIZE_AND_LEGAL_NATURE,
)
from src.processing.read_files import read_parquet
from src.processing.write_parquet import write_parquet
from src.processing.run_gold import run_gold
from src.transformations.gold_companies import (
    aggregate_companies_by_size,
    aggregate_companies_by_legal_nature,
    aggregate_capital_by_size,
    aggregate_companies_by_size_and_legal_nature,
)

logger = logging.getLogger(__name__)


def _process_gold_companies(spark) -> None:
    """
    Read Silver companies data and generate Gold aggregations.
    """

    # Read Silver data
    silver_companies_path = SILVER_PATH / "companies"
    df_silver = read_parquet(spark, silver_companies_path)

    # Aggregate companies by size
    logger.info("Building companies by size")
    df_by_size = aggregate_companies_by_size(df_silver)
    write_parquet(df_by_size, GOLD_COMPANIES_BY_SIZE)

    # Aggregate companies by legal nature
    logger.info("Building companies by legal nature")
    df_by_legal_nature = aggregate_companies_by_legal_nature(df_silver)
    write_parquet(df_by_legal_nature, GOLD_COMPANIES_BY_LEGAL_NATURE)

    # Aggregate capital by size
    logger.info("Building capital by size")
    df_capital_by_size = aggregate_capital_by_size(df_silver)
    write_parquet(df_capital_by_size, GOLD_CAPITAL_BY_SIZE)

    # Aggregate companies by size and legal nature
    logger.info("Building companies by size and legal nature")
    df_by_size_and_nature = aggregate_companies_by_size_and_legal_nature(df_silver)
    write_parquet(
        df_by_size_and_nature,
        GOLD_COMPANIES_BY_SIZE_AND_LEGAL_NATURE,
    )


def build_gold_companies() -> None:
    run_gold(
        process_name="companies",
        processing_function=_process_gold_companies,
    )
