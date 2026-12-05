import logging

from src.config.paths import (
    SILVER_PATH,
    GOLD_PARTNERS_BY_QUALIFICATION,
    GOLD_PARTNERS_BY_AGE_RANGE,
)
from src.processing.read_files import read_parquet
from src.processing.write_parquet import write_parquet
from src.processing.run_gold import run_gold
from src.transformations.gold_partners import (
    aggregate_partners_by_qualification,
    aggregate_partners_by_age_range,
)

logger = logging.getLogger(__name__)


def _process_gold_partners(spark) -> None:
    """
    Read Silver partners data and generate Gold aggregations.
    """

    # Read Silver data
    silver_partners_path = SILVER_PATH / "partners"
    df_silver = read_parquet(spark, silver_partners_path)

    # Aggregate partners by qualification
    logger.info("Building partners by qualification")
    df_by_qualification = aggregate_partners_by_qualification(df_silver)
    write_parquet(
        df_by_qualification,
        GOLD_PARTNERS_BY_QUALIFICATION,
    )

    # Aggregate partners by age range
    logger.info("Building partners by age range")
    df_by_age_range = aggregate_partners_by_age_range(df_silver)
    write_parquet(
        df_by_age_range,
        GOLD_PARTNERS_BY_AGE_RANGE,
    )


def build_gold_partners() -> None:
    run_gold(
        process_name="partners",
        processing_function=_process_gold_partners,
    )
