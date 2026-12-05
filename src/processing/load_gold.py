import logging

from src.config.paths import (
    GOLD_COMPANIES_BY_SIZE,
    GOLD_COMPANIES_BY_LEGAL_NATURE,
    GOLD_CAPITAL_BY_SIZE,
    GOLD_COMPANIES_BY_SIZE_AND_LEGAL_NATURE,
    GOLD_ESTABLISHMENTS_BY_UF,
    GOLD_ESTABLISHMENTS_BY_STATUS,
    GOLD_ESTABLISHMENTS_BY_CNAE,
    GOLD_PARTNERS_BY_QUALIFICATION,
    GOLD_PARTNERS_BY_AGE_RANGE,
    GOLD_ESTABLISHMENTS_BY_COMPANY_SIZE,
    GOLD_PARTNERS_BY_COMPANY_SIZE,
)

from src.config.spark import get_spark_session
from src.database.mysql import write_dataframe_to_mysql
from src.processing.read_files import read_parquet

logger = logging.getLogger(__name__)


def load_gold_to_mysql() -> None:
    logger.info("Starting Gold to MySQL load")

    spark = get_spark_session()

    datasets = {
        "companies_by_size": GOLD_COMPANIES_BY_SIZE,
        "companies_by_legal_nature": GOLD_COMPANIES_BY_LEGAL_NATURE,
        "capital_by_size": GOLD_CAPITAL_BY_SIZE,
        "companies_by_size_and_legal_nature": (GOLD_COMPANIES_BY_SIZE_AND_LEGAL_NATURE),
        "establishments_by_uf": GOLD_ESTABLISHMENTS_BY_UF,
        "establishments_by_status": GOLD_ESTABLISHMENTS_BY_STATUS,
        "establishments_by_cnae": GOLD_ESTABLISHMENTS_BY_CNAE,
        "partners_by_qualification": GOLD_PARTNERS_BY_QUALIFICATION,
        "partners_by_age_range": GOLD_PARTNERS_BY_AGE_RANGE,
        "establishments_by_company_size": (GOLD_ESTABLISHMENTS_BY_COMPANY_SIZE),
        "partners_by_company_size": GOLD_PARTNERS_BY_COMPANY_SIZE,
    }

    try:
        for table_name, parquet_path in datasets.items():
            logger.info("Loading dataset: %s", table_name)

            df = read_parquet(spark, parquet_path)

            write_dataframe_to_mysql(
                df=df,
                table_name=table_name,
            )

            logger.info("Dataset loaded successfully: %s", table_name)

        logger.info("Gold to MySQL load completed successfully")

    except Exception:
        logger.exception("Gold to MySQL load failed")
        raise

    finally:
        spark.stop()
        logger.info("Spark session stopped")
