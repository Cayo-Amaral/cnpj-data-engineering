import logging
from pathlib import Path

from pyspark.sql import DataFrame

logger = logging.getLogger(__name__)


def write_parquet(df: DataFrame, destination: Path) -> None:
    logger.info(f"Writing Parquet files to: {destination}")

    try:
        (
            df.write
            .mode("overwrite")
            .parquet(str(destination))
        )

        logger.info(f"Successfully wrote Parquet files to: {destination}")

    except Exception:
        logger.exception(f"Failed to write Parquet files to: {destination}")
        raise
