import logging
from typing import Callable

from pyspark.sql import SparkSession

from src.config.spark import get_spark_session


logger = logging.getLogger(__name__)


def run_gold(
    process_name: str,
    processing_function: Callable[[SparkSession], None],
) -> None:
    """
    Execute a Gold processing workflow using a managed Spark session.
    """

    logger.info("Starting Gold processing: %s", process_name)

    spark = get_spark_session()

    try:
        processing_function(spark)

        logger.info(
            "Gold processing completed successfully: %s",
            process_name,
        )

    except Exception:
        logger.exception(
            "Gold processing failed: %s",
            process_name,
        )
        raise

    finally:
        spark.stop()
        logger.info("Spark session stopped: %s", process_name)
