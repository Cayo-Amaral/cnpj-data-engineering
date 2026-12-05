import logging
import shutil
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame
from pyspark.sql.types import StructType

from src.config.paths import BRONZE_PATH, SILVER_PATH
from src.config.spark import get_spark_session
from src.processing.read_files import read_file
from src.processing.write_parquet import write_parquet

logger = logging.getLogger(__name__)


def build_silver(
    dataset_name: str,
    file_pattern: str,
    schema: StructType,
    transformation: Callable[[DataFrame], DataFrame],
    record_splitter: Callable[
        [DataFrame],
        tuple[DataFrame, DataFrame],
    ]
    | None = None,
    quarantine_path: Path | None = None,
    validator: Callable[[DataFrame], None] | None = None,
) -> None:
    """
    Build a Silver dataset from its corresponding Bronze source.
    """

    logger.info("Starting Silver processing: %s", dataset_name)

    if record_splitter is not None and quarantine_path is None:
        raise ValueError("quarantine_path is required when record_splitter is provided")

    spark = get_spark_session()

    try:
        bronze_dataset_path = BRONZE_PATH / dataset_name
        silver_dataset_path = SILVER_PATH / dataset_name

        source_files = sorted(bronze_dataset_path.glob(file_pattern))

        if not source_files:
            raise FileNotFoundError(
                f"No files found for pattern '{file_pattern}' in {bronze_dataset_path}"
            )

        if len(source_files) > 1:
            raise ValueError(
                f"Expected one source file for {dataset_name}, "
                f"but found {len(source_files)}"
            )

        bronze_file_path = source_files[0]

        logger.info("Bronze source: %s", bronze_file_path)

        df_bronze = read_file(
            spark,
            bronze_file_path,
            schema,
        )

        if record_splitter is not None:
            logger.info(
                "Separating valid and invalid records: %s",
                dataset_name,
            )

            df_bronze, df_quarantine = record_splitter(df_bronze)

            rejected_count = df_quarantine.count()

            logger.info(
                "Records sent to quarantine for %s: %s",
                dataset_name,
                rejected_count,
            )

            if quarantine_path.exists():
                shutil.rmtree(quarantine_path)

            if rejected_count > 0:
                write_parquet(df_quarantine, quarantine_path)
            else:
                logger.info(
                    "No invalid records found for %s",
                    dataset_name,
                )

        logger.info("Applying Silver transformations: %s", dataset_name)

        df_silver = transformation(df_bronze)

        if validator is not None:
            logger.info(
                "Running Silver data quality validation: %s",
                dataset_name,
            )

            validator(df_silver)

            logger.info(
                "Silver data quality validation passed: %s",
                dataset_name,
            )

        logger.info("Writing Silver dataset: %s", dataset_name)

        write_parquet(
            df_silver,
            silver_dataset_path,
        )

        logger.info(
            "Silver processing completed successfully: %s",
            dataset_name,
        )

    except Exception:
        logger.exception(
            "Silver processing failed: %s",
            dataset_name,
        )
        raise

    finally:
        spark.stop()
        logger.info("Spark session stopped: %s", dataset_name)
