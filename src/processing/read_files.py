import logging
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType

logger = logging.getLogger(__name__)



def read_file(spark: SparkSession, file_path: Path, schema: StructType) -> DataFrame:
    
    logger.info(f"Reading file from {file_path}")

    try:
        df = (
            spark.read
            .format("csv")
            .option("header", "false")
            .option("delimiter", ";")
            .option("quote", '"')
            .option("encoding", "ISO-8859-1")
            .schema(schema)
            .load(str(file_path))
        )
        logger.info("Successfully created DataFrame from %s", file_path)
        
        return df

    except Exception:
        logger.exception(f"Error occurred while reading file from {file_path}.")
        raise

def read_parquet(spark: SparkSession, file_path: Path) -> DataFrame:
    logger.info(f"Reading Parquet files from {file_path}")

    try:
        df = spark.read.parquet(str(file_path))

        logger.info("Successfully read Parquet files.")

        return df

    except Exception:
        logger.exception(
            f"Failed to read Parquet files from {file_path}"
        )
        raise