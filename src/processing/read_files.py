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
        logger.info(f"Successfully read file with {df.count()} records.")
        
        return df

    except Exception:
        print(f"Error occurred while reading file from {file_path}.")
        raise
