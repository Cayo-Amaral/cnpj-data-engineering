import logging

from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)


def get_spark_session() -> SparkSession:
    logger.info("Initializing Spark session")

    spark = (
        SparkSession.builder
        .appName("CNPJ Data Engineering")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    logger.info("Spark session initialized successfully")

    return spark