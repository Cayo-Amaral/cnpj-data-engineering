import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def transform_partners(df: DataFrame) -> DataFrame:
    """
    Clean, standardize and deduplicate the partners dataset.
    """

    df_cleaned = df

    # Trim strings and convert empty values to null.
    for column in df.columns:
        df_cleaned = df_cleaned.withColumn(
            column,
            F.when(
                F.trim(F.col(column)) == "",
                F.lit(None),
            ).otherwise(F.trim(F.col(column))),
        )

    # Convert admission date to DateType.
    df_cleaned = df_cleaned.withColumn(
        "data_entrada_sociedade",
        F.to_date(
            F.try_to_timestamp(
                F.col("data_entrada_sociedade"),
                F.lit("yyyyMMdd"),
            )
        ),
    )

    # Remove exact duplicate records.
    df_cleaned = df_cleaned.dropDuplicates()

    logger.info("Exact duplicate removal applied to Partners dataset")

    return df_cleaned
