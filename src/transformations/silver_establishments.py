from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform_establishments(df: DataFrame) -> DataFrame:
    """
    Clean and standardize the establishments dataset.
    """

    string_columns = df.columns

    df_cleaned = df

    # Trim strings and convert empty values to null.
    for column in string_columns:
        df_cleaned = df_cleaned.withColumn(
            column,
            F.when(F.trim(F.col(column)) == "", F.lit(None)).otherwise(
                F.trim(F.col(column))
            ),
        )

    # Build the complete 14-digit CNPJ.
    df_cleaned = df_cleaned.withColumn(
        "cnpj", F.concat(F.col("cnpj_basico"), F.col("cnpj_ordem"), F.col("cnpj_dv"))
    )

    # Convert date columns from yyyyMMdd to DateType.
    date_columns = [
        "data_situacao_cadastral",
        "data_inicio_atividade",
        "data_situacao_especial",
    ]

    for column in date_columns:
        df_cleaned = df_cleaned.withColumn(
            column, F.to_date(F.try_to_timestamp(F.col(column), F.lit("yyyyMMdd")))
        )

    return df_cleaned
