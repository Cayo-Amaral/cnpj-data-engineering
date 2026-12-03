from pyspark.sql import DataFrame
from pyspark.sql import functions as F

def transform_companies(df: DataFrame) -> DataFrame:
    """
    Clean and standardize the companies dataset.
    """

    df_cleaned = (
        df.filter(
            ~(
            (F.col("razao_social").isNull()) &
            (F.col("natureza_juridica") == "0000") &
            (F.col("qualificacao_responsavel") == "00") &
            (F.col("capital_social") == "0,00")
            )
        )
            .withColumn(
                "capital_social",
                F.regexp_replace(
                    F.col("capital_social"),
                    ",",
                    "."
                ).cast("decimal(18,2)")
            )
            .withColumn(
                "razao_social",
                F.trim(F.col("razao_social"))
            )
    )

    return df_cleaned

