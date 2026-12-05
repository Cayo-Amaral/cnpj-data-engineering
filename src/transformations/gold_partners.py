from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_partners_by_qualification(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of partner records by qualification.
    """
    df_aggregated = (
        df.withColumn(
            "qualificacao_socio",
            F.coalesce(F.col("qualificacao_socio"), F.lit("Não Informado")),
        )
        .groupBy("qualificacao_socio")
        .agg(F.count("*").alias("quantidade_socios"))
        .orderBy(F.desc("quantidade_socios"))
    )
    return df_aggregated


def aggregate_partners_by_age_range(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of partner records by age range.
    """
    df_aggregated = (
        df.withColumn(
            "faixa_etaria", F.coalesce(F.col("faixa_etaria"), F.lit("Não Informado"))
        )
        .groupBy("faixa_etaria")
        .agg(F.count("*").alias("quantidade_socios"))
        .orderBy("faixa_etaria")
    )
    return df_aggregated
