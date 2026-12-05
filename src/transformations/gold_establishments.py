from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_establishments_by_uf(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of establishments by Brazilian state (UF).
    """
    df_aggregated = (
        df.withColumn("uf", F.coalesce(F.col("uf"), F.lit("Não Informado")))
        .groupBy("uf")
        .agg(F.count("*").alias("quantidade_estabelecimentos"))
        .orderBy("uf")
    )
    return df_aggregated


def aggregate_establishments_by_status(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of establishments by registration status.
    """
    df_aggregated = (
        df.withColumn(
            "situacao_cadastral",
            F.coalesce(F.col("situacao_cadastral"), F.lit("Não Informado")),
        )
        .groupBy("situacao_cadastral")
        .agg(F.count("*").alias("quantidade_estabelecimentos"))
        .orderBy(F.desc("quantidade_estabelecimentos"))
    )
    return df_aggregated


def aggregate_establishments_by_cnae(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of establishments by main CNAE.
    """
    df_aggregated = (
        df.withColumn(
            "cnae_fiscal_principal",
            F.coalesce(F.col("cnae_fiscal_principal"), F.lit("Não Informado")),
        )
        .groupBy("cnae_fiscal_principal")
        .agg(F.count("*").alias("quantidade_estabelecimentos"))
        .orderBy(F.desc("quantidade_estabelecimentos"))
    )
    return df_aggregated
