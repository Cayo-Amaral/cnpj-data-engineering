from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_establishments_by_company_size(
    df_companies: DataFrame,
    df_establishments: DataFrame,
) -> DataFrame:
    """
    Aggregate the number of establishments by company size.
    """

    df_joined = df_establishments.join(
        df_companies.select(
            F.col("cnpj").alias("cnpj_basico"),
            "porte_empresa",
        ),
        on="cnpj_basico",
        how="inner",
    )

    df_aggregated = (
        df_joined.withColumn(
            "porte_empresa", F.coalesce(F.col("porte_empresa"), F.lit("Não Informado"))
        )
        .groupBy("porte_empresa")
        .agg(F.count("*").alias("quantidade_estabelecimentos"))
        .orderBy("porte_empresa")
    )

    return df_aggregated


def aggregate_partners_by_company_size(
    df_companies: DataFrame,
    df_partners: DataFrame,
) -> DataFrame:
    """
    Aggregate the number of partner records by company size.
    """

    df_joined = df_partners.join(
        df_companies.select(
            F.col("cnpj").alias("cnpj_basico"),
            "porte_empresa",
        ),
        on="cnpj_basico",
        how="inner",
    )

    df_aggregated = (
        df_joined.withColumn(
            "porte_empresa", F.coalesce(F.col("porte_empresa"), F.lit("Não Informado"))
        )
        .groupBy("porte_empresa")
        .agg(F.count("*").alias("quantidade_socios"))
        .orderBy("porte_empresa")
    )

    return df_aggregated
