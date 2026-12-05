from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def aggregate_companies_by_size(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of companies by their size
    """

    df_aggregated = (
        df.withColumn("porte_empresa", F.coalesce(F.col("porte_empresa"), F.lit("Não Informado")))
            .groupBy("porte_empresa")
            .agg(F.count("*").alias("quantidade_empresas"))
            .orderBy("porte_empresa")
    )
    return df_aggregated


def aggregate_companies_by_legal_nature(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of companies by legal nature.
    """
    df_aggregated = (
        df.withColumn("natureza_juridica", F.coalesce(F.col("natureza_juridica"),F.lit("Não Informado")))
        .groupBy("natureza_juridica")
        .agg(F.count("*").alias("quantidade_empresas"))
        .orderBy(F.desc("quantidade_empresas"))
    )
    return df_aggregated

def aggregate_capital_by_size(df: DataFrame) -> DataFrame:
    """
    Aggregate the total and average capital by company size.
    """
    df_aggregated = (
        df.withColumn("porte_empresa", F.coalesce(F.col("porte_empresa"), F.lit("Não Informado")))
            .groupBy("porte_empresa")
            .agg(
                F.sum("capital_social").alias("capital_total"),
                F.avg("capital_social").alias("capital_medio")
            )
            .orderBy("porte_empresa")
    )
    return df_aggregated

def aggregate_companies_by_size_and_legal_nature(df: DataFrame) -> DataFrame:
    """
    Aggregate the number of companies by size and legal nature.
    """
    df_aggregated = (
        df.withColumn("porte_empresa", F.coalesce(F.col("porte_empresa"), F.lit("Não Informado")))
            .withColumn("natureza_juridica", F.coalesce(F.col("natureza_juridica"), F.lit("Não Informado")))
            .groupBy("porte_empresa", "natureza_juridica")
            .agg(F.count("*").alias("quantidade_empresas"))
            .orderBy("porte_empresa", "natureza_juridica")
    )
    return df_aggregated