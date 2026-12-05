import logging

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

logger = logging.getLogger(__name__)


def get_column_quality_metrics(
    df: DataFrame,
    column: str,
) -> dict[str, int]:
    logger.info("Calculating quality metrics for column: %s", column)

    metrics = df.agg(
        F.count(F.when(F.col(column).isNull(), 1)).alias("null_count"),
        F.count(F.when(F.trim(F.col(column)) == "", 1)).alias("empty_count"),
    ).first()

    return {
        "null_count": metrics["null_count"],
        "empty_count": metrics["empty_count"],
    }


def check_duplicates(df: DataFrame, columns: list[str]) -> int:
    logger.info("Checking duplicates in columns: %s", columns)

    duplicate_count = df.groupBy(*columns).count().filter(F.col("count") > 1).count()

    logger.info(
        "Duplicate records found for %s: %s",
        columns,
        duplicate_count,
    )

    return duplicate_count


def validate_companies(df: DataFrame) -> None:
    logger.info("Starting Companies data quality validation")

    metrics = get_column_quality_metrics(df, "cnpj")
    duplicate_cnpj = check_duplicates(df, ["cnpj"])

    null_cnpj = metrics["null_count"]
    empty_cnpj = metrics["empty_count"]

    if null_cnpj > 0:
        raise ValueError(f"Companies contains {null_cnpj} records with null CNPJ")

    if empty_cnpj > 0:
        raise ValueError(f"Companies contains {empty_cnpj} records with empty CNPJ")

    if duplicate_cnpj > 0:
        raise ValueError(f"Companies contains {duplicate_cnpj} duplicated CNPJs")

    logger.info("Companies data quality validation completed successfully")


def validate_establishments(df: DataFrame) -> None:
    logger.info("Starting Establishments data quality validation")

    required_columns = [
        "cnpj_basico",
        "cnpj_ordem",
        "cnpj_dv",
    ]

    for column in required_columns:
        metrics = get_column_quality_metrics(df, column)

        if metrics["null_count"] > 0:
            raise ValueError(
                f"Establishments contains {metrics['null_count']} "
                f"records with null values in {column}"
            )

        if metrics["empty_count"] > 0:
            raise ValueError(
                f"Establishments contains {metrics['empty_count']} "
                f"records with empty values in {column}"
            )

    duplicate_count = check_duplicates(
        df,
        required_columns,
    )

    if duplicate_count > 0:
        raise ValueError(f"Establishments contains {duplicate_count} duplicated CNPJs")

    logger.info("Establishments data quality validation completed successfully")


def split_establishments_records(
    df: DataFrame,
) -> tuple[DataFrame, DataFrame]:
    logger.info("Splitting valid and invalid Establishments records")

    cnpj_basico = F.trim(F.col("cnpj_basico"))
    cnpj_ordem = F.trim(F.col("cnpj_ordem"))
    cnpj_dv = F.trim(F.col("cnpj_dv"))

    invalid_basico = (
        cnpj_basico.isNull() | (cnpj_basico == "") | (~cnpj_basico.rlike(r"^[0-9]{8}$"))
    )

    invalid_ordem = (
        cnpj_ordem.isNull() | (cnpj_ordem == "") | (~cnpj_ordem.rlike(r"^[0-9]{4}$"))
    )

    invalid_dv = cnpj_dv.isNull() | (cnpj_dv == "") | (~cnpj_dv.rlike(r"^[0-9]{2}$"))

    df_classified = df.withColumn(
        "motivo_rejeicao",
        F.concat_ws(
            "; ",
            F.when(invalid_basico, F.lit("CNPJ básico inválido")),
            F.when(invalid_ordem, F.lit("Ordem do CNPJ inválida")),
            F.when(invalid_dv, F.lit("Dígito verificador inválido")),
        ),
    )

    df_invalid = df_classified.filter(F.col("motivo_rejeicao") != "")

    df_valid = df_classified.filter(F.col("motivo_rejeicao") == "").drop(
        "motivo_rejeicao"
    )

    return df_valid, df_invalid


def validate_partners(df: DataFrame) -> None:
    logger.info("Starting Partners data quality validation")

    # Validate required CNPJ field.
    metrics = get_column_quality_metrics(df, "cnpj_basico")

    if metrics["null_count"] > 0:
        raise ValueError(
            f"Partners contains {metrics['null_count']} records "
            "with null CNPJ basic"
        )

    if metrics["empty_count"] > 0:
        raise ValueError(
            f"Partners contains {metrics['empty_count']} records "
            "with empty CNPJ basic"
        )

    # Validate CNPJ basic format.
    invalid_cnpj_count = df.filter(
        ~F.trim(F.col("cnpj_basico")).rlike(r"^[0-9]{8}$")
    ).count()

    if invalid_cnpj_count > 0:
        raise ValueError(
            f"Partners contains {invalid_cnpj_count} records "
            "with invalid CNPJ basic format"
        )

    # Validate exact duplicate records.
    duplicate_count = check_duplicates(df, df.columns)

    if duplicate_count > 0:
        raise ValueError(
            f"Partners contains {duplicate_count} duplicated records"
        )

    logger.info("Partners data quality validation completed successfully")
