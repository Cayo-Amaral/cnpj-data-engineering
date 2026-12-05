import logging
import os

import mysql.connector
from mysql.connector import MySQLConnection

from pyspark.sql import DataFrame
from pyspark.sql.types import (
    StringType,
    LongType,
    IntegerType,
    ShortType,
    ByteType,
    DecimalType,
    DoubleType,
    FloatType,
    BooleanType,
    DateType,
    TimestampType,
)

logger = logging.getLogger(__name__)

BATCH_SIZE = 1000


def get_mysql_connection() -> MySQLConnection:
    logger.info("Connecting to MySQL")

    try:
        connection = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", "mysql"),
            port=int(os.getenv("MYSQL_PORT", "3306")),
            database=os.getenv("MYSQL_DATABASE"),
            user=os.getenv("MYSQL_USER"),
            password=os.getenv("MYSQL_PASSWORD"),
        )

        logger.info("MySQL connection established successfully")
        return connection

    except mysql.connector.Error:
        logger.exception("Failed to connect to MySQL")
        raise


def write_dataframe_to_mysql(
    df: DataFrame,
    table_name: str,
) -> None:
    connection = get_mysql_connection()
    cursor = connection.cursor()

    try:
        columns = df.columns
        column_definitions = []

        for field in df.schema.fields:
            data_type = field.dataType

            if isinstance(data_type, StringType):
                mysql_type = "VARCHAR(255)"

            elif isinstance(data_type, DecimalType):
                mysql_type = f"DECIMAL({data_type.precision}, {data_type.scale})"

            elif isinstance(data_type, LongType):
                mysql_type = "BIGINT"

            elif isinstance(data_type, IntegerType):
                mysql_type = "INT"

            elif isinstance(data_type, ShortType):
                mysql_type = "SMALLINT"

            elif isinstance(data_type, ByteType):
                mysql_type = "TINYINT"

            elif isinstance(data_type, DoubleType):
                mysql_type = "DOUBLE"

            elif isinstance(data_type, FloatType):
                mysql_type = "FLOAT"

            elif isinstance(data_type, BooleanType):
                mysql_type = "TINYINT(1)"

            elif isinstance(data_type, DateType):
                mysql_type = "DATE"

            elif isinstance(data_type, TimestampType):
                mysql_type = "DATETIME(6)"

            else:
                raise TypeError(f"Unsupported data type: {data_type}")

            column_definitions.append(f"`{field.name}` {mysql_type}")

        create_table_sql = (
            f"CREATE TABLE IF NOT EXISTS `{table_name}` "
            f"({', '.join(column_definitions)}) ENGINE=InnoDB"
        )

        cursor.execute(create_table_sql)

        # DELETE participates in the transaction, unlike TRUNCATE.
        cursor.execute(f"DELETE FROM `{table_name}`")

        placeholders = ", ".join(["%s"] * len(columns))
        column_names = ", ".join(f"`{column}`" for column in columns)

        insert_sql = (
            f"INSERT INTO `{table_name}` ({column_names}) VALUES ({placeholders})"
        )

        batch = []
        inserted_count = 0

        for row in df.toLocalIterator():
            batch.append(tuple(row[column] for column in columns))

            if len(batch) >= BATCH_SIZE:
                cursor.executemany(insert_sql, batch)
                inserted_count += len(batch)
                batch.clear()

        if batch:
            cursor.executemany(insert_sql, batch)
            inserted_count += len(batch)

        connection.commit()

        logger.info(
            "Successfully loaded %s rows into %s",
            inserted_count,
            table_name,
        )

    except Exception:
        connection.rollback()
        logger.exception(
            "Failed to load data into %s",
            table_name,
        )
        raise

    finally:
        cursor.close()
        connection.close()
