import findspark
findspark.init()

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    IntegerType,
    StringType,
    DoubleType,
    TimestampType
)


class SparkUtils:

    def __init__(self, app_name, master, spark_jars=None):
        spark_builder = (
            SparkSession.builder
            .appName(app_name)
            .master(master)
            .config("spark.ui.port", "4040")
        )

        if spark_jars is not None:
            spark_builder = spark_builder.config("spark.jars", spark_jars)

        self._spark = spark_builder.getOrCreate()

    @staticmethod
    def generate_schema(columns_info):
        data_types = {
            "int": IntegerType(),
            "string": StringType(),
            "double": DoubleType(),
            "timestamp": TimestampType()
        }

        fields = []

        for name, data_type in columns_info:
            fields.append(
                StructField(name, data_types[data_type], True)
            )

        return StructType(fields)
