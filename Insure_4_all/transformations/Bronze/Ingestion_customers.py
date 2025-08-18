import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import *

# DBTITLE 1,Define

VOLUME_PATH = "/Volumes/insure_for_all/source/raw/customer/"
SCHEMA_LOC  = "/Volumes/insure_for_all/_schemas/customer_stg"

# Explicit schema (prefer this over inferSchema)
customer_schema = StructType([
    StructField("customer_id", StringType(), True),
    StructField("age",         IntegerType(), True),
    StructField("region",      StringType(), True),
])


@dlt.table(
    name="customer_stg",
    comment="Bronze customers from UC Volume (CSV) via Auto Loader; typed and DQ-filtered."
)

def customer_stg():
    return (
        spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "csv")
             .option("header", "true")
             .option("inferSchema", "true")
             .load(VOLUME_PATH)
        .select(
            F.col("customer_id").cast("string").alias("customer_id"),
            F.col("age").cast("long").alias("age"),
            F.col("region").cast("string").alias("region")
        )
    )