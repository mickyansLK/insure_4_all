 # Ingesting Policy Data

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import *

# DBTITLE 1,Define

VOLUME_PATH = "/Volumes/insure_for_all/source/raw/policy/"
SCHEMA_LOC  = "/Volumes/insure_for_all/_schemas/policy_stg"

# Explicit schema (prefer this over inferSchema)
customer_schema = StructType([
    StructField("policy_id", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("coverage_amount", DoubleType(), True),
    StructField("premium_amount", DoubleType(), True)
])



@dlt.table(
    name="policy_stg",
    comment="Bronze policy from UC Volume (CSV) via Auto Loader; typed and DQ-filtered."
)

def policy_stg():
    return (
        spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "csv")
             .option("header", "true")
             .option("inferSchema", "true")
             .load(VOLUME_PATH)
        .select(
            F.col("policy_id").cast("string").alias("policy_id"),
            F.col("customer_id").cast("string").alias("customer_id"),
            F.col("coverage_amount").cast("double").alias("coverage_amount"),
            F.col("premium_amount").cast("double").alias("premium_amount"),
            F.col("policy_type").alias("policy_type")
        )
    )