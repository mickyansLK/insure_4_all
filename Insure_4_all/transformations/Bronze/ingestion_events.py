# Ingesting Event Data

import dlt
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, TimestampType

VOLUME_PATH = "/Volumes/insure_for_all/source/raw/events/"
SCHEMA_LOC  = "/Volumes/insure_for_all/_schemas/event_stg"

# Explicit schema (prefer this over inferSchema)
customer_schema = StructType([
    StructField("policy_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("event_timestamp", TimestampType(), True)
])




@dlt.table(
    name="event_stg",
    comment="Bronze event from UC Volume (CSV) via Auto Loader; typed and DQ-filtered."
)

def event_stg():
    return (
        spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "csv")
             .option("header", "true")
             .option("inferSchema", "true")
             .load(VOLUME_PATH)
        .select(
            F.col("policy_id").cast("string").alias("policy_id"),
            F.col("event_timestamp"),
            F.col("event_type").cast("string").alias("event_type")
        )
    )