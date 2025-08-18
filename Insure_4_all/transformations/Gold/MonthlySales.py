import dlt
from pyspark.sql import functions as F
from pyspark.sql.functions import broadcast

@dlt.table(
    name="monthly_sales",
    comment="MV: monthly new-business sales by brand × insurance_type."
)
def monthly_sales():
    e = dlt.read("event_enr").where(
        F.lower(F.col("event_type")).isin("purchase", "purchases", "sale", "new_business", "nb")
    )

    # Policy attributes
    p = dlt.read("silver_policies").select(
        "policy_id", "brand", "insurance_type", "premium_amount"
    )

    j = (
        e.join(broadcast(p), "policy_id", "inner")
         .withColumn("brand_norm", F.coalesce(F.col("brand"), F.lit("Unknown")))
         .withColumn("type_norm",  F.coalesce(F.col("insurance_type"), F.lit("Unknown")))
    )

    out = (
        j.groupBy(
            "event_month",
            "event_year",
            "event_month_num",
            "brand_norm",
            "type_norm",
        )
        .agg(
            F.sum(F.coalesce(F.col("premium_amount"), F.lit(0.0))).alias("sales_amount"),
            F.countDistinct("policy_id").alias("sales_policies"),
            F.count(F.lit(1)).alias("sales_events")
        )
        .withColumnRenamed("event_month_num", "month_start")
        .withColumnRenamed("event_month", "month")
        .withColumnRenamed("brand_norm", "brand")
        .withColumnRenamed("type_norm", "insurance_type")
        .orderBy("month_start", "brand", "insurance_type")
    )
    return out
