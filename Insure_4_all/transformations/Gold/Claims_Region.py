import dlt
from pyspark.sql import functions as F

@dlt.table(
    name="claims_by_region",
    comment="Materialized view: count of claim events by customer region."
)
def claims_by_region():
   #"""
   # Calculate the number of claims by customer region
   #"""
    e = dlt.read("event_enr") \
           .filter(F.col("event_type") == "claim")
    p = dlt.read("silver_policies").select("policy_id", "customer_id")
    c = dlt.read("silver_customers").select("customer_id", "region")

    joined = (
        e.join(p, on="policy_id", how="inner")
         .join(c, on="customer_id", how="left")
    )

    out = (
        joined
        .withColumn("region_norm", F.coalesce(F.col("region"), F.lit("Unknown")))
        .groupBy("region_norm")
        .agg(F.count(F.lit(1)).alias("claims"))
        .orderBy(F.desc("claims"))
        .select(F.col("region_norm").alias("region"), "claims")
    )
    return out
