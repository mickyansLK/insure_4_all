import dlt
from pyspark.sql import functions as F

# ==========
# Events enriched with policy+customer
# ==========
@dlt.table(
    name="events_enriched",
    comment="Events joined to policy attributes for analytics."
)
def events_enriched():
    ev  = dlt.read_stream("event_enr")
    pol = dlt.read("silver_policies")
    return (
        ev.join(pol, on="policy_id", how="inner")
          .select("event_month","event_month_num","event_year","event_type",
                  "policy_id","insurance_type","brand",
                  "coverage_amount","premium_amount")
    )

# ==========
# Materialized Views 
# ==========


@dlt.table(
    name="retention_vs_cancellation",
    comment="Monthly renewals, cancellations, and retention_rate."
)
def retention_vs_cancellation():
    s = dlt.read("events_enriched")
    agg = (s.filter(F.col("event_type").isin("renewal","cancellation"))
             .groupBy("event_month")
             .agg(
                 F.sum(F.when(F.col("event_type")=="renewal",1).otherwise(0)).alias("renewal"),
                 F.sum(F.when(F.col("event_type")=="cancellation",1).otherwise(0)).alias("cancellation"),
             ))
    return agg.withColumn(
        "retention_rate",
               F.col("renewal")/(F.col("renewal")+F.col("cancellation"))
    )

