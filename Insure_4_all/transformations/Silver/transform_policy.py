import dlt
from pyspark.sql import functions as F

# Policy Expectations
policy_rules = {
    "Rule_1": "policy_id IS NOT NULL",
    "Rule_2": "customer_id IS NOT NULL",
    "Rule_3": "premium_amount IS NOT NULL",
    "Rule_4": "premium_amount >= 0.0",
    "Rule_5": "coverage_amount >= 0.0"
}

# Case-insensitive
TYPE_RE  = r'(?i)["\']type["\']\s*:\s*(?:["\']([^"\']*)["\']|None|null)'
BRAND_RE = r'(?i)["\']brand["\']\s*:\s*(?:["\']([^"\']*)["\']|None|null)'

@dlt.view(
    name="policy_enr_view", 
    comment="Parsed & typed policy staging stream")

@dlt.expect_all_or_drop(policy_rules)
def policy_enr_view():
    base = dlt.read_stream("policy_stg").select(
        F.trim("policy_id").alias("policy_id"),
        F.trim("customer_id").alias("customer_id"),
        F.col("coverage_amount").cast("double").alias("coverage_amount"),
        F.col("premium_amount").cast("double").alias("premium_amount"),
        F.col("policy_type").cast("string").alias("policy_type_raw")
    )

    parsed = (
        base
        .withColumn("type_g1",  F.regexp_extract("policy_type_raw", TYPE_RE, 1))
        .withColumn("brand_g1", F.regexp_extract("policy_type_raw", BRAND_RE, 1))
        .withColumn(
            "insurance_type",
            F.when(F.length("type_g1") == 0, F.lit(None).cast("string"))
             .otherwise(F.lower(F.trim("type_g1")))
        )
        .withColumn(
            "brand",
            F.when(F.length("brand_g1") == 0, F.lit(None).cast("string"))
             .otherwise(F.trim("brand_g1"))
        )
        .drop("type_g1","brand_g1","policy_type_raw")
        .withColumn(
            "insurance_type",
            F.when(F.col("insurance_type").isin("auto","car","auto "), "auto")
             .when(F.col("insurance_type").isin("home","property"),     "home")
             .otherwise(F.col("insurance_type"))
        )
    )
    return parsed

@dlt.table(
    name="silver_policies",
    comment="Typed, parsed, and de-duplicated policies derived from policy_enr_view."
)

def silver_policies():
    return (
        dlt.read_stream("policy_enr_view")
          .dropDuplicates(["policy_id"])
    )
