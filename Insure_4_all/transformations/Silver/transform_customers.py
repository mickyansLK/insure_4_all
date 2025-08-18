import dlt
from pyspark.sql import functions as F


# Customer Expectations
customer_rules = {
    "Rule_1": "customer_id IS NOT NULL",
    "Rule_2": "age IS NOT NULL",
    "Rule_3": "age >= 18"
}

@dlt.view(name="customer_enr_view")
@dlt.expect_all_or_drop(customer_rules)
def customer_enr_view():
    df = dlt.read("customer_stg")
    df = df.withColumn(
        "age_range",
        F.when(F.col("age").isNull(), None)
        .when(F.col("age") < 20, "< 20")
        .when(F.col("age") < 30, "20 - 30")
        .when(F.col("age") < 40, "30 - 40")
        .when(F.col("age") < 50, "40 - 50")
        .when(F.col("age") < 60, "50 - 60")
        .when(F.col("age") < 70, "60 - 70")
        .otherwise("70+")
    )
    return df.select("customer_id", "age", "region", "age_range")

@dlt.table(name="silver_customers")
def silver_customers():
    return dlt.read("customer_enr_view").dropDuplicates(["customer_id"])
