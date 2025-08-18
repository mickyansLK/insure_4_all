import dlt
from pyspark.sql import functions as F



@dlt.view(
    name="event_enr_view",
    comment="Normalized events stream: parsed timestamp + month attributes."
)
def event_enr_view():
    s = dlt.read_stream("event_stg")
    s = (
        s.withColumn(
             "event_ts",
             F.coalesce(
                 F.to_timestamp("event_timestamp"),
                 F.col("event_timestamp").cast("timestamp"))
        )
        .withColumn("event_type", F.lower(F.trim(F.col("event_type"))))
        .withColumn("event_month_start", F.date_trunc("month", F.col("event_ts").cast("date")))
        .withColumn("event_year", F.year("event_ts").cast("int"))
        .withColumn("event_month_num", F.month("event_ts").cast("int"))
        .withColumn("event_month", F.date_format(F.col("event_month_start"), "MM-yyyy"))
    )
    return s.select("policy_id","event_type","event_ts","event_month_num","event_month","event_year")

@dlt.table(
    name="event_enr"
)
@dlt.expect_all_or_drop({
    "policy_present":    "policy_id IS NOT NULL",
    "timestamp_present": "event_ts IS NOT NULL",
})

def event_enr():
    s = dlt.read_stream("event_enr_view").withWatermark("event_ts", "30 days")
    return s.dropDuplicates(["policy_id", "event_type", "event_ts"])

