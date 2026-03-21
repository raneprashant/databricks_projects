from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp
import dlt

dp.create_streaming_table(
    name="sales_analytics.silver.customers"
)
dp.create_auto_cdc_flow(
    target="sales_analytics.silver.customers",
    source="sales_analytics.silver.dedup_customer",
    keys=["customer_id"],
    sequence_by=F.col("update_ts"),
    stored_as_scd_type=2
)


dp.create_streaming_table(
    name="sales_analytics.silver.city"
)
dp.create_auto_cdc_flow(
    target="sales_analytics.silver.city",
    source="sales_analytics.silver.dedup_city",
    keys=["city_id"],
    sequence_by=F.col("update_ts"),
    stored_as_scd_type=2
)


dp.create_streaming_table(
    name="sales_analytics.silver.product"
)
dp.apply_changes(
    target="sales_analytics.silver.product",
    source="sales_analytics.silver.dedup_product",
    keys=["product_id"],
    sequence_by=F.col("update_ts"),
    stored_as_scd_type=2
)

