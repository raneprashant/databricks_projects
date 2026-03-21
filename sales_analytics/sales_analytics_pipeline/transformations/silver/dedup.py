from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp
import dlt

@dp.table(
    name="sales_analytics.silver.dedup_customer",
    comment="removed duplicate record from raw customers",
    table_properties={
        "quality":"removed duplicate",
        "layer":"silver",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def dedup_customer():

    df = spark.readStream.table("sales_analytics.bronze.raw_customers")
    df.dropDuplicates(["customer_id"])
    return df



@dp.table(
    name="sales_analytics.silver.dedup_city",
    comment="removed duplicate record from raw city",
    table_properties={
        "quality":"removed duplicate",
        "layer":"silver",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def dedup_city():

    df = spark.readStream.table("sales_analytics.bronze.raw_city")
    df.dropDuplicates(["city_id"])
    return df


@dp.table(
    name="sales_analytics.silver.dedup_product",
    comment="removed duplicate record from raw product",
    table_properties={
        "quality":"removed duplicate",
        "layer":"silver",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def dedup_product():

    df = spark.readStream.table("sales_analytics.bronze.raw_product")
    df.dropDuplicates(["product_id"])
    return df

@dp.table(
    name="sales_analytics.silver.raw_sales",
    comment="removed duplicate record from raw sales",
    table_properties={
        "quality":"removed duplicate",
        "layer":"silver",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def dedup_sales():

    df = spark.readStream.table("sales_analytics.bronze.raw_sales")
    df.dropDuplicates(["sales_id"])
    return df


