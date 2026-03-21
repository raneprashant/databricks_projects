from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp
import dlt

@dp.table(
    name="sales_analytics.bronze.raw_customers",
    comment="incremental raw customers load from landing s3 bucket",
    table_properties = {
        "quality":"bronze",
        "layer":"bronze",
        "source_format":"csv",
        "delta.enableChangeDataFeed":"true",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def raw_customers():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format","csv") \
            .option("cloudFiles.schemaLocation","s3://dbc-s3-landing/sales-analytics/customers/schema") \
                .option("cloudFiles.schemaEvolutionMode","rescue") \
                    .option("cloudFiles.inferColumnTypes","true") \
                        .load("s3://dbc-s3-landing/sales-analytics/customers/")

    return df