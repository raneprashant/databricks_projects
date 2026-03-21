from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp

@dp.table(
    name="sales_analytics.bronze.raw_city",
    comment="load raw city data in bronze layer",
    table_properties={
        "layer":"bronze",
        "quality":"raw",
        "delta.autoOptimize":"true",
        "delta.autoOptimize.optimizeWrite":"true",
        "delta.autoOptimize.autoCompact":"true"
    }
)
def raw_city():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format","csv") \
            .option("cloudFiles.schemaLocation","s3://dbc-s3-landing/sales-analytics/city/schema/") \
                .option("cloudFiles.schemaEvolutionMode","rescue") \
                    .option("cloudFiles.inferColumnTypes","true") \
                        .load("s3://dbc-s3-landing/sales-analytics/city")
    
    df = df.withColumn("filename", F.col("_metadata.file_path")) \
            .withColumn("ingested_timestamp", F.current_timestamp())
                    
    return df