from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp

@dp.table(
    name="sales_analytics.bronze.raw_sales",
    comment="Raw sales data",
    table_properties={
        "layer":"bronze",
        "quality":"raw"
    }
)
def raw_sales():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format","csv") \
            .option("cloudFiles.schemaLocation","s3://dbc-s3-landing/sales-analytics/sales/schema/") \
                .option("cloudFiles.schemaEvolutionMode","rescue") \
                    .option("cloudFiles.inferColumnTypes","true") \
                        .load("s3://dbc-s3-landing/sales-analytics/sales/")
    
    df = df.withColumn("filename", F.col("_metadata.file_path")) \
                .withColumn("ingested_time", F.current_timestamp())

    return df

