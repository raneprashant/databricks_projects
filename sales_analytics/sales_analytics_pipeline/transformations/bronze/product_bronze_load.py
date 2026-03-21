from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark import pipelines as dp

@dp.table(
    name="sales_analytics.bronze.raw_product",
    comment="Raw product data",
    table_properties={
        "layer":"bronze",
        "quality":"raw"
    }
)
def raw_product():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format","csv") \
            .option("cloudFiles.schemaLocation","s3://dbc-s3-landing/sales-analytics/product/schema/") \
                .option("cloudFiles.schemaEvolutionMode","rescue") \
                    .option("cloudFiles.inferColumnTypes","true") \
                        .load("s3://dbc-s3-landing/sales-analytics/product/")
    
    df = df.withColumn("filename", F.col("_metadata.file_path")) \
                .withColumn("ingested_time", F.current_timestamp())

    return df

