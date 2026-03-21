#s3://dbc-s3-landing/trips-analytics/city/

from pyspark.sql import functions as F
from pyspark import pipelines as dp

@dp.table(
    name='raw_city',
    comment="This table is used to load the raw city information",
    table_properties={
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_city():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv") \
        .option("cloudFiles.schemaLocation", "s3://dbc-s3-landing/trips-analytics/city/schema") \
        .option("cloudFiles.schemaEvolutionMode", "rescue") \
        .load("s3://dbc-s3-landing/trips-analytics/city/")
    return df

@dp.table(
    name='raw_trips',
    comment="This table is used to load the raw trips information",
    table_properties={
        "pipelines.autoOptimize.managed": "true",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def raw_trips():
    df = spark.readStream.format("cloudFiles") \
        .option("cloudFiles.format", "csv") \
        .option("cloudFiles.schemaLocation", "s3://dbc-s3-landing/trips-analytics/trips/schema") \
        .option("cloudFiles.schemaEvolutionMode", "rescue") \
        .load("s3://dbc-s3-landing/trips-analytics/trips/")
    df = df.withColumnRenamed("distance_travelled(km)", "distance_travelled_km")
    return df