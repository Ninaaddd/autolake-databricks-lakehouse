# Ingests a CSV file into a Lakeflow Declarative Pipeline table, sanitizes column names, and adds metadata columns.

from pyspark.sql.functions import current_timestamp, lit
import dlt
import re

dbutils.widgets.text('raw_path','/Volumes/pricelens/default/raw/catalogs.csv','Raw Path')
raw_path = dbutils.widgets.get('raw_path')
raw_path = "/Volumes/pricelens/default/raw/catalogs.csv"

@dlt.table(
    name="catalogs_dlt",
    comment="This is an csv file ingestion table"
)
def catalogs_dlt():
    df = spark.read.format("csv") \
    .option("header","true") \
    .option("inferSchema","true") \
    .option("delimiter",";") \
    .load(raw_path) \
    .withColumn("load_dt",current_timestamp()) \
    .withColumn("source",lit(raw_path))

    sanitized_columns = [
        re.sub(r'\W+', '_', col).lower() for col in df.columns
    ]
    df = df.toDF(*sanitized_columns)

    return df