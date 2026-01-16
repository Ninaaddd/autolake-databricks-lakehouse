# Lakeflow Declarative Pipeline for catalog data: bronze ingestion, null quarantine, and silver cleaning

from pyspark.sql.functions import col, when, sum
from functools import reduce
import dlt

@dlt.table
def bronze_catalogs():
    df_catalogs = spark.read.table("pricelens.bronze.catalogs_dlt")
    return df_catalogs


def null_counts(df):
    null_counts_df = df.select([
        sum(when(col(c).isNull(), 1).otherwise(0)).alias(c)
        for c in df.columns
    ])
    return null_counts_df

@dlt.table(
    name="pricelens.silver.quarantine_dlt",
    comment="Quarantined rows with nulls from catalogs"
)
def quarantine_table():
    df = dlt.read("bronze_catalogs")
    if not df.columns:
        return spark.createDataFrame([], "string")
    null_filter = reduce(
        lambda a, b: a | b,
        [col(c).isNull() for c in df.columns]
    )
    df_csv_quarantined = df.filter(null_filter)
    return df_csv_quarantined

@dlt.table(
    name="pricelens.silver.catalogs_dlt",
    comment="Cleaned catalogs data after removing rows with nulls (Bronze to Silver)."
)
def catalogs_dlt():
    df = dlt.read("bronze_catalogs")
    df_cleaned = df.dropna()
    return df_cleaned