# Databricks notebook source
from datetime import date

from pyspark.sql import functions as F

dbutils.widgets.text("run_date", "")
dbutils.widgets.text("catalog", "main")
dbutils.widgets.text("schema", "commerce")

run_date = date.fromisoformat(dbutils.widgets.get("run_date"))
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

bronze_table = f"{catalog}.{schema}.bronze_orders_raw"
silver_table = f"{catalog}.{schema}.silver_orders"

spark.conf.set("spark.sql.session.timeZone", "UTC")
orders = (
    spark.table(bronze_table)
    .select(
        F.col("order_id").cast("string").alias("order_id"),
        F.col("customer_id").cast("string").alias("customer_id"),
        F.to_timestamp("order_timestamp").alias("order_timestamp"),
        F.to_date("order_timestamp").alias("order_date"),
        F.col("status").cast("string").alias("status"),
        F.col("amount").cast("decimal(18,2)").alias("amount"),
        F.col("_source_file"),
        F.col("_ingest_timestamp"),
    )
    .where((F.col("order_date") == F.lit(run_date)) & F.col("order_id").isNotNull())
    .groupBy("order_id")
    .agg(
        F.count_distinct(F.struct("customer_id", "order_timestamp", "status", "amount")).alias("versions"),
        F.min(
            F.struct(
                "_ingest_timestamp", "_source_file", "customer_id",
                "order_timestamp", "order_date", "status", "amount",
            )
        ).alias("first_delivery"),
    )
)

if orders.isEmpty():
    raise ValueError(f"No orders for {run_date}")

if not orders.where(F.col("versions") > 1).isEmpty():
    raise ValueError(f"Conflicting order versions for {run_date}")

orders = orders.select(
    "order_id",
    "first_delivery.customer_id",
    "first_delivery.order_timestamp",
    "first_delivery.order_date",
    "first_delivery.status",
    "first_delivery.amount",
    "first_delivery._source_file",
    "first_delivery._ingest_timestamp",
)
if spark.catalog.tableExists(silver_table):
    orders.write.format("delta").mode("overwrite").option(
        "replaceWhere", f"order_date = DATE '{run_date}'"
    ).saveAsTable(silver_table)
else:
    orders.write.format("delta").partitionBy("order_date").saveAsTable(silver_table)
