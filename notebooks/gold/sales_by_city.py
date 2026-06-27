# Databricks notebook source
from pyspark.sql.functions import col,sum
catalog_name=dbutils.widgets.get('catalog_name')
schema_name_silver=dbutils.widgets.get('silver_schema')
schema_name_gold=dbutils.widgets.get('gold_schema')
orders=spark.table(f'{catalog_name}.{schema_name_silver}.orders_silver_enriched')
customers=spark.table(f'{catalog_name}.{schema_name_silver}.customers_silver_enriched')
gold_table = (
    orders.join(customers, on='customer_id', how='inner')
    .filter(
        col('city').isNotNull() & col('state').isNotNull()
    )
    .groupBy('city','state')
    .agg(
        sum('total_amount').alias('total_sales')
    )
)
gold_table.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{schema_name_gold}.sales_by_city')