# Databricks notebook source
# MAGIC %md
# MAGIC SET THE VARIABLES

# COMMAND ----------

catalog_name=dbutils.widgets.get('catalog_name')
schema_name_silver=dbutils.widgets.get('silver_schema')

# COMMAND ----------

orders_silver=spark.table(f'{catalog_name}.{schema_name_silver}.orders_silver')
from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number
print('Duplicates found in silver table')
w=Window.partitionBy('order_id').orderBy(col('order_date').desc())
orders_with_rn=orders_silver.withColumn('rn',row_number().over(w))
orders_silver_enriched=orders_with_rn.filter(col('rn')==1).drop('rn')
orders_silver_enriched.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{schema_name_silver}.orders_silver_enriched')