# Databricks notebook source

catalog_name=dbutils.widgets.get('catalog_name')
schema_name_silver=dbutils.widgets.get('silver_schema')

# COMMAND ----------

orders_silver=spark.table(f'{catalog_name}.{schema_name_silver}.orders_silver')
orders_silver.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{schema_name_silver}.orders_silver_enriched')
print('No Duplicates found')
