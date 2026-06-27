# Databricks notebook source
# MAGIC %md
# MAGIC CREATE VARIABLES.

# COMMAND ----------

import datetime as dt
catalog_name=dbutils.widgets.get('catalog_name')
silver_schema=dbutils.widgets.get('silver_schema')
current_job_run_time=dbutils.widgets.get('current_job_run_time')

# COMMAND ----------

# MAGIC %md
# MAGIC READ TABLE CREATE JOIN AND THEN VIEW THE DATA

# COMMAND ----------

from pyspark.sql.functions import col,lit
customer_cleaned=spark.table(f'{catalog_name}.{silver_schema}.customers_silver_cleaned')
city_state=spark.read.json('/Volumes/workspace/lakeflow_jobs/jobs/states/')
customer_enriched = (
    customer_cleaned
    .join(city_state, 'city', 'left')
    .withColumn('Job_Run_Time', lit(current_job_run_time))
    .drop(city_state.city).drop(city_state._corrupt_record)
)
#display(customer_enriched)
customer_enriched.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{silver_schema}.customers_silver_enriched')
print('Customer Enriched Data Successfully created.')


# COMMAND ----------

# MAGIC %md
# MAGIC VIEW THE DATA

# COMMAND ----------

display(spark.sql(f'Select * from {catalog_name}.{silver_schema}.customers_silver_enriched'))