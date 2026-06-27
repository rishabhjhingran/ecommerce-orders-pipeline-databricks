# Databricks notebook source
# MAGIC %md
# MAGIC SET PARAMETERS IF NOT AVAILABLE FROM JOBS

# COMMAND ----------

catalog_name=dbutils.widgets.get('catalog_name')
schema_name_silver=dbutils.widgets.get('silver_schema')
schema_name_bronze=dbutils.widgets.get('bronze_schema')

# COMMAND ----------

# MAGIC %md
# MAGIC CLEAN DATA AND CREATE THE TABLE

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.jobs_silver.customers_silver_cleaned

# COMMAND ----------

from pyspark.sql.functions import col 
df_customer=(spark.table(f"{catalog_name}.{schema_name_bronze}.customers_bronze")
             .filter(col('end_date').isNull())
             .select(
                col('customer_id').alias('customer_id'),
                col('customer_name').alias('customer_name'),
                col('contact_number').alias('contact_number'),
                col('email').alias('email'),
                col('address').alias('city'),
                col('dob').alias('dob'),
                col('customer_since').alias('customer_since'),
                col('start_date').alias('effective_start_date')
                                       
             )
)
df_customer.write.format('delta').mode('overwrite').saveAsTable(f"{catalog_name}.{schema_name_silver}.customers_silver_cleaned")
print('Customer Cleaned Data created')


# COMMAND ----------

# MAGIC %md
# MAGIC Run the query to view the data

# COMMAND ----------

display(spark.sql(f'SELECT * from {catalog_name}.{schema_name_silver}.customers_silver_cleaned;'))