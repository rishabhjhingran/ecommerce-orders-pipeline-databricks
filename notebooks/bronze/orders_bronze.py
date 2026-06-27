# Databricks notebook source
# MAGIC %md
# MAGIC SET THE PARAMETERS FIRST

# COMMAND ----------

catalog_name=dbutils.widgets.get('catalog_name')
bronze_schema=dbutils.widgets.get('bronze_schema')
orders_vol=dbutils.widgets.get('orders_vol')


# COMMAND ----------

df_orders_bronze=(spark.read.
                  format('csv')
                  .option('inferSchema','true')
                  .option('inferColumnTypes','true')
                  .option('header','true')
                  .load(orders_vol)
)
df_orders_bronze.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{bronze_schema}.orders_bronze')
print('Orders broze data created successfully')

# COMMAND ----------

# MAGIC %md
# MAGIC VIEW THE DATA

# COMMAND ----------

display(spark.sql(f'SELECT * from {catalog_name}.{bronze_schema}.orders_bronze'))