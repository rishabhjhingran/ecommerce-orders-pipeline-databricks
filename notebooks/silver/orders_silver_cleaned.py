# Databricks notebook source
# MAGIC %md
# MAGIC ADD JOB PARAMETERS

# COMMAND ----------

catalog_name=dbutils.widgets.get('catalog_name')
schema_name_silver=dbutils.widgets.get('silver_schema')
schema_name_bronze=dbutils.widgets.get('bronze_schema')

# COMMAND ----------

# MAGIC %md
# MAGIC ADD THE DATA TYPES AND CREATE THE CLEANED TABLE.

# COMMAND ----------

from pyspark.sql.functions import col
orders_silver=(spark.read.table(f'{catalog_name}.{schema_name_bronze}.orders_bronze')
                       .select(
                           col('orderId').cast('int').alias('order_id'),
                           col('orderDate').cast('date').alias('order_date'),
                           col('customerID').cast('int').alias('customer_id'),
                           col('totalAmount').cast('double').alias('total_amount')
                           ,col('status').cast('string').alias('status')

                       )
)
display(orders_silver)
orders_silver.write.format('delta').mode('overwrite').saveAsTable(f'{catalog_name}.{schema_name_silver}.orders_silver')
print(f'Orders Silver data created at {catalog_name}.{schema_name_silver}.orders_silver')

# COMMAND ----------

# MAGIC %md
# MAGIC NOW WE WILL FIND OUT THAT IF OUR DATA HAS DUPLICATE VALUES 
# MAGIC

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import col, row_number
w=Window.partitionBy('order_id').orderBy(col('order_date').desc())
orders_with_rn=orders_silver.withColumn('rn',row_number().over(w))
display(orders_with_rn)

# COMMAND ----------

# MAGIC %md
# MAGIC Now Lets find the duplicates

# COMMAND ----------

total=orders_silver.count()
unique=orders_with_rn.filter(col('rn')==1).count()
duplicate_records=total!=unique
print(f'Total records : {total}')
print(f'Unique records: {unique}')
print(f'Duplicate records : {duplicate_records}')
dbutils.jobs.taskValues.set('duplicates_found',str(duplicate_records))
print(f'Set values to {duplicate_records}')