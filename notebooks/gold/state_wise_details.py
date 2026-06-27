# Databricks notebook source
from pyspark.sql.functions import sum,current_timestamp,col
catalog_name=dbutils.widgets.get('catalog_name')
schema_name_gold=dbutils.widgets.get('gold_schema')
state_param=dbutils.widgets.get("state")
print(f'Proceeding with state {state_param}')
city_wise=spark.table(f'{catalog_name}.{schema_name_gold}.sales_by_city')
state=city_wise.filter(col('state')==state_param)
state_final_df=state.withColumn('target_city',col('total_sales')>10000)
state_final_df.write.format('delta').option("mergeSchema", "true").mode('overwrite').saveAsTable(f'{catalog_name}.{schema_name_gold}.state_sales_{state_param.lower()}')


