# Databricks notebook source
# MAGIC %md
# MAGIC > LAKEFLOW JOBS 
# MAGIC - Lakeflow Jobs are used to perform orchestration.
# MAGIC - the challenge with third party orchestration tools -- not unified with delta lake,integration becomes hard.
# MAGIC
# MAGIC > JOBS
# MAGIC - it consisits of 1 or more tasks.
# MAGIC
# MAGIC > TASKS 
# MAGIC - A single unit of work
# MAGIC - it can execute specific workloads such as notebook,scripts,sql ect.
# MAGIC
# MAGIC > We can have conditional or sequential tasks 
# MAGIC - each of job has multiple tasks
# MAGIC - you are going to give it a flow.
# MAGIC - ingesting customers from raw layer
# MAGIC - ingesting orders from a volume.
# MAGIC
# MAGIC > Think of Job as a container which holds the entire workflow
# MAGIC - when you create a job you can set specific configurations for each particular task 
# MAGIC   - defining the path of code
# MAGIC   - setting parameters.
# MAGIC   - enable the notifications
# MAGIC   - retry policies
# MAGIC
# MAGIC > TYPE OF TASKS -
# MAGIC 1. task1->task2 [Sequential]
# MAGIC 2. task 3 task4 [Parallel]
# MAGIC 3. [Conditional] -> more advanced.
# MAGIC 4. [For Each] -- similar processing of tasks --- same code with different values.
# MAGIC
# MAGIC > TRIGGERS
# MAGIC - scheduled
# MAGIC - file arrival
# MAGIC - table trigger
# MAGIC - continous [ this will keep on running]
# MAGIC - manual [ manually run the tasks/jobs]

# COMMAND ----------

# MAGIC %md
# MAGIC > MEDALLIAN ARCHITECTURE
# MAGIC - Bronze->Silver->Gold
# MAGIC   - depends on business logic
# MAGIC   - left to right data quality improves.
# MAGIC   - based on personas it will be required.
# MAGIC
# MAGIC Orders and Customers Data set we will use .
# MAGIC Customers -- from the table 
# MAGIC Orders -- from the volume 
# MAGIC
# MAGIC > You can view that in the TableCreationAndVolumeForDemo notebook.
# MAGIC - Customer raw and Orders raw are now ready 
# MAGIC - We will use the schema we created in the notebook to process our data.
# MAGIC
# MAGIC > SET THE PARAMETERS AT JOB LEVELS
# MAGIC - catalog = the catalog name
# MAGIC - ingest_schema = the schema for ingestion
# MAGIC - broze_schema = the schema for bronze table.
# MAGIC - silver_schema = the schema for silver table.
# MAGIC - gold_schema = schema for gold table 
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### CUSTOMERS ---
# MAGIC 1. CUSTOMERS_BRONZE <br>
# MAGIC   - for this we will create a sql file as a task.
# MAGIC   - name it as customers_bronze.sql
# MAGIC
# MAGIC   I have tried to enter the data dynamically from a job in an sql file but it gives error
# MAGIC     - we cannot put values dynamically in a sql file we will have to create a notebook .
# MAGIC     - we can also achieve this by using pipeline.
# MAGIC 2. CUSTOMERS_SILVER_CLEANED
# MAGIC   - for this we will create a python notebook
# MAGIC   - name it as customers_cleaned
# MAGIC 3. CUSTOMERS_SILVER_ENRICHED
# MAGIC   - Here we will add the column state from reading it of a different json file that we will place under directory states
# MAGIC   - Read it create the join and then view the data
# MAGIC   - Name the file as customers_enriched
# MAGIC   - In this scenario we will also add a task parameter that gives us the current timestamp
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC > AFTER WE ARE DONE WITH THE CUSTOMERS TABLE NOW LETS MOVE ON TO THE ORDERS TABLE

# COMMAND ----------

# MAGIC %md
# MAGIC ### ORDERS
# MAGIC 1. ORDERS_BRONZE
# MAGIC   - create a notebook orders_bronze
# MAGIC   - read the csv file 
# MAGIC   - set the table values
# MAGIC 2. ORDERS_SILVER
# MAGIC   - create a notebook names orders_bronze_cleaned
# MAGIC   - clean the data and add to the silver layer
# MAGIC   - verify if their are any duplicates 
# MAGIC   - we will set the parameters so that the other tasks can use this value
# MAGIC 3. ORDERS_SILVER_ENRICHED
# MAGIC   This will use two notebooks using the if else condition logic 
# MAGIC -   If duplicates -
# MAGIC     - create a notebook names orders_deduplicate_records
# MAGIC     - if there are duplicates remove them and create a orders_silver_enriched table 
# MAGIC -   If not duplicates -
# MAGIC     - create a notebook names orders_deduplicate_records
# MAGIC     - write the data into silver enriched table 
# MAGIC
# MAGIC   

# COMMAND ----------

# MAGIC %md
# MAGIC AFTER THAT WE ARE GOING TO CREATE THE GOLD LAYER

# COMMAND ----------

# MAGIC %md
# MAGIC ### GOLD_LAYER
# MAGIC 1. CITY_WISE_SALES
# MAGIC - use the silver enriched tables of customers and orders with join and find the sales for each city
# MAGIC - use the gold schema to store the table
# MAGIC - create a python file with name city_wise_gold.
# MAGIC
# MAGIC 2. STATE_WISE_SALES
# MAGIC - this will be done using jobs and we will just create a dynamic python file that will generate our tables.
# MAGIC - create a python file state_wise_sales

# COMMAND ----------

