# Databricks notebook source
# MAGIC %md
# MAGIC ### CREATE SCHEMA AND VOLUME FOR THE NEW DEMO

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS Lakeflow_Jobs;
# MAGIC CREATE VOLUME IF NOT EXISTS Lakeflow_Jobs.Jobs;
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC CREATE A DIRECTORY ORDERS TO STORE ORDERS TABLE DATA 

# COMMAND ----------

dbutils.fs.mkdirs('/Volumes/workspace/lakeflow_jobs/jobs/orders')

# COMMAND ----------

# MAGIC %md
# MAGIC Upload the orders data to volume

# COMMAND ----------

# MAGIC %md 
# MAGIC CREATE A TABLE TO USE IT FOR CUSTOMERS TABLE DATA SOURCE
# MAGIC - Create a ingest data schema where you will keep your ingesting tables.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS ingest_data;

# COMMAND ----------

# MAGIC %md
# MAGIC - Create customers table

# COMMAND ----------

# MAGIC %sql
# MAGIC -- CREATE TABLE
# MAGIC CREATE TABLE IF NOT EXISTS  ingest_data.customers(
# MAGIC     CustomerID INT,
# MAGIC     CustomerName STRING,
# MAGIC     ContactNumber STRING, 
# MAGIC     Email STRING,
# MAGIC     Address STRING,
# MAGIC     DateOfBirth DATE,
# MAGIC     RegistrationDate DATE,
# MAGIC     EffectiveStartDate TIMESTAMP,
# MAGIC     EffectiveEndDate TIMESTAMP
# MAGIC ) USING DELTA
# MAGIC TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC - Insert records into customers table

# COMMAND ----------

# MAGIC %sql
# MAGIC USE SCHEMA ingest_data;
# MAGIC -- CURRENT VERSIONS (your original data; EffectiveEndDate = NULL)
# MAGIC INSERT INTO customers VALUES
# MAGIC ('1','Tara Yadav','9682667034','diya.desai@hotmail.com','Bhopal','1980-01-01','2020-01-01', current_timestamp(), NULL),
# MAGIC ('2','Vivaan Joshi','9367873685','nikhil.patel@gmail.com','Visakhapatnam','1980-01-08','2020-01-04', current_timestamp(), NULL),
# MAGIC ('3','Tara Bhatt','9537576916','ananya.patel@hotmail.com','Chennai','1980-01-15','2020-01-07', current_timestamp(), NULL),
# MAGIC ('4','Vihaan Nair','9438442737','meera.singh@hotmail.com','Thane','1980-01-22','2020-01-10', current_timestamp(), NULL),
# MAGIC ('5','Saanvi Gupta','9160494581','vivaan.agarwal@outlook.com','Vadodara','1980-01-29','2020-01-13', current_timestamp(), NULL),
# MAGIC ('6','Aarav Bhatt','9534050225','diya.agarwal@gmail.com','Patna','1980-02-05','2020-01-16', current_timestamp(), NULL),
# MAGIC ('7','Rohan Patel','9781548245','aryan.joshi@hotmail.com','Indore','1980-02-12','2020-01-19', current_timestamp(), NULL),
# MAGIC ('8','Meera Jain','9215158173','aryan.rao@outlook.com','Delhi','1980-02-19','2020-01-22', current_timestamp(), NULL),
# MAGIC ('9','Saanvi Gupta','9720248136','rohan.bhatt@yahoo.com','Ludhiana','1980-02-26','2020-01-25', current_timestamp(), NULL),
# MAGIC ('10','Vihaan Agarwal','9668523834','saanvi.sharma@outlook.com','Lucknow','1980-03-04','2020-01-28', current_timestamp(), NULL),
# MAGIC ('11','Rohan Yadav','9969140009','ishaan.singh@gmail.com','Kanpur','1980-03-11','2020-01-31', current_timestamp(), NULL),
# MAGIC ('12','Aarav Joshi','9581733251','kavya.reddy@yahoo.com','Lucknow','1980-03-18','2020-02-03', current_timestamp(), NULL),
# MAGIC ('13','Meera Bhatt','9389797496','vihaan.jain@gmail.com','Mumbai','1980-03-25','2020-02-06', current_timestamp(), NULL),
# MAGIC ('14','Manan Iyer','9270284531','krish.patel@yahoo.com','Bhopal','1980-04-01','2020-02-09', current_timestamp(), NULL),
# MAGIC ('15','Advika Gupta','9394139940','manan.choudhury@hotmail.com','Pune','1980-04-08','2020-02-12', current_timestamp(), NULL),
# MAGIC ('16','Vihaan Verma','9299923279','vivaan.bhatt@hotmail.com','Bengaluru','1980-04-15','2020-02-15', current_timestamp(), NULL),
# MAGIC ('17','Tara Bhatt','9498213461','kavya.verma@yahoo.com','Delhi','1980-04-22','2020-02-18', current_timestamp(), NULL),
# MAGIC ('18','Diya Agarwal','9109402581','nikhil.shah@gmail.com','Indore','1980-04-29','2020-02-21', current_timestamp(), NULL),
# MAGIC ('19','Prisha Bhat','9678462978','nikhil.yadav@gmail.com','Ghaziabad','1980-05-06','2020-02-24', current_timestamp(), NULL),
# MAGIC ('20','Krish Sharma','9626702643','kavya.bhat@hotmail.com','Bengaluru','1980-05-13','2020-02-27', current_timestamp(), NULL),
# MAGIC ('21','Tara Verma','9859917249','tara.jain@yahoo.com','Vadodara','1980-05-20','2020-03-01', current_timestamp(), NULL),
# MAGIC ('22','Kabir Rao','9894536295','vihaan.shah@yahoo.com','Patna','1980-05-27','2020-03-04', current_timestamp(), NULL),
# MAGIC ('23','Vihaan Nair','9864467575','aarav.iyer@outlook.com','Ahmedabad','1980-06-03','2020-03-07', current_timestamp(), NULL),
# MAGIC ('24','Rohan Yadav','9870465008','rohan.choudhury@hotmail.com','Jaipur','1980-06-10','2020-03-10', current_timestamp(), NULL),
# MAGIC ('25','Arjun Joshi','9275730158','advika.jain@outlook.com','Bengaluru','1980-06-17','2020-03-13', current_timestamp(), NULL),
# MAGIC ('26','Nikhil Reddy','9629593712','diya.desai@yahoo.com','Vadodara','1980-06-24','2020-03-16', current_timestamp(), NULL),
# MAGIC ('27','Diya Desai','9717610700','aarav.joshi@hotmail.com','Thane','1980-07-01','2020-03-19', current_timestamp(), NULL),
# MAGIC ('28','Rohan Joshi','9103108033','meera.shah@outlook.com','Delhi','1980-07-08','2020-03-22', current_timestamp(), NULL),
# MAGIC ('29','Arjun Yadav','9444790238','kabir.patel@gmail.com','Lucknow','1980-07-15','2020-03-25', current_timestamp(), NULL),
# MAGIC ('30','Arjun Gupta','9247812034','kavya.mehta@hotmail.com','Bhopal','1980-07-22','2020-03-28', current_timestamp(), NULL),
# MAGIC ('31','Prisha Agarwal','9458140537','ananya.joshi@gmail.com','Hyderabad','1980-07-29','2020-03-31', current_timestamp(), NULL),
# MAGIC ('32','Ananya Patel','9181941035','kabir.choudhury@outlook.com','Mumbai','1980-08-05','2020-04-03', current_timestamp(), NULL),
# MAGIC ('33','Vivaan Singh','9511942388','saanvi.patel@hotmail.com','Patna','1980-08-12','2020-04-06', current_timestamp(), NULL),
# MAGIC ('34','Aarav Reddy','9522930495','meera.reddy@gmail.com','Visakhapatnam','1980-08-19','2020-04-09', current_timestamp(), NULL),
# MAGIC ('35','Riya Jain','9428804190','aryan.yadav@outlook.com','Vadodara','1980-08-26','2020-04-12', current_timestamp(), NULL),
# MAGIC ('36','Manan Desai','9888979277','nikhil.bhatt@hotmail.com','Pune','1980-09-02','2020-04-15', current_timestamp(), NULL),
# MAGIC ('37','Ananya Shah','9436566647','manan.agarwal@yahoo.com','Ludhiana','1980-09-09','2020-04-18', current_timestamp(), NULL),
# MAGIC ('38','Kabir Reddy','9584705224','aarav.bhat@yahoo.com','Delhi','1980-09-16','2020-04-21', current_timestamp(), NULL),
# MAGIC ('39','Nikhil Singh','9504675679','aryan.joshi@yahoo.com','Mumbai','1980-09-23','2020-04-24', current_timestamp(), NULL),
# MAGIC ('40','Kavya Gupta','9463516169','krish.singh@yahoo.com','Chennai','1980-09-30','2020-04-27', current_timestamp(), NULL)
# MAGIC ;
# MAGIC
# MAGIC -- HISTORICAL VERSIONS (SCD2) FOR A FEW CUSTOMERS
# MAGIC -- These represent the prior state and are end-dated just before now.
# MAGIC
# MAGIC -- Customer 1: previously lived in Indore, different email
# MAGIC INSERT INTO customers VALUES
# MAGIC ('1','Tara Yadav','9682667034','tara.yadav@gmail.com','Indore',
# MAGIC  '1980-01-01','2020-01-01',
# MAGIC  current_timestamp() - INTERVAL 30 DAYS,
# MAGIC  current_timestamp() - INTERVAL 1 SECOND);
# MAGIC
# MAGIC -- Customer 5: older phone and city
# MAGIC INSERT INTO customers VALUES
# MAGIC ('5','Saanvi Gupta','9160490000','vivaan.agarwal@outlook.com','Surat',
# MAGIC  '1980-01-29','2020-01-13',
# MAGIC  current_timestamp() - INTERVAL 45 DAYS,
# MAGIC  current_timestamp() - INTERVAL 1 SECOND);
# MAGIC
# MAGIC -- Customer 7: older email
# MAGIC INSERT INTO customers VALUES
# MAGIC ('7','Rohan Patel','9781548245','rohan.patel@yahoo.com','Indore',
# MAGIC  '1980-02-12','2020-01-19',
# MAGIC  current_timestamp() - INTERVAL 60 DAYS,
# MAGIC  current_timestamp() - INTERVAL 1 SECOND);
# MAGIC
# MAGIC -- Customer 10: previously in Delhi
# MAGIC INSERT INTO customers VALUES
# MAGIC ('10','Vihaan Agarwal','9668523834','saanvi.sharma@outlook.com','Delhi',
# MAGIC  '1980-03-04','2020-01-28',
# MAGIC  current_timestamp() - INTERVAL 90 DAYS,
# MAGIC  current_timestamp() - INTERVAL 1 SECOND);
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC VIEW THE DATA

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * from customers;

# COMMAND ----------

# MAGIC %md
# MAGIC > Now our ingestion layer is complete , now lets create notebooks and files to create our tables.

# COMMAND ----------

# MAGIC %md
# MAGIC CREATE bronze silver and gold schema

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs_bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs_silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS jobs_gold;

# COMMAND ----------

# MAGIC %md
# MAGIC CREATE THE DIRECTORY TO PLACE YOUR STATES JSON FILE

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW CURRENT SCHEMA;

# COMMAND ----------

# MAGIC %sql
# MAGIC USE SCHEMA lakeflow_jobs;
# MAGIC

# COMMAND ----------

dbutils.fs.mkdirs('/Volumes/workspace/lakeflow_jobs/jobs/states')

# COMMAND ----------

# MAGIC %md
# MAGIC UPLOAD THE JSON FILE