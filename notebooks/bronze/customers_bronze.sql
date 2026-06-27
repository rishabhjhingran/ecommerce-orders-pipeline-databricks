
CREATE OR REPLACE TABLE workspace.jobs_bronze.customers_bronze AS 
SELECT 
    CustomerID as customer_id,
    CustomerName as customer_name ,
    ContactNumber as contact_number, 
    Email as email,
    Address as address,
    DateOfBirth as dob,
    RegistrationDate as customer_since,
    EffectiveStartDate as start_date,
    EffectiveEndDate as end_date
    from workspace.ingest_data.customers;