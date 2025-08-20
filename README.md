# Retail ETL Project
## Project Overview
This project is an end to end ETL pipeline for retail data using Airflow with Astro, Snowflake, and AWS S3. 
- Extracts data from S3 bucket and saves files locally
- Transforms, cleans and enriches data
- Validations using Pandera
- Loads data into Snowflake

## Instructions
### Prerequisites
- Docker Desktop installed and running
### Project Setup with Astro CLI
1. Enter the folder’s path: 
```bash
cd retail_etl_project
```

2. If you don't have Astro CLI, install it (Linux example):
 ```bash 
 curl -sSL install.astronomer.io | sudo bash -s
 ```
**This project is already initialized for Astro. Do not run `astro dev init`.**

3. Create virtual environment:
```bash
python3 -m venv .venv
```

4. Activate venv:
```bash
source .venv/bin/activate
```

5. Select the correct interpreter to use.

6. Install all the packages from the requirements.txt file: 
```bash
pip install -r requirements.txt
```

### Config File
 Add your own s3 bucket name and folder by going to `include/config.yaml` file, finding `s3`, next to `bucket` type your bucket name, next to `folder` add your folder name.

### Airflow
1. Start the local Airflow environment using Astro CLI:
```bash
astro dev start
```
2. Once it's running go to http://localhost:8080/

3. From the left panel bar, click on `Admin` -> `Connections` -> `Add Connection` (top right)

4. Snowflake connection:
    - In the `Connection ID` box, type `my_snowflake_conn`
    - For `Connection Type` select `Snowflake`
    - In the `Standard Fields` panel, enter your credentials next to `Login` and `Password`.
    - Expand the `Extra Field JSON` menu and enter this JSON string: <br>
        ```json
        { 
          "account": "YOUR_ACCOUNT_IDENTIFIER",   
          "warehouse": "RETAIL_WH",  
          "database": "RETAIL_DB"   
        }
        ```
        Where next to `"account"` you need to add your Account Identifier. This can be found by going to Snowflake -> Your Account Icon (bottom left) -> Account -> View Account Details. You will see your `Account Identifier` there.
    - Save

5. AWS Connection:
    - In the `Connection ID` box, type `aws_conn_id`
    - Connection Type is `Amazon Web Services`
    - Next to `Login` - add your AWS Access Key ID, next to `Password` - add your AWS Secret Access Key.
    - Save

### Snowflake
 You need to first create all the infrastructure in Snowflake like Database, Schemas, Tables, Warehouse, role, before running the ETL.
 To do that, you can use the below script. Please note that in the last line `GRANT ROLE etl_role TO USER YOURUSER;` you need to replace `YOURUSER` with your username.

 ```sql 
-- 1. Create the Warehouse which we'll use
CREATE OR REPLACE WAREHOUSE RETAIL_WH
    WITH
        WAREHOUSE_SIZE  = 'XSMALL'
        AUTO_SUSPEND    = 300
        AUTO_RESUME     = TRUE;

USE WAREHOUSE RETAIL_WH;

-- 2. Create the database
CREATE OR REPLACE DATABASE RETAIL_DB;

-- 3. Create schemas
CREATE SCHEMA IF NOT EXISTS RETAIL_DB.CLEANSED_LAYER;
CREATE SCHEMA IF NOT EXISTS RETAIL_DB.BUSINESS_LAYER;
CREATE SCHEMA IF NOT EXISTS RETAIL_DB.PRESENTATION_LAYER;

-- 4. Create and define the tables
CREATE OR REPLACE TABLE RETAIL_DB.CLEANSED_LAYER.SALES_DATA (
    sales_id     INT,
    product_id   INT,
    region       STRING,
    quantity     INT,
    price        FLOAT,
    timestamp    DATETIME,
    discount     FLOAT,
    order_status STRING,
    total_sales  FLOAT
);

CREATE OR REPLACE TABLE RETAIL_DB.CLEANSED_LAYER.PRODUCTS_DATA (
    product_id  INT,
    category    STRING,
    brand       STRING,
    rating      FLOAT,
    in_stock    BOOLEAN,
    launch_date DATE
);

CREATE OR REPLACE TABLE RETAIL_DB.CLEANSED_LAYER.MERGED_DATA (
    sales_id     INT,
    product_id   INT,
    region       STRING,
    quantity     INT,
    price        FLOAT,
    timestamp    DATETIME,
    discount     FLOAT,
    order_status STRING,
    total_sales  FLOAT,
    category     STRING,
    brand        STRING,
    rating       FLOAT,
    in_stock     BOOLEAN,
    launch_date  DATE
);

CREATE OR REPLACE TABLE RETAIL_DB.BUSINESS_LAYER.ENRICHED_DATA (
    sales_id     INT,
    product_id   INT,
    region       STRING,
    quantity     INT,
    price        FLOAT,
    timestamp    DATETIME,
    discount     FLOAT,
    order_status STRING,
    total_sales  FLOAT,
    category     STRING,
    brand        STRING,
    rating       FLOAT,
    in_stock     BOOLEAN,
    launch_date  DATE,
    month        STRING,
    weekday      STRING,
    hour         INT,
    sales_bucket STRING
);

CREATE OR REPLACE TABLE RETAIL_DB.PRESENTATION_LAYER.PEAK_SALES_HOURS (
    region       STRING,
    category     STRING,
    hour         INT,
    hourly_sales FLOAT
);

CREATE OR REPLACE TABLE RETAIL_DB.PRESENTATION_LAYER.PRODUCTS_REVENUE (
    product_id       INT,
    category         STRING,
    brand            STRING,
    total_revenue    FLOAT,
    total_units_sold INT,
    average_rating   FLOAT,
    performance_tier STRING
);

CREATE OR REPLACE TABLE RETAIL_DB.PRESENTATION_LAYER.SEASONAL_SALES (
    quarter           STRING,
    category          STRING,
    total_sales       FLOAT,
    total_units_sold  INT
);

CREATE OR REPLACE TABLE RETAIL_DB.PRESENTATION_LAYER.REGION_REVENUE (
    region           STRING,
    total_revenue    FLOAT,
    share            FLOAT,
    cumulative_share FLOAT
);

CREATE OR REPLACE TABLE RETAIL_DB.PRESENTATION_LAYER.ORDER_STATUS_BREAKDOWN (
    week      STRING,
    Completed INT,
    Shipped   INT,
    Pending   INT,
    Returned  INT
);

-- 5. Create the role 
CREATE OR REPLACE ROLE etl_role;

-- 6. Grant privileges to the role 
GRANT USAGE ON WAREHOUSE RETAIL_WH TO ROLE etl_role;
GRANT USAGE ON DATABASE RETAIL_DB TO ROLE etl_role;
GRANT USAGE ON SCHEMA RETAIL_DB.CLEANSED_LAYER TO ROLE etl_role;
GRANT USAGE ON SCHEMA RETAIL_DB.BUSINESS_LAYER TO ROLE etl_role;
GRANT USAGE ON SCHEMA RETAIL_DB.PRESENTATION_LAYER TO ROLE etl_role;

GRANT CREATE TABLE ON SCHEMA RETAIL_DB.CLEANSED_LAYER TO ROLE etl_role;
GRANT CREATE TABLE ON SCHEMA RETAIL_DB.BUSINESS_LAYER TO ROLE etl_role;
GRANT CREATE TABLE ON SCHEMA RETAIL_DB.PRESENTATION_LAYER TO ROLE etl_role;

GRANT INSERT, SELECT
    ON ALL TABLES IN SCHEMA RETAIL_DB.CLEANSED_LAYER TO ROLE etl_role;
GRANT INSERT, SELECT
    ON ALL TABLES IN SCHEMA RETAIL_DB.BUSINESS_LAYER TO ROLE etl_role;
GRANT INSERT, SELECT
    ON ALL TABLES IN SCHEMA RETAIL_DB.PRESENTATION_LAYER TO ROLE etl_role;

-- 7. Assign the role to User. 
/* Please note that you need to change 'YOURUSER' with your own username */
GRANT ROLE etl_role TO USER YOURUSER;
``` 

### Run
 From Airflow, trigger the `retail_etl_dag`

 ### Review the data in Snowflake
 You can use the below SQL queries to review the end results.
 ```sql
 -- Review the data in each table

SELECT * FROM RETAIL_DB.CLEANSED_LAYER.SALES_DATA

SELECT * FROM RETAIL_DB.CLEANSED_LAYER.PRODUCTS_DATA;

SELECT * FROM RETAIL_DB.CLEANSED_LAYER.MERGED_DATA;

SELECT * FROM RETAIL_DB.BUSINESS_LAYER.ENRICHED_DATA;

SELECT * FROM RETAIL_DB.PRESENTATION_LAYER.PEAK_SALES_HOURS;

SELECT * FROM RETAIL_DB.PRESENTATION_LAYER.PRODUCTS_REVENUE;

SELECT * FROM RETAIL_DB.PRESENTATION_LAYER.REGION_REVENUE;

SELECT * FROM RETAIL_DB.PRESENTATION_LAYER.SEASONAL_SALES;

SELECT * FROM RETAIL_DB.PRESENTATION_LAYER.ORDER_STATUS_BREAKDOWN;
```