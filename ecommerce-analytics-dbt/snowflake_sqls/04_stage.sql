-- 3.1 :Create external stage

USE DATABASE olist_db;
USE WAREHOUSE OLIST_WH; 
USE SCHEMA RAW;

CREATE OR REPLACE STAGE olist_stage
URL='s3://olist-data-bucket-ati'
CREDENTIALS=(AWS_KEY_ID='' AWS_SECRET_KEY='');

--List @olist_stage

-- Grant stage access 
GRANT USAGE ON STAGE olist_db.raw.olist_stage TO ROLE ETL_SERVICE;
GRANT USAGE ON STAGE olist_db.raw.olist_stage TO ROLE DATA_ENGINEER;






