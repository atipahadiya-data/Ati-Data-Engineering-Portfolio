-- 6.1 : Load data from S3 
USE DATABASE olist_db;
USE WAREHOUSE OLIST_WH; 
USE SCHEMA RAW;

-- Load orders data
COPY INTO raw.orders
FROM @olist_stage/orders.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');
-- ON_ERROR = 'CONTINUE';

-- Load order_items
COPY INTO raw.order_items
FROM @olist_stage/order_items.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');
-- ON_ERROR = 'CONTINUE';

-- Load customers data
COPY INTO olist_db.raw.customers
FROM @olist_db.raw.olist_stage
FILE_FORMAT = (
    TYPE = 'CSV'
    FIELD_OPTIONALLY_ENCLOSED_BY='"'
    SKIP_HEADER = 1
    ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE
)
ON_ERROR = 'CONTINUE';

-- Load Products data
COPY INTO raw.products
FROM @olist_stage/products.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- Load reviews data
COPY INTO raw.reviews
FROM @olist_stage/order_reviews.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- Load payments data
COPY INTO raw.payments
FROM @olist_stage/order_payments.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- Load sellers data
COPY INTO raw.sellers
FROM @olist_stage/sellers.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- Load Geolocation data 
COPY INTO raw.geolocation
FROM @olist_stage/geolocation.csv
FILE_FORMAT = (TYPE='CSV' SKIP_HEADER=1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');






