-- 5.1 : create raw tables 
USE DATABASE olist_db;
USE WAREHOUSE OLIST_WH; 
USE SCHEMA RAW;

/* orders */

CREATE OR REPLACE TABLE raw.orders (
order_id STRING,
customer_id STRING,
order_status STRING,
order_purchase_timestamp TIMESTAMP,
order_approved_at TIMESTAMP,
order_delivered_carrier_date TIMESTAMP,
order_delivered_customer_date TIMESTAMP,
order_estimated_delivery_date TIMESTAMP
);

/* order_items */

CREATE OR REPLACE TABLE raw.order_items (
order_id STRING,
order_item_id INT,
product_id STRING,
seller_id STRING,
shipping_limit_date TIMESTAMP,
price FLOAT,
freight_value FLOAT
);

/* Customers */

CREATE OR REPLACE TABLE raw.customers (
customer_id STRING,
customer_unique_id STRING,
customer_zip_code_prefix INT,
customer_city STRING,
customer_state STRING
);

/* Products */

CREATE OR REPLACE TABLE raw.products (
product_id STRING,
product_category_name STRING,
product_name_length INT,
product_description_length INT,
product_photos_qty INT,
product_weight_g INT,
product_length_cm INT,
product_height_cm INT,
product_width_cm INT
);

/* Reviews */

CREATE OR REPLACE TABLE raw.reviews (
review_id STRING,
order_id STRING,
review_score INT,
review_comment_title STRING,
review_comment_message STRING,
review_creation_date DATE
);

/* Payments */

CREATE OR REPLACE TABLE raw.payments (
order_id STRING,
payment_sequential INT,
payment_type STRING,
payment_installments INT,
payment_value FLOAT
);

/* Sellers */

CREATE OR REPLACE TABLE raw.sellers (
seller_id STRING,
seller_zip_code_prefix INT,
seller_city STRING,
seller_state STRING
);

/* Geolocation */

CREATE OR REPLACE TABLE raw.geolocation (
geolocation_zip_code_prefix INT,
geolocation_lat FLOAT,
geolocation_lng FLOAT,
geolocation_city STRING,
geolocation_state STRING
);

