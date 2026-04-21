-- ─────────────────────────────────────────────────────────────
-- STEP 1: CREATE WAREHOUSE
-- A warehouse is the compute engine that runs queries.
-- STOCKSTREAM_WH is dedicated to this pipeline.
-- X-SMALL is the smallest size — cheapest for development.
-- AUTO_SUSPEND = pauses after 60 seconds of inactivity.
-- AUTO_RESUME = starts automatically when a query runs.
-- ─────────────────────────────────────────────────────────────

CREATE WAREHOUSE IF NOT EXISTS STOCKSTREAM_WH
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND = 60
    AUTO_RESUME = TRUE
    COMMENT = 'Warehouse for StockStream pipeline';

 -- ─────────────────────────────────────────────────────────────
-- STEP 2: CREATE DATABASE
-- One database for the entire StockStream project.
-- ─────────────────────────────────────────────────────────────

CREATE DATABASE IF NOT EXISTS STOCKSTREAM
    COMMENT = 'StockStream real-time stock market pipeline';

USE DATABASE STOCKSTREAM;


-- ─────────────────────────────────────────────────────────────
-- STEP 3: CREATE SCHEMAS
-- RAW     = exact copy of S3 data, no transformation
-- STAGING = cleaned, typed, deduped data
-- DIM     = dimension tables (ticker, date, sector)
-- FCT     = fact tables (trades, quotes, daily summary)
-- MART    = final reporting models
-- ─────────────────────────────────────────────────────────────

CREATE SCHEMA IF NOT EXISTS RAW
    COMMENT = 'Raw data loaded directly from S3 — no transformation';

CREATE SCHEMA IF NOT EXISTS STAGING
    COMMENT = 'Cleaned and typed data — nulls handled, duplicates removed';

CREATE SCHEMA IF NOT EXISTS DIM
    COMMENT = 'Dimension tables — ticker info, date calendar, sectors';

CREATE SCHEMA IF NOT EXISTS FCT
    COMMENT = 'Fact tables — OHLCV trades, quotes, daily summaries';

CREATE SCHEMA IF NOT EXISTS MART
    COMMENT = 'Final reporting models for dashboards and analysis';



-- ─────────────────────────────────────────────────────────────
-- STEP 4: CREATE RAW TABLES
-- These tables store the exact JSON records from S3.
-- VARIANT type stores raw JSON — no schema enforcement.
-- This is intentional for the raw layer — preserve everything.
-- ─────────────────────────────────────────────────────────────

USE SCHEMA RAW;

CREATE TABLE IF NOT EXISTS RAW.TRADES (
    raw_data          VARIANT,
    -- VARIANT stores any JSON structure.
    -- No fixed columns — stores the entire JSON object as-is.
    -- Example: {"ticker":"AAPL","open":189.45,"high":190.12,...}

    loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    -- When this record was loaded into Snowflake.
    -- TIMESTAMP_NTZ = timestamp with no timezone (UTC assumed).
    -- DEFAULT CURRENT_TIMESTAMP() fills automatically on insert.

    source_file       VARCHAR
    -- Which S3 file this record came from.
    -- Example: raw/trades/AAPL/2024-03-15.json
    -- Used for debugging and data lineage.
);

CREATE TABLE IF NOT EXISTS RAW.QUOTES (
    raw_data          VARIANT,
    loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file       VARCHAR
);

CREATE TABLE IF NOT EXISTS RAW.FUNDAMENTALS (
    raw_data          VARIANT,
    loaded_at         TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    source_file       VARCHAR
);


-- ─────────────────────────────────────────────────────────────
-- STEP 5: CREATE S3 INTEGRATION
-- Allows Snowflake to access your AWS S3 bucket securely.
-- Uses IAM roles — no hardcoded AWS credentials in Snowflake.
-- ─────────────────────────────────────────────────────────────

CREATE STORAGE INTEGRATION IF NOT EXISTS S3_STOCKSTREAM_INTEGRATION
    TYPE = EXTERNAL_STAGE
    STORAGE_PROVIDER = 'S3'
    ENABLED = TRUE
    STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::941642978530:role/snowflake-s3-role'
    -- Replace YOUR_AWS_ACCOUNT_ID with your actual AWS account ID.
    -- Found at: AWS Console → top right → account number
    -- We will create this IAM role in the next step.

    STORAGE_ALLOWED_LOCATIONS = ('s3://stockstream-data-11/');
    -- Which S3 paths Snowflake is allowed to access.
    -- Restricting to stockstream-data/ for security.


-- ─────────────────────────────────────────────────────────────
-- STEP 6: GET THE AWS IAM VALUES FROM SNOWFLAKE
-- After creating the integration, run this command.
-- Copy the output values — you need them to set up the IAM role.
-- ─────────────────────────────────────────────────────────────

DESC INTEGRATION S3_STOCKSTREAM_INTEGRATION;
-- This returns two important values:
--   STORAGE_AWS_IAM_USER_ARN    → the AWS user Snowflake uses
--   STORAGE_AWS_EXTERNAL_ID     → unique ID for trust relationship
-- Copy both values — you need them in the next step.

--STORAGE_AWS_IAM_USER_ARN arn:aws:iam::473991839816:user/uzig1000-s
-- STORAGE_AWS_ROLE_ARN arn:aws:iam::941642978530:role/snowflake-s3-role
--  STORAGE_AWS_EXTERNAL_ID : EQ22742_SFCRole=2_a5xtVQiL8orig48cT7UtmEEwqk4=



-- ─────────────────────────────────────────────────────────────
-- STEP 7: CREATE EXTERNAL STAGE
-- A stage is a pointer to an S3 location.
-- Snowflake uses this to know WHERE to read files from.
-- Run this AFTER creating the IAM role in AWS.
-- ─────────────────────────────────────────────────────────────

CREATE STAGE IF NOT EXISTS RAW.S3_STOCKSTREAM_STAGE
    STORAGE_INTEGRATION = S3_STOCKSTREAM_INTEGRATION
    URL = 's3://stockstream-data-11/raw/'
    FILE_FORMAT = (
        TYPE = 'JSON'
        STRIP_OUTER_ARRAY = TRUE
        -- STRIP_OUTER_ARRAY removes the outer [] if present.
        -- Our JSONL files have one object per line so this is safe.
    )
    COMMENT = 'Stage pointing to raw S3 data for StockStream';



-- ─────────────────────────────────────────────────────────────
-- STEP 8: VERIFY STAGE CAN SEE S3 FILES
-- Run this after files exist in S3.
-- Should list all files in s3://stockstream-data-11/raw/
-- ─────────────────────────────────────────────────────────────

LIST @RAW.S3_STOCKSTREAM_STAGE;


-- ----- If the files are now listed --- run COPY INTO
-- PURPOSE:
--   Loads raw JSON files from AWS S3 into Snowflake RAW schema tables.
--   This is the first step after the Kafka consumer writes files to S3.
--
-- WHAT IT DOES:
--   Reads JSONL files from S3 stage and loads them into three tables:
--     RAW.TRADES        ← from s3://stockstream-data-11/raw/trades/
--     RAW.QUOTES        ← from s3://stockstream-data-11/raw/quotes/
--     RAW.FUNDAMENTALS  ← from s3://stockstream-data-11/raw/fundamentals/
--
-- HOW COPY INTO WORKS:
--   1. Snowflake connects to S3 using the IAM role
--   2. Reads all JSON files in the specified S3 path
--   3. Parses each line as a JSON object
--   4. Inserts each object into the target table as a VARIANT row
--   5. Marks loaded files internally — never loads the same file twice
--
-- WHEN TO RUN:
--   After the Kafka consumer has written new files to S3.
--   Run manually during development.
--   Will be automated by Airflow in production.
--
-- PREREQUISITES:
--   1. S3 bucket stockstream-data must have files in raw/ folder
--   2. Storage integration S3_STOCKSTREAM_INTEGRATION must be created
--   3. Stage RAW.S3_STOCKSTREAM_STAGE must be created
--   4. Tables RAW.TRADES, RAW.QUOTES, RAW.FUNDAMENTALS must exist
-- ############################################################################


-- ─────────────────────────────────────────────────────────────
-- SET CONTEXT
-- Tell Snowflake which database and warehouse to use.
-- Always set context explicitly — avoids loading into wrong database.
-- ─────────────────────────────────────────────────────────────

USE DATABASE STOCKSTREAM;
USE WAREHOUSE STOCKSTREAM_WH;
USE SCHEMA RAW;


-- ############################################################################
-- LOAD 1: TRADES
--
-- Loads OHLCV candlestick records from S3 into RAW.TRADES.
-- Source: s3://stockstream-data/raw/trades/
-- Each file contains one ticker's candles for one day.
-- Example file: raw/trades/AAPL/2024-03-15.json
-- Each line in the file is one OHLCV candle:
--   {"ticker":"AAPL","open":189.45,"high":190.12,"low":188.90,...}
-- ############################################################################

COPY INTO RAW.TRADES (
    raw_data,
    -- VARIANT column that stores the entire JSON object as-is.
    -- No schema enforcement at this layer — preserve everything.
    -- Downstream STAGING layer will extract individual fields.

    source_file
    -- VARCHAR column that stores the S3 filename this record came from.
    -- Example: raw/trades/AAPL/2024-03-15.json
    -- Used for data lineage — track exactly which file each row came from.
)
FROM (
    SELECT
        $1,
        -- $1 refers to the first (and only) column in the JSON file.
        -- For JSON files, $1 is the entire parsed JSON object.
        -- This goes into the raw_data VARIANT column.

        METADATA$FILENAME
        -- METADATA$FILENAME is a Snowflake special variable.
        -- Automatically populated with the S3 path of the file being loaded.
        -- Example: raw/trades/AAPL/2024-03-15.json
        -- This goes into the source_file VARCHAR column.

    FROM @RAW.S3_STOCKSTREAM_STAGE/trades/
    -- @RAW.S3_STOCKSTREAM_STAGE is the external stage we created.
    -- /trades/ narrows the path to only the trades subfolder.
    -- Snowflake reads all .json files found in this path.
)
FILE_FORMAT = (
    TYPE = 'JSON'
    -- Tell Snowflake these are JSON files — not CSV or Parquet.

    STRIP_OUTER_ARRAY = TRUE
    -- If the file contains a JSON array [...] at the root level,
    -- remove the outer brackets and treat each element as a separate row.
    -- Our files use JSONL (one object per line) so this is a safety measure.
)
ON_ERROR = CONTINUE;
-- What to do when a bad record is encountered.
-- CONTINUE = skip the bad record and keep loading the rest.
-- ABORT    = stop the entire load on first error.
-- We use CONTINUE so one malformed record does not block the entire load.
-- Bad records are logged in the load history for review.


-- ############################################################################
-- LOAD 2: QUOTES
--
-- Loads real-time quote snapshots from S3 into RAW.QUOTES.
-- Source: s3://stockstream-data/raw/quotes/
-- Each file contains one ticker's quote snapshots for one day.
-- Example file: raw/quotes/AAPL/2024-03-15.json
-- Each line in the file is one quote snapshot:
--   {"ticker":"AAPL","current_price":189.45,"bid":189.40,"ask":189.50,...}
-- ############################################################################

COPY INTO RAW.QUOTES (
    raw_data,
    source_file
)
FROM (
    SELECT
        $1,
        METADATA$FILENAME
    FROM @RAW.S3_STOCKSTREAM_STAGE/quotes/
    -- Reads all JSON files from s3://stockstream-data/raw/quotes/
)
FILE_FORMAT = (
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
)
ON_ERROR = CONTINUE;


-- ############################################################################
-- LOAD 3: FUNDAMENTALS
--
-- Loads company fundamental metrics from S3 into RAW.FUNDAMENTALS.
-- Source: s3://stockstream-data/raw/fundamentals/
-- Each file contains one ticker's fundamentals for one day.
-- Example file: raw/fundamentals/AAPL/2024-03-15.json
-- Each line in the file is one fundamentals record:
--   {"ticker":"AAPL","pe_ratio":28.5,"market_cap":2950000000000,...}
--
-- Note: Fundamentals change slowly (quarterly).
-- Files will have fewer records than trades or quotes.
-- ############################################################################

COPY INTO RAW.FUNDAMENTALS (
    raw_data,
    source_file
)
FROM (
    SELECT
        $1,
        METADATA$FILENAME
    FROM @RAW.S3_STOCKSTREAM_STAGE/fundamentals/
    -- Reads all JSON files from s3://stockstream-data/raw/fundamentals/
)
FILE_FORMAT = (
    TYPE = 'JSON'
    STRIP_OUTER_ARRAY = TRUE
)
ON_ERROR = CONTINUE;


-- ############################################################################
-- VERIFY: CHECK ROW COUNTS AFTER LOADING
--
-- Run these queries after COPY INTO completes.
-- Confirms data was loaded successfully into each table.
-- ############################################################################

-- Total rows loaded into each table
SELECT 'RAW.TRADES'        AS table_name, COUNT(*) AS row_count FROM RAW.TRADES
UNION ALL
SELECT 'RAW.QUOTES'        AS table_name, COUNT(*) AS row_count FROM RAW.QUOTES
UNION ALL
SELECT 'RAW.FUNDAMENTALS'  AS table_name, COUNT(*) AS row_count FROM RAW.FUNDAMENTALS;

-- Data is in Snowflake now
-- RAW.TRADES        496 rows   OHLCV candles
-- RAW.QUOTES          8 rows   one quote per ticker
-- RAW.FUNDAMENTALS    8 rows   one fundamental per ticker


-- ############################################################################
-- VERIFY: PREVIEW RAW DATA
--
-- Look at actual loaded records.
-- raw_data is VARIANT — use colon notation to extract fields.
-- raw_data:ticker::STRING extracts the ticker field as a string.
-- ############################################################################

-- Preview trades
SELECT
    raw_data:ticker::STRING     AS ticker,
    raw_data:timestamp::STRING  AS timestamp,
    raw_data:open::FLOAT        AS open,
    raw_data:high::FLOAT        AS high,
    raw_data:low::FLOAT         AS low,
    raw_data:close::FLOAT       AS close,
    raw_data:volume::INT        AS volume,
    source_file,
    loaded_at
FROM RAW.TRADES
LIMIT 10;

-- Preview quotes
SELECT
    raw_data:ticker::STRING         AS ticker,
    raw_data:current_price::FLOAT   AS current_price,
    raw_data:bid::FLOAT             AS bid,
    raw_data:ask::FLOAT             AS ask,
    raw_data:market_state::STRING   AS market_state,
    source_file,
    loaded_at
FROM RAW.QUOTES
LIMIT 10;

-- Preview fundamentals
SELECT
    raw_data:ticker::STRING         AS ticker,
    raw_data:company_name::STRING   AS company_name,
    raw_data:sector::STRING         AS sector,
    raw_data:pe_ratio::FLOAT        AS pe_ratio,
    raw_data:market_cap::FLOAT      AS market_cap,
    source_file,
    loaded_at
FROM RAW.FUNDAMENTALS
LIMIT 10;


-- ############################################################################
-- VERIFY: CHECK LOAD HISTORY
--
-- Snowflake tracks every COPY INTO operation.
-- Shows which files were loaded, how many rows, any errors.
-- ############################################################################

SELECT
    table_name,
    file_name,
    row_count,
    row_parsed,
    first_error_message,
    first_error_line_number,
    status,
    last_load_time
FROM information_schema.load_history
WHERE schema_name = 'RAW'
ORDER BY last_load_time DESC
LIMIT 20;

-- Next — dbt
-- dbt will transform the RAW data into clean, typed, analytical tables.

/*
RAW.TRADES (VARIANT)
      ↓
dbt models
      ↓
STAGING.STG_TRADES     (typed columns, cleaned)
      ↓
DIM.DIM_TICKER         (company info)
DIM.DIM_DATE           (calendar table)
      ↓
FCT.FCT_TRADES         (OHLCV facts)
FCT.FCT_DAILY_SUMMARY  (daily aggregates)
      ↓
MART.MART_TOP_MOVERS   (reporting models)
*/

-- after scripting stg_trades.sql try this

SELECT
    ticker,
    candle_timestamp,
    trade_date,
    open,
    high,
    low,
    close,
    volume,
    is_bullish,
    price_range,
    candle_return_pct
FROM STOCKSTREAM.STAGING.STG_TRADES
LIMIT 10;