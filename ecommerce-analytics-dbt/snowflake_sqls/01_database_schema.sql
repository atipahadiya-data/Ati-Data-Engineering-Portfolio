-- =========================
-- 0️⃣ Ensure Warehouse is Active
-- =========================

-- 1. Create warehouse if it doesn't exist
CREATE WAREHOUSE IF NOT EXISTS OLIST_WH
  WITH WAREHOUSE_SIZE = 'SMALL'           -- Small warehouse is enough for lab
  WAREHOUSE_TYPE = 'STANDARD'
  AUTO_SUSPEND = 300                      -- suspend after 5 minutes idle
  AUTO_RESUME = TRUE;                     -- resume automatically when needed

-- 2. Resume the warehouse (in case it's suspended)
-- ALTER WAREHOUSE OLIST_WH RESUME;

-- 3. Use the warehouse
USE WAREHOUSE OLIST_WH;

-- 4. Confirm warehouse is active
SELECT CURRENT_WAREHOUSE();

-- =========================
-- Task 1: Security Foundation
-- =========================

-- 1.1: Create Database & Schemas
USE ROLE ACCOUNTADMIN;

CREATE DATABASE IF NOT EXISTS olist_db;
CREATE SCHEMA IF NOT EXISTS olist_db.raw;
-- CREATE SCHEMA IF NOT EXISTS olist_db.staging;
-- CREATE SCHEMA IF NOT EXISTS olist_db.analytics;
-- CREATE SCHEMA IF NOT EXISTS olist_db.snapshots;











