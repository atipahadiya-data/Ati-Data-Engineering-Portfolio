# 🛍️ Olist E-Commerce: End-to-End ELT Pipeline

A production-grade ELT pipeline that transforms raw Brazilian E-Commerce data into a Star Schema analytics model.

## 🛠️ Tech Stack
- **Data Warehouse:** Snowflake
- **Transformation:** dbt (Data Build Tool)
- **Data Lake:** AWS S3
- **Modeling:** Kimball Dimensional Modeling (Star Schema)

## 🚀 Key Features
- **Medallion Architecture:** Data flows from `Staging` → `Intermediate` → `Mart`.
- **RBAC Configuration:** Implemented secure Role-Based Access Control in Snowflake for DBT users.
- **Data Quality:** Automated testing (uniqueness, not-null, relationships) integrated into the dbt build.
- **Slowly Changing Dimensions:** Utilized dbt Snapshots (SCD Type 2) to track historical changes in order status.

## 📂 Project Structure
- `/models`: SQL transformations (Staging, Dim, Fact).
- `/snowflake_sqls`: DDL for Database, Schema, and Stage setup.
- `/seeds`: Static mapping for product categories.

## 📦 Run the Project
```bash
dbt deps
dbt seed
dbt run
dbt test
