### Project title :
Olist E-Commerce Data Engineering Pipeline (S3 + Snowflake + dbt)

---
### Project Overview
---
This project builds an end-to-end data engineering pipeline using the Brazilian E-Commerce dataset from Olist.

The pipeline demonstrates how raw data from public sources can be ingested into a data lake (AWS S3), loaded into a cloud data warehouse (Snowflake), and transformed using dbt into a dimensional analytics model.

The final data warehouse follows a modern ELT architecture with staging, dimension, fact, and mart layers.

---
### Architecture Diagram
Data flows through the following pipeline 
---
```
Local Dataset (CSV)
        │
        ▼
AWS S3 Data Lake
        │
        ▼
Snowflake External Stage
        │
        ▼
Snowflake RAW Tables
        │
        ▼
dbt Staging Models
        │
        ▼
dbt Dimension + Fact Tables
        │
        ▼
dbt Data Marts
```
---

### Tools Used 
---
- AWS S3
- Snowflake
- dbt
- Python
- VS Code
---

### Tech Stack 
---
```
| Tool      | Purpose                           |
| --------- | --------------------------------- |
| AWS S3    | Data lake storage                 |
| Snowflake | Cloud data warehouse              |
| dbt       | Data transformation               |
| Python    | Data ingestion scripts            |
| VS Code   | Development environment           |
| SQL       | Data modeling and transformations |

```
---
### Dataset
---
Dataset used in this project:

Brazilian E-Commerce dataset from Olist.
- Dataset contains information about:
- Orders
- Customers
- Products
- Sellers
- Payments
- Reviews
- Geolocation
- Order items
- Product category translation

---

### Project Structure
---
```
ati-olist_ecommerce_pipeline
│
├── data
│   ├── orders.csv
│   ├── order_items.csv
│   ├── customers.csv
│   ├── products.csv
│   ├── payments.csv
│   ├── sellers.csv
│   ├── reviews.csv
│   └── geolocation.csv
│
├── snowflake_sql
│   ├── 01_database_schema.sql
│   ├── 02_rbac.sql
│   ├── 03_create_dbt_user.sql
│   ├── 04_stage.sql
│   ├── 05_raw_tables.sql
│   └── 06_copy_into.sql
│
├── olist_dbt_project
│   ├── models
│   │   ├── staging
│   │   │       ├── stg_customers.sql
│   │   │       ├── stg_order_items.sql
│   │   │       ├── stg_orders.sql
│   │   │       ├── stg_payments.sql
│   │   │       ├── stg_products.sql
│   │   │       ├── stg_reviews.sql 
│   │   │       └── stg_sellers.sql
│   │   ├── dim
│   │   │     ├── dim_customers.sql
│   │   │     ├── dim_products.sql
│   │   │     └── dim_sellers.sql
│   │   ├── fact
│   │   │     └── fct_order_items.sql
│   │   │
│   │   ├── marts
│   │   │       └── mart_sales_summary.sql
│   │   └── sources.yml
│   │   
│   ├── seeds
│   │    └── seed_category_translation.csv
│   │
│   ├── snapshots
│   │   └── orders_snapshot.sql
│   │
│   │
│   │── dbt_project.yml
│   └── packages.yml
│ 
│ 
└── README.md