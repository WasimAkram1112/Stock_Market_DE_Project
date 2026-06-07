# 🏠 Stock_Market_DE_Project

## 📌 Overview
This project implements a **end‑to‑end data engineering pipeline** for Stock market data using **airflow**, **kafka**, **dbt** and **Snowflake**.  
The pipeline ingests raw stock quotes from the **Finnhub Stock API**, cleans using the **Medallion Architecture** (Bronze → Silver → Gold) to transform and validates them, and produces enriched analytical models such as candlesticks, kpi's and treechart for downstream consumption.

## 🏗️ Architecture

<img width="1285" height="670" alt="image" src="https://github.com/user-attachments/assets/1da007be-a473-48bd-b177-9f7495370ce2" />

### Data Flow

Extract Files from Finnhub stocks api using Kafka Producer → Push data to Minio S3 bucket using kafka Consumer → Snowflake (To get the source data into table) → DBT_Bronze (Extracting data and modifying field names) → DBT_Silver (Transforming the data) → Gold(Enriching analytical models) → Analytic (Power BI)

### 🔹 Bronze Layer
- Raw ingestion with minimal transformation from the source table of Snowflake.
- Casts JSON fields into structured columns.

### 🔸 Silver Layer
- Cleans and standardizes data.
- Rounds numeric fields, filters invalid rows.

### 🟡 Gold Layer
- Business-ready analytical models.
- Aggregates daily candlestick values per stocks
- Computes `trend_line` as averages of each stocks

### Tech Stack
- **Warehouse**: Snowflake
- **Finnhub API**: Stock market data source
- **Streaming**: Kafka
- **Transformations**: dbt (Data Build Tool)  
- **Storage**:Minio S3
- **Version Control**: GitHub  
- **Language**: SQL + Python + Jinja templating  
- **Python**: 3.12+ for environment setup
- **Visualization**: PowerBI 

## 📁 Project Structure

```
Stock_Market_DE_Project/
├── README.md                           # This file
├── pyproject.toml                      # Python dependencies
├── main.py                             # Main execution script
├── requirements.txt                    # List of packages to install before running the project
├── consumer/                           
|   └── consumer.py                     # Adding the streamed data to minio s3 bucket using Kafka
|
├── producer/                           
|   └── producer.py                     # Extract data from Finnhub api using Kafka
|
├── dags/                           
|   └── minio_to_snowflake.py           # Transfer the data from minio s3 to snowflake's table
│
└── dbt_stocks/                         # Main dbt project
    ├── dbt_project.yml                 # dbt project configuration
    ├── ExampleProfiles.yml             # Snowflake connection profile
    │
    ├── models/                         # dbt models
    │   │   
    │   ├── bronze/                     # Raw data layer
    │   │   ├── bronze_stg_stock_quotes.sql
    │   │   └── sources.yml
    |   |
    │   ├── silver/                     # Cleaned and Transformed data layer
    │   │   ├── silver_clean_stock_quotes.sql
    │   │   └── schema.yml
    |   |
    │   └── gold/                       # Analytics layer
    │       ├── gold_candlestick.sql
    │       ├── gold_kpi.sql
    │       └── gold_treechart.sql      
    │
    ├── analyses/                       # Ad-hoc analysis queries
    |
    ├── macros/                         # Reusable SQL functions
    │
    ├── tests/                          # Data quality tests
    |   ├── current_price_positive_value.sql                        
    │   └── assert_bookings_price_positive.sql
    │
    └── seeds/                          # Static reference data
```

## 🚀 Getting Started

### Prerequisites
- Snowflake account
- Docker Desktop
- Kafka account
- Airflow account
- Minio S3 account for S3 storage  
- Python 3.12+ with `pip` or `uv` 

### Installation

1. **Clone the Repository**
   ```bash
   git clone <repository-url>
   ```

2. **Create Virtual Environment**
   ```bash
   python -m venv .venv
   Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
   .venv\Scripts\Activate.ps1  # Windows PowerShell
   # or
   source .venv/bin/activate    # Linux/Mac
   ```

3. **Install Dependencies**
   ```bash
   pip install -r requirements.txt
   pip install uv
   uv init
   uv sync
   uv add airflow.operators
   uv add airflow.providers 
   ```

4. **configure docker desktop**
   ```
   docker compose logs postgres
   docker compose ps
   docker compose exec airflow-webserver airflow db init
   docker compose run airflow-webserver airflow db migrate
   docker compose exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic stock-quote
   docker compose exec airflow-webserver curl http://minio:9002
   ```

5. **Configure Snowflake Connection**
   
   Create `~/.dbt/profiles.yml`:
   ```yaml
   Stock_Market_DE_project:
     outputs:
       dev:
         account: <your-snowflake-account-identifier>
         database: STOCKS_MDS
         password: <your-snowflake-password>
         role: ACCOUNTADMIN
         schema: COMMONS
         threads: 4
         type: snowflake
         user: <your-snowflake-username>
         warehouse: COMPUTE_WH
     target: dev
   ```

5. **Set Up Snowflake Database**
   
   Run the DDL scripts to create tables:
   ```bash
   # Execute ddl-snowflake/creation.sql in Snowflake to create database
   ```

6. **Run Producer.py file to fetch api data using kafka**
7. **Run Consumer.py file to fetch api data to MINIO**
8. **Airflow aoutomatically trigger the sql files under dags**
   ```
   # To copy data from minio to snowflake 
   ```

### Data Quality Strategy

**Generic tests**

- Unique key checks (IDs must be unique)
- Not‑null checks (critical fields must be populated)
- accepted values (a field should accept only specified values)
  
**Singular tests**
- Business rules

## 🔐 Security & Best Practices

1. **Credentials Management**
   - Never commit `profiles.yml` with credentials
   - Use environment variables for sensitive data
   - Implement role-based access control (RBAC) in Snowflake
   

## 📚 Additional Resources

- **dbt Documentation**: https://docs.getdbt.com/
- **Snowflake Documentation**: https://docs.snowflake.com/
- **dbt Best Practices**: https://docs.getdbt.com/guides/best-practices

## 📝 License

This project is part of a data engineering portfolio demonstration.

## 👤 Author

**Project**: Stock Market Data Engineering Pipeline  
**Technologies**: Snowflake, dbt, Airflow, Python, SQL, Jinja, Minio S3  
**Architecture**: Medallion (Bronze → Silver → Gold)


