# Commercial Pharma Data Engineering Pipeline

**An ETL pipeline for pharmaceutical commercial data integration, transformation, dimensional modelling, and data quality validation.**

![Python](https://img.shields.io/badge/Python-3.10%2B-blue)
![Pandas](https://img.shields.io/badge/Pandas-2.2-blue)
![MySQL](https://img.shields.io/badge/Database-MySQL-orange)
![SQLAlchemy](https://img.shields.io/badge/SQLAlchemy-2.0-red)
![ETL](https://img.shields.io/badge/Architecture-ETL-green)

---

## 1. Project Overview

The Commercial Pharma Data Engineering Pipeline is designed to consolidate pharmaceutical master and transactional data into a structured relational data warehouse.

The pipeline processes Healthcare Provider (HCP) master data, pharmaceutical product information, and prescription sales transactions. It applies data cleansing, transformation, incremental processing, historical tracking, surrogate key resolution, and data quality validation before loading the processed information into the target warehouse.

The solution follows a modular ETL architecture using Python, Pandas, SQLAlchemy, and MySQL.

### Business Objectives

- Integrate data from multiple pharmaceutical business domains.
- Maintain accurate and consistent HCP and product master records.
- Track historical changes in HCP attributes using Slowly Changing Dimension Type 2.
- Load and transform prescription sales transactions.
- Resolve business keys to warehouse surrogate keys.
- Apply data quality and referential integrity checks.
- Maintain processing watermarks to support incremental data processing.
- Generate execution logs and validation results for operational visibility.

---

## 2. Solution Architecture

The pipeline follows a structured Extract, Transform, and Load (ETL) workflow.

```text
                 SOURCE DATA
                      |
          +-----------+-----------+
          |           |           |
       HCP CSV    Product CSV   Sales CSV
          |           |           |
          +-----------+-----------+
                      |
                      v
              DATA EXTRACTION
                      |
                      v
             DATA CLEANSING
          - Null handling
          - Data standardization
          - Type conversion
          - Duplicate handling
          - Data validation
                      |
                      v
             DATA TRANSFORMATION
          - HCP SCD Type 2 processing
          - Product SCD Type 1 processing
          - Sales calculations
          - Surrogate key resolution
                      |
                      v
               MYSQL DATABASE
          +-----------+-----------+
          |           |           |
       Dim_HCP   Dim_Product  Fact_Rx_Sales
          |
          v
       CONTROL TABLE
          |
          v
       DATA VALIDATION
          - Record count checks
          - Duplicate checks
          - Column-level checks
          - Stratification checks
          - Referential integrity
          - SCD Type 2 validation
          |
          v
       EXECUTION LOGS
```

---

## 3. Technology Stack

| Component | Technology |
|---|---|
| Programming Language | Python |
| Data Processing | Pandas |
| Database | MySQL |
| Database Connectivity | SQLAlchemy |
| MySQL Driver | PyMySQL |
| Query Language | SQL |
| Configuration Management | INI Configuration |
| Logging | Python Logging Module |
| Source Data Format | CSV |
| Development Environment | Windows / Python IDE |

---

## 4. Project Structure

```text
commercial_pharma_etl_project/
│
├── config/
│   ├── config.example.ini
│   └── config.ini
│
├── data/
│   ├── src_hcp_master_day1.csv
│   ├── src_hcp_master_day2.csv
│   ├── src_product_master.csv
│   └── src_rx_sales.csv
│
├── ddl/
│   └── 01_create_tables_and_seed.sql
│
├── logs/
│
├── src/
│   ├── __init__.py
│   ├── cleansing.py
│   ├── db_connector.py
│   ├── etl_dim_hcp.py
│   ├── etl_fact_sales.py
│   └── run_pipeline.py
│
├── tests/
│   └── validation_queries.sql
│
├── .gitignore
├── README.md
└── requirements.txt
```

### Module Responsibilities

| Module | Responsibility |
|---|---|
| `cleansing.py` | Reusable data cleansing and validation functions. |
| `db_connector.py` | Establishes and manages the MySQL database connection using SQLAlchemy. |
| `etl_dim_hcp.py` | Processes HCP master data and implements SCD Type 2 logic. |
| `etl_fact_sales.py` | Loads product master data and prescription sales transactions. |
| `run_pipeline.py` | Orchestrates the ETL workflow, executes validations, and manages logging. |
| `01_create_tables_and_seed.sql` | Creates warehouse tables and initializes required records. |
| `validation_queries.sql` | Contains SQL-based data quality and warehouse validation queries. |

---

## 5. Data Warehouse Design

The warehouse follows a dimensional modelling approach consisting of dimension tables, a fact table, and a control table.

### 5.1 Dim_HCP

Stores Healthcare Provider master information.

**Processing strategy:** Slowly Changing Dimension Type 2 (SCD Type 2).

Key characteristics:

- Maintains historical versions of HCP records.
- Generates a new surrogate key when tracked attributes change.
- Expires the previous active version.
- Maintains effective start and end dates.
- Identifies the current record using the current-record flag.
- Supports historical reporting and point-in-time analysis.

Tracked attributes include:

- Territory Code
- Tier
- Specialty
- Clinic City

### 5.2 Dim_Product

Stores pharmaceutical product master information.

**Processing strategy:** Slowly Changing Dimension Type 1 (SCD Type 1).

Key characteristics:

- Maintains product information in the target dimension.
- Uses product business keys for matching.
- Applies upsert-based loading.
- Handles missing rebate percentages using a default value of `0`.

### 5.3 Fact_Rx_Sales

Stores prescription sales transaction information.

Key characteristics:

- Uses the prescription transaction ID as the transaction identifier.
- References HCP and Product dimensions through surrogate keys.
- Stores transaction quantities and sales measures.
- Calculates gross sales, net sales, and NRX percentage.

Business calculations:

**Gross Sales**

`Gross Sales = TRX Quantity × Unit Price`

**Net Sales**

`Net Sales = Gross Sales − Discount Amount`

**NRX Percentage**

`NRX % = (NRX Quantity / TRX Quantity) × 100`

### 5.4 Control Table

Maintains incremental processing watermarks for supported source entities.

Key attributes:

- Table ID
- Maximum Created Date
- Maximum Modified Date

The control table supports tracking of successfully processed creation and modification timestamps.

---

## 6. ETL Processing Workflow

The pipeline is executed through a centralized orchestration module.

### Step 1: Configuration and Initialization

- Reads database connection details and pipeline parameters from the configuration file.
- Initializes the database connection.
- Configures execution logging.
- Validates the availability of required source files.

### Step 2: Database Initialization

- Executes the warehouse DDL script.
- Creates the required dimension, fact, and control tables.
- Initializes the required unknown HCP record and control-table entries.

### Step 3: HCP Dimension Processing

- Reads HCP source records.
- Standardizes and validates incoming data.
- Removes duplicate business keys by retaining the latest modified record.
- Loads the initial HCP baseline.
- Identifies new and changed HCP records during subsequent processing.
- Applies SCD Type 2 logic to preserve historical versions.

### Step 4: Product and Sales Processing

- Reads product master data.
- Applies cleansing and standardization.
- Handles missing rebate percentages.
- Loads product records using upsert processing.
- Reads prescription sales transactions.
- Resolves HCP and Product surrogate keys.
- Calculates sales measures.
- Loads the processed transactions into the fact table.

### Step 5: Data Quality Validation

Executes SQL validation queries to verify the consistency and correctness of the loaded warehouse data.

### Step 6: Execution Summary

- Records processing and validation results.
- Logs pipeline execution details.
- Reports the final execution status.

---

## 7. Incremental Processing and Historical Tracking

### HCP Incremental Processing

The pipeline uses `created_date` and `modified_date` watermarks maintained in the control table to identify records requiring processing.

New HCP records are inserted into the dimension.

Changed HCP records are handled through SCD Type 2 processing:

1. Identify changes in tracked attributes.
2. Expire the previous active record.
3. Insert a new dimension version.
4. Mark the new version as current.
5. Update the processing watermarks after successful processing.

This approach preserves historical HCP information while maintaining an accurate current-state representation.

---

## 8. Data Quality and Validation Framework

The project includes SQL-based validation checks to verify source and target consistency.

| Test Category | Purpose |
|---|---|
| Record Count Test | Validates source and target record counts. |
| Duplicate Record Check | Identifies duplicate business keys. |
| Rejected Record Check | Identifies records that fail applicable processing or validation rules. |
| Result Set Validation | Compares source and target record sets. |
| Column-Level Check | Validates transformed column values against expected target values. |
| Stratification Test | Compares record distributions across defined business categories. |
| Referential Integrity Test | Verifies fact table references to dimension records. |
| SCD Type 2 Test | Validates historical versions, active records, and effective date ranges. |

The validation SQL is maintained in:

`tests/validation_queries.sql`

The pipeline executes the configured validations and records their outcomes in the execution logs.

---

## 9. Configuration Management

Database credentials and execution parameters are maintained outside the application source code.

Create a local configuration file using the provided example:

`config/config.example.ini`

Copy it to:

`config/config.ini`

Update the local database connection details and required pipeline settings.

Example:

```ini
[mysql]
host = localhost
port = 3306
database = commercial_pharma_db
user = root
password = YOUR_MYSQL_PASSWORD

[paths]
data_dir = data
log_dir = logs

[pipeline]
realignment_effective_date = 2026-12-06 00:00:00

[etl]
effective_date = 2026-12-06 00:00:00

[logging]
log_level = INFO
log_directory = logs
```

**Security:** The actual configuration file containing credentials must never be committed to version control.

---

## 10. Installation and Execution

### Prerequisites

- Python 3.10 or higher
- MySQL Server
- MySQL Workbench (optional, for database inspection)
- Git

### Step 1: Clone the Repository

```bash
git clone https://github.com/<username>/commercial-pharma-etl-pipeline.git
cd commercial-pharma-etl-pipeline
```

### Step 2: Create a Virtual Environment

```bash
python -m venv venv
```

Activate the environment on Windows:

```bash
venv\Scripts\activate
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

### Step 4: Configure the Application

- Create `config/config.ini` from `config/config.example.ini`.
- Configure the MySQL connection.
- Place the authorized source CSV files inside the `data/` directory.

### Step 5: Execute the Pipeline

From the project root directory:

```bash
python -m src.run_pipeline
```

### Step 6: Review Execution Logs

Review the generated log files inside the `logs/` directory for:

- Pipeline initialization.
- Source file validation.
- Database operations.
- ETL processing results.
- Data quality validation outcomes.
- Final pipeline execution status.

---

## 11. Execution Results

The implemented pipeline was tested against the supplied project dataset.

The following results were observed during successful execution:

| Warehouse Component | Validated Record Count |
|---|---:|
| Dim_HCP | 13 |
| Dim_Product | 5 |
| Fact_Rx_Sales | 11 |

### HCP Historical Tracking

The HCP dimension successfully demonstrated historical version tracking for changed HCP records.

- Previous versions were expired.
- New versions were inserted.
- Current-record indicators were maintained.
- Historical and current HCP records were retained.

### Sales Processing

The sales pipeline successfully processed the available prescription transactions.

- Product and HCP surrogate keys were resolved.
- Unknown HCP references were mapped to the designated unknown dimension record.
- Gross sales, discounts, net sales, and NRX percentages were calculated.
- Fact table referential integrity validations passed.

### Validation Summary

**13 out of 13 configured SQL validation queries passed** in the successful execution run.

The final pipeline execution status was:

`SUCCESS`

---

## 12. Security and Operational Considerations

The project follows several practices intended to support maintainable and secure ETL development:

- Database credentials are externalized through configuration.
- Database operations are handled through SQLAlchemy.
- Reusable cleansing logic is separated from ETL modules.
- Execution events and validation outcomes are logged.
- Database keys and constraints support warehouse consistency.
- Source data and local credentials are excluded from version control.

**Deployment consideration:** Before production deployment, the pipeline should additionally undergo environment-specific access control, secret management, automated scheduling, monitoring and alerting, recovery testing, and performance testing at production data volumes.

---

## 13. Future Enhancements

Potential extensions to the current implementation include:

- Automated scheduling and orchestration.
- Centralized monitoring and alerting.
- Automated unit and integration test execution.
- Enhanced failure recovery and restartability.
- Batch-level audit and reconciliation reporting.
- Data lineage and metadata management.
- Performance optimization for large-volume datasets.
- Deployment through containerized environments.
- CI/CD integration for controlled releases.

---

## 14. Repository Information

**Project:** Commercial Pharma Data Engineering Pipeline  
**Architecture:** Modular ETL with Dimensional Data Warehouse  
**Database:** MySQL  
**Primary Processing Language:** Python  

This repository contains the application code, database scripts, configuration template, and validation SQL required to understand and execute the pipeline.

Source datasets and local credentials are intentionally excluded from version control. Access to the original datasets must be obtained through the appropriate authorized source.

---

*End of README*
