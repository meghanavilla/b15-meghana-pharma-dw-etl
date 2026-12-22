# Commercial Pharma ETL – Batch 15

## Scope
Python + pandas + SQLAlchemy + MySQL implementation of:
- `Dim_HCP`: Day 1 baseline, Day 2 watermark delta, SCD Type 2 history.
- `Dim_Product`: cleansing and SCD Type 1 upsert.
- `Fact_Rx_Sales`: point-in-time HCP surrogate-key lookup and revenue calculations.
- Validation suite: D-1 to D-5, F-1 and F-2.

## Setup
1. Copy `config.ini.example` to `config.ini` and enter your MySQL credentials.
2. Put the four source CSVs in `data/`.
3. Install dependencies: `pip install -r requirements.txt`.
4. Execute `ddl/01_create_tables_and_seed.sql` in MySQL Workbench.
5. Run `python run_pipeline.py`.
6. Run `python -m tests.run_etl_tests`.

## Expected source headers
The requirement PDF defines source attributes but does not include the actual CSVs/header rows. The scripts expect:
- HCP: `hcp_id,npi,full_name,specialty,clinic_city,territory_code,tier,email,created_date,modified_date`
- Product: `product_id,brand_name,therapeutic_area,unit_price,rebate_pct,launch_date`
- Sales: `rx_id,rx_date,hcp_id,product_id,trx_qty,nrx_qty`

Confirm these headers against your mentor-provided CSVs before execution. Adjust the column lists/mapping if needed.

## Project structure
`src/config_reader.py`, `src/logging_config.py`, `src/db_connector.py`, `src/cleansing.py`,
`src/etl_dim_hcp.py`, `src/etl_dim_product.py`, `src/etl_fact_sales.py`,
`run_pipeline.py`, `ddl/`, `tests/`.

## Operational notes
- Credentials and paths are externalized in `config.ini`.
- Each executable Python script writes `scriptname_YYYYMMDD_HHMMSS.log`.
- Each database load uses SQLAlchemy `engine.begin()` so exceptions roll back the active transaction.
- HCP SCD2 tracked attributes: territory, tier, specialty, clinic city.
- Day 2 changes use effective date `2026-12-06 00:00:00`; previous version ends `2026-12-05 23:59:59`.
- The PDF's expected final HCP state is 13 rows: 10 current, 2 expired, plus the unknown member.

## Deliverables
This package provides the modular Python codebase (DEL-03), DDL/seed SQL (DEL-04), validation SQL and runner (DEL-05), and README/repository structure (DEL-07). STTM/model diagrams and execution evidence (DEL-01, DEL-02, DEL-06) should be added from your existing work and actual database runs. No test results or screenshots are fabricated.
