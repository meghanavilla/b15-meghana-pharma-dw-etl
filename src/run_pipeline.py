
#####################################################################################################
# Script Name    : run_pipeline.py
# Objective      : Execute and validate the complete commercial pharma ETL pipeline.
# Created By     : Meghana V
# Created Date   : 21-12-2026
# Modified Date  : 21-12-2026
# Modified By    : Meghana V
# Comments       : Handles configuration, logging, DDL, ETL and SQL validation.
#####################################################################################################

# PSEUDOCODE
#==============================================================================
# 1. Read external configuration and initialize logging.
# 2. Validate all source CSV files.
# 3. Connect to MySQL, create the database and execute DDL scripts.
# 4. Execute HCP SCD Type 2 and Product SCD Type 1 ETL.
# 5. Execute Fact Sales ETL and SQL validation queries.
# 6. Generate execution summary and close database connections.
#==============================================================================

import configparser
import logging
import re

from datetime import datetime
from pathlib import Path

import pandas as pd

from sqlalchemy import text

from src.db_connector import (
    create_server_engine,
    create_database_if_not_exists,
    create_db_engine
)

from src.etl_dim_hcp import run_hcp_etl

from src.etl_fact_sales import (
    run_product_etl,
    run_fact_etl
)


#==============================================================================
# 1. Timestamp utility
#==============================================================================
def get_timestamp():

    return datetime.now().strftime("%d/%m/%Y %H:%M:%S")


#==============================================================================
# 2. Read configuration
#==============================================================================
def read_config():

    project_root = Path(__file__).resolve().parent.parent

    config_path = project_root / "config" / "config.ini"

    if not config_path.exists():
        raise FileNotFoundError(
            f"Configuration file not found: {config_path}"
        )

    config = configparser.ConfigParser(interpolation=None)

    config.read(config_path)

    required_sections = [
        "mysql",
        "paths",
        "pipeline",
        "etl",
        "logging"
    ]

    for section in required_sections:

        if section not in config:
            raise ValueError(
                f"Missing configuration section: [{section}]"
            )

    required_mysql = [
        "host",
        "port",
        "database",
        "user",
        "password"
    ]

    for key in required_mysql:

        if not config["mysql"].get(key):
            raise ValueError(
                f"Missing MySQL configuration: {key}"
            )

    required_paths = [
        "data_dir",
        "log_dir",
        "hcp_day1_file",
        "hcp_day2_file",
        "product_file",
        "sales_file"
    ]

    for key in required_paths:

        if not config["paths"].get(key):
            raise ValueError(
                f"Missing path configuration: {key}"
            )

    config["resolved"] = {
        "project_root": str(project_root),

        "data_dir": str(
            (project_root / config["paths"]["data_dir"]).resolve()
        ),

        "log_dir": str(
            (project_root / config["paths"]["log_dir"]).resolve()
        ),

        "ddl_file": str(
            (project_root / "ddl" / "01_create_tables_and_seed.sql").resolve()
        ),

        "validation_file": str(
            (project_root / "tests" / "validation_queries.sql").resolve()
        )
    }

    return config


#==============================================================================
# 3. Create timestamped logger
#==============================================================================
def create_logger(config):

    log_folder = Path(config["resolved"]["log_dir"])

    log_folder.mkdir(
        parents=True,
        exist_ok=True
    )

    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

    log_file = log_folder / f"run_pipeline_{timestamp}.log"

    log_level = config["logging"].get(
        "log_level",
        "INFO"
    ).upper()

    numeric_level = getattr(
        logging,
        log_level,
        logging.INFO
    )

    logger = logging.getLogger("commercial_pharma_etl")

    logger.setLevel(numeric_level)

    logger.handlers.clear()

    logger.propagate = False

    formatter = logging.Formatter(
        "%(asctime)s | %(levelname)-8s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )

    file_handler = logging.FileHandler(
        log_file,
        encoding="utf-8"
    )

    file_handler.setFormatter(formatter)

    console_handler = logging.StreamHandler()

    console_handler.setFormatter(formatter)

    logger.addHandler(file_handler)

    logger.addHandler(console_handler)

    logger.info("Log file: %s", log_file)

    return logger


#==============================================================================
# 4. Validate source CSV files
#==============================================================================
def validate_source_files(config, logger):

    logger.info("step_2: Source file validation started.")

    path_config = config["paths"]

    data_dir = Path(config["resolved"]["data_dir"])

    source_files = {
        "HCP Day 1": (
            data_dir / path_config["hcp_day1_file"],
            [
                "hcp_id", "npi", "full_name", "specialty",
                "clinic_city", "territory_code", "tier",
                "email", "created_date", "modified_date"
            ]
        ),

        "HCP Day 2": (
            data_dir / path_config["hcp_day2_file"],
            [
                "hcp_id", "npi", "full_name", "specialty",
                "clinic_city", "territory_code", "tier",
                "email", "created_date", "modified_date"
            ]
        ),

        "Product": (
            data_dir / path_config["product_file"],
            [
                "product_id", "brand_name", "therapeutic_area",
                "unit_price", "rebate_pct", "launch_date"
            ]
        ),

        "Sales": (
            data_dir / path_config["sales_file"],
            [
                "rx_id",
                "rx_date",
                "hcp_id",
                "product_id",
                "trx_qty",
                "nrx_qty",
                "unit_price",
                "discount_amt",
                "created_date"
            ]
        )
    }

    for file_label, (file_path, required_columns) in source_files.items():

        logger.info("Checking %s source file.", file_label)

        if not file_path.exists():

            raise FileNotFoundError(
                f"{file_label} file not found: {file_path}"
            )

        logger.info("    File exists: OK")

        file_size = file_path.stat().st_size

        if file_size == 0:
            raise ValueError(
                f"{file_label} source file is empty."
            )

        logger.info(
            "    File size: %s bytes: OK",
            file_size
        )

        dataframe = pd.read_csv(
            file_path,
            nrows=0
        )

        missing_columns = [
            column
            for column in required_columns
            if column not in dataframe.columns
        ]

        if missing_columns:

            raise ValueError(
                f"{file_label} missing columns: {missing_columns}"
            )

        logger.info("    Required columns: OK")

    logger.info("step_2 completed successfully.")


#==============================================================================
# 5. Execute DDL and seed scripts
#==============================================================================
def split_sql_statements(sql_content):

    # Remove SQL line comments.
    cleaned_lines = []

    for line in sql_content.splitlines():

        stripped = line.strip()

        if stripped.startswith("--"):
            continue

        cleaned_lines.append(line)

    cleaned_sql = "\n".join(cleaned_lines)

    return [
        statement.strip()
        for statement in cleaned_sql.split(";")
        if statement.strip()
    ]


def describe_sql_statement(statement):

    normalized = re.sub(
        r"\s+",
        " ",
        statement.strip()
    )

    return normalized[:110]


def execute_ddl(engine, config, logger):

    logger.info("step_3: Database setup started.")

    ddl_path = Path(config["resolved"]["ddl_file"])

    if not ddl_path.exists():

        raise FileNotFoundError(
            f"DDL script not found: {ddl_path}"
        )

    sql_content = ddl_path.read_text(
        encoding="utf-8"
    )

    statements = split_sql_statements(sql_content)

    executed_count = 0

    with engine.begin() as connection:

        for statement in statements:

            normalized = statement.strip().upper()

            # Database creation is handled by db_connector.py.
            # The engine is already connected to the selected database.
            if normalized.startswith("CREATE DATABASE"):
                logger.info(
                    "    Skipped CREATE DATABASE: already handled."
                )
                continue

            if normalized.startswith("USE "):
                logger.info(
                    "    Skipped USE statement: database already selected."
                )
                continue

            connection.execute(text(statement))

            executed_count += 1

            logger.info(
                "    Executed: %s",
                describe_sql_statement(statement)
            )

    logger.info(
        "DDL and seed execution completed. Statements executed: %s",
        executed_count
    )

    logger.info("step_3 completed successfully.")


#==============================================================================
# 6. Execute validation SQL statements
#==============================================================================


def read_validation_statements(validation_path):

    sql_content = validation_path.read_text(
        encoding="utf-8"
    )

    statements = []

    current_label = "General"
    current_sql = []

    validation_ids = (
        "D-1", "D-2", "D-3", "D-4", "D-5",
        "P-1", "P-2",
        "F-1", "F-2", "F-3", "F-4"
    )

    for line in sql_content.splitlines():

        stripped = line.strip()

        if not stripped:
            continue

        # Identify only actual validation labels.
        if stripped.startswith("--"):

            comment = stripped[2:].strip()

            if any(
                comment.startswith(validation_id)
                for validation_id in validation_ids
            ):
                current_label = comment

            continue

        # Ignore USE statements.
        if stripped.upper().startswith("USE "):
            continue

        current_sql.append(line)

        # Process completed SQL statements.
        if ";" in line:

            combined_sql = "\n".join(current_sql)

            for statement in combined_sql.split(";"):

                statement = statement.strip()

                if statement:

                    statements.append(
                        (current_label, statement)
                    )

            current_sql = []

    # Process any remaining SQL statement.
    if current_sql:

        statement = "\n".join(current_sql).strip()

        if statement:

            statements.append(
                (current_label, statement)
            )

    return statements

def validate_statement(
    connection,
    label,
    statement,
    logger
):

    normalized = re.sub(
        r"\s+",
        " ",
        statement.strip()
    ).lower()

    result = connection.execute(
        text(statement)
    )

    rows = result.mappings().all()

    #----------------------------------------------------------------------
    # D-1: HCP total/current/expired count validation
    #----------------------------------------------------------------------
    if label.startswith("D-1"):

        if not rows:
            raise ValueError("D-1 returned no results.")

        row = rows[0]

        total = row["total_rows"]
        current = row["current_rows"]
        expired = row["expired_rows"]

        if total != 13 or current != 11 or expired != 2:

            raise ValueError(
                f"D-1 failed. Total={total}, "
                f"Current={current}, Expired={expired}"
            )

        logger.info(
            "D-1 PASS: Total=%s, Current=%s, Expired=%s",
            total,
            current,
            expired
        )

    #----------------------------------------------------------------------
    # D-2: Territory distribution
    #----------------------------------------------------------------------
    elif label.startswith("D-2"):

        if not rows:
            raise ValueError("D-2 returned no records.")

        logger.info(
            "D-2 PASS: Territory distribution retrieved. Rows: %s",
            len(rows)
        )

        for row in rows:

            logger.info(
                "    %s | %s | %s | Current=%s | Count=%s",
                row["hcp_id"],
                row["territory_code"],
                row["tier"],
                row["is_current"],
                row["row_count"]
            )

    #----------------------------------------------------------------------
    # D-3: Duplicate active HCP validation
    #----------------------------------------------------------------------
    elif label.startswith("D-3"):

        if rows:

            raise ValueError(
                f"D-3 failed. Duplicate active HCPs: {rows}"
            )

        logger.info(
            "D-3 PASS: No duplicate active HCP records."
        )

    #----------------------------------------------------------------------
    # D-4: Cleansing spot checks
    #----------------------------------------------------------------------
    elif label.startswith("D-4"):

        if not rows:

            raise ValueError(
                "D-4 failed. No cleansing spot-check records found."
            )

        required_hcps = {
            "HCP-001",
            "HCP-002",
            "HCP-004"
        }

        found_hcps = {
            row["hcp_id"]
            for row in rows
        }

        if not required_hcps.issubset(found_hcps):

            raise ValueError(
                f"D-4 failed. Missing HCP records: "
                f"{required_hcps - found_hcps}"
            )

        logger.info(
            "D-4 PASS: Cleansing spot-check records retrieved."
        )

        for row in rows:

            logger.info(
                "    %s | %s | %s | %s | %s",
                row["hcp_id"],
                row["full_name"],
                row["specialty"],
                row["territory_code"],
                row["email"]
            )

    #----------------------------------------------------------------------
    # D-5: Mandatory HCP field validation
    #----------------------------------------------------------------------
    elif label.startswith("D-5"):

        if rows:

            raise ValueError(
                f"D-5 failed. Invalid mandatory fields: {rows}"
            )

        logger.info(
            "D-5 PASS: No NULL or blank mandatory fields."
        )

    #----------------------------------------------------------------------
    # P-1: Product dimension count
    #----------------------------------------------------------------------
    elif label.startswith("P-1"):

        if not rows:
            raise ValueError("P-1 returned no results.")

        product_count = rows[0]["product_count"]

        if product_count != 5:

            raise ValueError(
                f"P-1 failed. Expected 5 products, "
                f"found {product_count}."
            )

        logger.info(
            "P-1 PASS: Product count = %s",
            product_count
        )

    #----------------------------------------------------------------------
    # P-2: Product mandatory fields and rebate validation
    #----------------------------------------------------------------------
    elif label.startswith("P-2"):

        if rows:

            raise ValueError(
                f"P-2 failed. Invalid Product records: {rows}"
            )

        logger.info(
            "P-2 PASS: Product mandatory fields and rebate values verified."
        )

    #----------------------------------------------------------------------
    # F-1: Net sales stratification
    #----------------------------------------------------------------------
    elif label.startswith("F-1"):

        if not rows:

            raise ValueError(
                "F-1 failed. No sales stratification results."
            )

        logger.info(
            "F-1 PASS: Net sales stratification retrieved."
        )

        for row in rows:

            logger.info(
                "    Band=%s | Transactions=%s | "
                "TRX Qty=%s | Net Sales=%s",
                row["sales_band"],
                row["transaction_count"],
                row["total_trx_qty"],
                row["total_net_sales"]
            )

    #----------------------------------------------------------------------
    # F-2: Unknown HCP mapping
    #----------------------------------------------------------------------
    elif "rx-1011" in normalized:

        if not rows or rows[0]["hcp_sk"] != -1:

            raise ValueError(
                "F-2 failed. RX-1011 must map to hcp_sk = -1."
            )

        logger.info(
            "F-2 PASS: RX-1011 maps to unknown HCP key -1."
        )

    #----------------------------------------------------------------------
    # F-2: HCP-001 realignment attribution
    #----------------------------------------------------------------------
    elif "rx-1009" in normalized:

        if not rows:

            raise ValueError(
                "F-2 failed. RX-1009 was not found."
            )

        row = rows[0]

        if (
            row["hcp_id"] != "HCP-001"
            or row["territory_code"] != "SOUTH-T3"
            or row["tier"] != "Platinum"
        ):

            raise ValueError(
                "F-2 failed. RX-1009 attribution is incorrect."
            )

        logger.info(
            "F-2 PASS: RX-1009 maps to HCP-001 SOUTH-T3 / Platinum."
        )

    #----------------------------------------------------------------------
    # F-2: HCP-009 attribution
    #----------------------------------------------------------------------
    elif "rx-1010" in normalized:

        if not rows:

            raise ValueError(
                "F-2 failed. RX-1010 was not found."
            )

        if rows[0]["hcp_id"] != "HCP-009":

            raise ValueError(
                "F-2 failed. RX-1010 must map to HCP-009."
            )

        logger.info(
            "F-2 PASS: RX-1010 maps to HCP-009."
        )

    #----------------------------------------------------------------------
    # F-3: Fact sales calculation validation
    #----------------------------------------------------------------------
    elif label.startswith("F-3"):

        if rows:

            raise ValueError(
                f"F-3 failed. Incorrect sales calculations: {rows}"
            )

        logger.info(
            "F-3 PASS: Net sales and NRX percentage calculations verified."
        )

    #----------------------------------------------------------------------
    # F-4: Fact referential integrity
    #----------------------------------------------------------------------
    elif label.startswith("F-4") or "left join" in normalized:

        if rows:

            raise ValueError(
                f"F-4 failed. Unresolved fact references: {rows}"
            )

        logger.info(
            "F-4 PASS: Fact referential integrity verified."
        )

    else:

        raise ValueError(
            f"No validation handler configured for: {label}"
        )

    return len(rows)

def execute_sql_validations(engine, config, logger):

    logger.info("step_7: SQL validation started.")

    validation_path = Path(
        config["resolved"]["validation_file"]
    )

    if not validation_path.exists():

        raise FileNotFoundError(
            f"Validation SQL file not found: {validation_path}"
        )

    statements = read_validation_statements(validation_path)

    if not statements:

        raise ValueError(
            "No SQL validation statements found."
        )

    logger.info(
        "Total validation SQL statements found: %s",
        len(statements)
    )

    passed_tests = 0

    with engine.connect() as connection:

        for index, (label, statement) in enumerate(
            statements,
            start=1
        ):

            logger.info(
                "Validation query %s: %s",
                index,
                label
            )

            validate_statement(
                connection,
                label,
                statement,
                logger
            )

            passed_tests += 1

    logger.info(
        "step_7 completed successfully. "
        "Validation queries passed: %s/%s",
        passed_tests,
        len(statements)
    )

    return passed_tests


#==============================================================================
# 7. Generate execution summary
#==============================================================================
def generate_execution_summary(engine, logger, start_time):

    with engine.connect() as connection:

        hcp_count = connection.execute(
            text("SELECT COUNT(*) FROM Dim_HCP")
        ).scalar_one()

        product_count = connection.execute(
            text("SELECT COUNT(*) FROM Dim_Product")
        ).scalar_one()

        sales_count = connection.execute(
            text("SELECT COUNT(*) FROM Fact_Rx_Sales")
        ).scalar_one()

    end_time = datetime.now()

    duration = (end_time - start_time).total_seconds()

    logger.info("=" * 80)
    logger.info("ETL PIPELINE EXECUTION SUMMARY")
    logger.info("=" * 80)

    logger.info("HCP Dimension Records       : %s", hcp_count)
    logger.info("Product Dimension Records   : %s", product_count)
    logger.info("Sales Fact Records          : %s", sales_count)

    logger.info("-" * 80)

    logger.info("Start Time                  : %s", start_time)
    logger.info("End Time                    : %s", end_time)
    logger.info("Execution Duration          : %.2f seconds", duration)

    logger.info("-" * 80)

    logger.info("Status                      : SUCCESS")

    logger.info("=" * 80)


#==============================================================================
# 8. Main pipeline execution
#==============================================================================
def main():

    server_engine = None
    engine = None
    logger = None

    start_time = datetime.now()

    try:

        #------------------------------------------------------------------
        # Step 1: Read configuration
        #------------------------------------------------------------------
        config = read_config()

        logger = create_logger(config)

        logger.info(
            "run_pipeline.py started at %s",
            get_timestamp()
        )

        logger.info(
            "step_1 completed: Configuration loaded successfully."
        )

        #------------------------------------------------------------------
        # Step 2: Validate source files
        #------------------------------------------------------------------
        validate_source_files(
            config,
            logger
        )

        #------------------------------------------------------------------
        # Step 3: Create database and execute DDL
        #------------------------------------------------------------------
        logger.info(
            "step_3: Database setup started."
        )

        server_engine = create_server_engine(
            config,
            logger
        )

        create_database_if_not_exists(
            config,
            server_engine,
            logger
        )

        server_engine.dispose()
        server_engine = None

        engine = create_db_engine(
            config,
            logger
        )

        execute_ddl(
            engine,
            config,
            logger
        )

        #------------------------------------------------------------------
        # Step 4: HCP dimension - SCD Type 2
        #------------------------------------------------------------------
        logger.info(
            "step_4: Loading data into Dim_HCP started."
        )

        run_hcp_etl(
            engine,
            config,
            logger
        )

        logger.info(
            "step_4 completed successfully."
        )

        #------------------------------------------------------------------
        # Step 5: Product dimension - SCD Type 1
        #------------------------------------------------------------------
        logger.info(
            "step_5: Loading data into Dim_Product started."
        )

        run_product_etl(
            engine,
            config,
            logger
        )

        logger.info(
            "step_5 completed successfully."
        )

        #------------------------------------------------------------------
        # Step 6: Fact sales
        #------------------------------------------------------------------
        logger.info(
            "step_6: Loading data into Fact_Rx_Sales started."
        )

        run_fact_etl(
            engine,
            config,
            logger
        )

        logger.info(
            "step_6 completed successfully."
        )

        #------------------------------------------------------------------
        # Step 7: Execute SQL validation tests
        #------------------------------------------------------------------
        execute_sql_validations(
            engine,
            config,
            logger
        )

        #------------------------------------------------------------------
        # Step 8: Generate final summary
        #------------------------------------------------------------------
        generate_execution_summary(
            engine,
            logger,
            start_time
        )

        logger.info(
            "run_pipeline.py completed at %s",
            get_timestamp()
        )

    except Exception:

        if logger:

            logger.exception(
                "ETL pipeline failed."
            )

        else:

            logging.exception(
                "ETL pipeline failed before logger initialization."
            )

        raise

    finally:

        if server_engine is not None:

            server_engine.dispose()

        if engine is not None:

            engine.dispose()

            if logger:

                logger.info(
                    "Database engine disposed."
                )


#==============================================================================
# 9. Entry point
#==============================================================================
if __name__ == "__main__":

    main()