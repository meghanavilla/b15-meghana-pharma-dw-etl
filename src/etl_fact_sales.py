
#####################################################################################################
# Script Name    : etl_fact_sales.py
# Objective      : Load Product dimension and prescription sales fact records.
# Created By     : Meghana V
# Created Date   : 21-12-2026
# Modified Date  : 21-12-2026
# Modified By    : Meghana V
# Comments       : Implements Product SCD Type 1 and temporal HCP surrogate key lookups.
#####################################################################################################

# PSEUDOCODE
#==============================================================================
# 1. Read and validate Product and Sales source CSV files.
# 2. Cleanse Product records and load Dim_Product using SCD Type 1.
# 3. Cleanse prescription sales records and validate sales measures.
# 4. Resolve Product and point-in-time HCP surrogate keys.
# 5. Calculate gross sales, discount, net sales and NRX percentage.
# 6. Load Fact_Rx_Sales and log execution results.
#==============================================================================

from pathlib import Path
from datetime import datetime, date

import pandas as pd
from sqlalchemy import text

from src.cleansing import (
    require_columns,
    upper_case,
    title_case,
    positive_decimal,
    percentage_value
)


#==============================================================================
# Source column definitions
#==============================================================================
PRODUCT_COLUMNS = [
    "product_id",
    "brand_name",
    "therapeutic_area",
    "unit_price",
    "rebate_pct",
    "launch_date"
]

SALES_COLUMNS = [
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


#==============================================================================
# Step 1: Read Product CSV
#==============================================================================
def read_product_csv(path):

    dataframe = pd.read_csv(
        path,
        dtype={
            "product_id": "string"
        }
    )

    return require_columns(
        dataframe,
        PRODUCT_COLUMNS,
        Path(path).name
    )


#==============================================================================
# Step 2: Cleanse Product records
#==============================================================================
def cleanse_product(dataframe):

    dataframe = dataframe.copy()

    dataframe["product_id"] = dataframe["product_id"].map(
        upper_case
    )

    if dataframe["product_id"].isna().any():

        raise ValueError(
            "product_id cannot be NULL or blank."
        )

    dataframe["brand_name"] = dataframe["brand_name"].map(
        lambda value: title_case(value, "Unknown")
    )

    dataframe["therapeutic_area"] = dataframe["therapeutic_area"].map(
        lambda value: title_case(value, "Unknown")
    )

    dataframe["unit_price"] = dataframe["unit_price"].map(
        lambda value: positive_decimal(value, "unit_price")
    )

    dataframe["rebate_pct"] = dataframe["rebate_pct"].map(
        lambda value: percentage_value(
            value,
            "rebate_pct",
            0.0
        )
    )

    dataframe["launch_date"] = pd.to_datetime(
        dataframe["launch_date"],
        errors="raise"
    ).dt.date

    if dataframe["product_id"].duplicated().any():

        raise ValueError(
            "Duplicate product_id found."
        )

    dataframe["launch_year"] = dataframe["launch_date"].map(
        lambda value: value.year
    )

    return dataframe


#==============================================================================
# Step 3: Load Product dimension using SCD Type 1
#==============================================================================
def load_product_dimension(engine, dataframe, logger):

    insert_sql = text("""
        INSERT INTO Dim_Product
        (
            product_id,
            brand_name,
            therapeutic_area,
            unit_price,
            rebate_pct,
            launch_date,
            launch_year
        )
        VALUES
        (
            :product_id,
            :brand_name,
            :therapeutic_area,
            :unit_price,
            :rebate_pct,
            :launch_date,
            :launch_year
        )
        ON DUPLICATE KEY UPDATE
            brand_name = VALUES(brand_name),
            therapeutic_area = VALUES(therapeutic_area),
            unit_price = VALUES(unit_price),
            rebate_pct = VALUES(rebate_pct),
            launch_date = VALUES(launch_date),
            launch_year = VALUES(launch_year)
    """)

    records = dataframe.to_dict("records")

    with engine.begin() as connection:

        connection.execute(
            insert_sql,
            records
        )

    logger.info(
        "Dim_Product loaded successfully. Records processed: %s",
        len(records)
    )


def run_product_etl(engine, config, logger):

    data_folder = Path(
        config["resolved"]["data_dir"]
    )

    product_path = (
        data_folder / config["paths"]["product_file"]
    )

    logger.info(
        "Reading Product source CSV."
    )

    dataframe = read_product_csv(product_path)

    logger.info(
        "Cleansing Product source records."
    )

    dataframe = cleanse_product(dataframe)

    logger.info(
        "Loading Dim_Product using SCD Type 1."
    )

    load_product_dimension(
        engine,
        dataframe,
        logger
    )

    logger.info(
        "Product ETL completed successfully."
    )


#==============================================================================
# Step 4: Read Sales CSV
#==============================================================================
def read_sales_csv(path):

    dataframe = pd.read_csv(
        path,
        dtype={
            "rx_id": "string",
            "hcp_id": "string",
            "product_id": "string"
        }
    )

    return require_columns(
        dataframe,
        SALES_COLUMNS,
        Path(path).name
    )


#==============================================================================
# Step 5: Cleanse Sales records
#==============================================================================
def cleanse_sales(dataframe):

    dataframe = dataframe.copy()

    #----------------------------------------------------------------------
    # Cleanse identifier columns
    #----------------------------------------------------------------------
    for column in [
        "rx_id",
        "hcp_id",
        "product_id"
    ]:

        dataframe[column] = dataframe[column].map(
            upper_case
        )

        if dataframe[column].isna().any():

            raise ValueError(
                f"{column} cannot be NULL or blank."
            )

    #----------------------------------------------------------------------
    # Validate prescription date
    #----------------------------------------------------------------------
    dataframe["rx_date"] = pd.to_datetime(
        dataframe["rx_date"],
        errors="raise"
    ).dt.date

    if dataframe["rx_date"].isna().any():

        raise ValueError(
            "rx_date cannot be NULL."
        )

    #----------------------------------------------------------------------
    # Validate created date
    #----------------------------------------------------------------------
    dataframe["created_date"] = pd.to_datetime(
        dataframe["created_date"],
        errors="raise"
    )

    if dataframe["created_date"].isna().any():

        raise ValueError(
            "created_date cannot be NULL."
        )

    #----------------------------------------------------------------------
    # Validate quantity columns
    #----------------------------------------------------------------------
    for column in [
        "trx_qty",
        "nrx_qty"
    ]:

        numeric_values = pd.to_numeric(
            dataframe[column],
            errors="raise"
        )

        if numeric_values.isna().any():

            raise ValueError(
                f"{column} cannot be NULL."
            )

        if (numeric_values % 1 != 0).any():

            raise ValueError(
                f"{column} must contain whole numbers."
            )

        dataframe[column] = numeric_values.astype(int)

    if (dataframe["trx_qty"] <= 0).any():

        raise ValueError(
            "trx_qty must be greater than zero."
        )

    if (dataframe["nrx_qty"] < 0).any():

        raise ValueError(
            "nrx_qty cannot be negative."
        )

    if (
        dataframe["nrx_qty"] >
        dataframe["trx_qty"]
    ).any():

        raise ValueError(
            "nrx_qty cannot exceed trx_qty."
        )

    #----------------------------------------------------------------------
    # Validate source unit price
    #----------------------------------------------------------------------
    dataframe["unit_price"] = pd.to_numeric(
        dataframe["unit_price"],
        errors="raise"
    )

    if dataframe["unit_price"].isna().any():

        raise ValueError(
            "unit_price cannot be NULL."
        )

    if (dataframe["unit_price"] <= 0).any():

        raise ValueError(
            "unit_price must be greater than zero."
        )

    #----------------------------------------------------------------------
    # Validate source discount amount
    #----------------------------------------------------------------------
    dataframe["discount_amt"] = pd.to_numeric(
        dataframe["discount_amt"],
        errors="raise"
    )

    if dataframe["discount_amt"].isna().any():

        raise ValueError(
            "discount_amt cannot be NULL."
        )

    if (dataframe["discount_amt"] < 0).any():

        raise ValueError(
            "discount_amt cannot be negative."
        )

    gross_amount = (
        dataframe["trx_qty"] *
        dataframe["unit_price"]
    )

    if (
        dataframe["discount_amt"] >
        gross_amount
    ).any():

        raise ValueError(
            "discount_amt cannot exceed gross sales amount."
        )

    #----------------------------------------------------------------------
    # Check duplicate prescription IDs
    #----------------------------------------------------------------------
    if dataframe["rx_id"].duplicated().any():

        raise ValueError(
            "Duplicate rx_id found."
        )

    return dataframe


#==============================================================================
# Step 6: Resolve Product and HCP surrogate keys
#==============================================================================
def resolve_dimensions(engine, dataframe):

    with engine.connect() as connection:

        products = pd.read_sql(
            text("""
                SELECT
                    product_sk,
                    product_id
                FROM Dim_Product
            """),
            connection
        )

        hcps = pd.read_sql(
            text("""
                SELECT
                    hcp_sk,
                    hcp_id,
                    eff_start_date,
                    eff_end_date
                FROM Dim_HCP
            """),
            connection
        )

    #----------------------------------------------------------------------
    # Resolve Product surrogate key
    #----------------------------------------------------------------------
    result = dataframe.merge(
        products,
        on="product_id",
        how="left",
        validate="many_to_one"
    )

    if result["product_sk"].isna().any():

        missing = result.loc[
            result["product_sk"].isna(),
            "product_id"
        ].unique().tolist()

        raise ValueError(
            f"Product IDs not found in Dim_Product: {missing}"
        )

    #----------------------------------------------------------------------
    # Prepare HCP records for temporal lookup
    #----------------------------------------------------------------------
    hcps["eff_start_date"] = hcps["eff_start_date"].map(
        lambda value: value.to_pydatetime()
        if hasattr(value, "to_pydatetime")
        else value
    )

    hcps["eff_end_date"] = hcps["eff_end_date"].map(
        lambda value: value.to_pydatetime()
        if hasattr(value, "to_pydatetime")
        else value
    )

    hcp_groups = {
        hcp_id: group.to_dict("records")
        for hcp_id, group in hcps.groupby("hcp_id")
    }

    resolved_keys = []

    #----------------------------------------------------------------------
    # Resolve HCP surrogate key based on prescription date
    #----------------------------------------------------------------------
    for row in result.to_dict("records"):

        rx_date = row["rx_date"]

        matched_records = []

        for hcp in hcp_groups.get(
            row["hcp_id"],
            []
        ):

            start_date = hcp["eff_start_date"].date()

            end_date = hcp["eff_end_date"].date()

            if start_date <= rx_date <= end_date:

                matched_records.append(hcp)

        if matched_records:

            # Select the latest effective HCP version.
            # This handles same-day HCP realignment.
            matched_hcp = max(
                matched_records,
                key=lambda record: record["eff_start_date"]
            )

            matched_key = int(
                matched_hcp["hcp_sk"]
            )

        else:

            matched_key = -1

        resolved_keys.append(matched_key)

    result["resolved_hcp_sk"] = resolved_keys

    return result


#==============================================================================
# Step 7: Calculate Sales measures
#==============================================================================
def calculate_metrics(dataframe):

    dataframe = dataframe.copy()

    # Gross Sales = TRX Quantity * Source Unit Price
    dataframe["gross_sales_amt"] = (
        dataframe["trx_qty"] *
        dataframe["unit_price"]
    ).round(2)

    # Use discount amount directly from the Sales source CSV.
    dataframe["discount_amt"] = (
        dataframe["discount_amt"]
    ).round(2)

    # Net Sales = Gross Sales - Source Discount
    dataframe["net_sales_amt"] = (
        dataframe["gross_sales_amt"] -
        dataframe["discount_amt"]
    ).round(2)

    # NRX Percentage = (NRX Quantity / TRX Quantity) * 100
    dataframe["nrx_pct"] = (
        dataframe["nrx_qty"] * 100 /
        dataframe["trx_qty"]
    ).round(2)

    return dataframe


#==============================================================================
# Step 8: Load Fact_Rx_Sales
#==============================================================================
def load_fact(engine, dataframe, logger):

    insert_sql = text("""
        INSERT INTO Fact_Rx_Sales
        (
            rx_id,
            rx_date,
            hcp_sk,
            product_sk,
            trx_qty,
            nrx_qty,
            gross_sales_amt,
            discount_amt,
            net_sales_amt,
            nrx_pct
        )
        VALUES
        (
            :rx_id,
            :rx_date,
            :hcp_sk,
            :product_sk,
            :trx_qty,
            :nrx_qty,
            :gross,
            :discount,
            :net,
            :nrx_pct
        )
        ON DUPLICATE KEY UPDATE
            rx_date = VALUES(rx_date),
            hcp_sk = VALUES(hcp_sk),
            product_sk = VALUES(product_sk),
            trx_qty = VALUES(trx_qty),
            nrx_qty = VALUES(nrx_qty),
            gross_sales_amt = VALUES(gross_sales_amt),
            discount_amt = VALUES(discount_amt),
            net_sales_amt = VALUES(net_sales_amt),
            nrx_pct = VALUES(nrx_pct)
    """)

    records = []

    for row in dataframe.to_dict("records"):

        records.append({

            "rx_id": row["rx_id"],

            "rx_date": row["rx_date"],

            "hcp_sk": int(
                row["resolved_hcp_sk"]
            ),

            "product_sk": int(
                row["product_sk"]
            ),

            "trx_qty": int(
                row["trx_qty"]
            ),

            "nrx_qty": int(
                row["nrx_qty"]
            ),

            "gross": float(
                row["gross_sales_amt"]
            ),

            "discount": float(
                row["discount_amt"]
            ),

            "net": float(
                row["net_sales_amt"]
            ),

            "nrx_pct": float(
                row["nrx_pct"]
            )
        })

    with engine.begin() as connection:

        connection.execute(
            insert_sql,
            records
        )

    logger.info(
        "Fact_Rx_Sales loaded successfully. Transactions: %s",
        len(records)
    )


#==============================================================================
# Step 9: Orchestrate Fact ETL
#==============================================================================
def run_fact_etl(engine, config, logger):

    data_folder = Path(
        config["resolved"]["data_dir"]
    )

    sales_path = (
        data_folder / config["paths"]["sales_file"]
    )

    logger.info(
        "Reading prescription sales source CSV."
    )

    dataframe = read_sales_csv(sales_path)

    logger.info(
        "Cleansing prescription sales records."
    )

    dataframe = cleanse_sales(dataframe)

    logger.info(
        "Resolving HCP and Product surrogate keys."
    )

    dataframe = resolve_dimensions(
        engine,
        dataframe
    )

    logger.info(
        "Calculating sales metrics."
    )

    dataframe = calculate_metrics(dataframe)

    logger.info(
        "Loading Fact_Rx_Sales."
    )

    load_fact(
        engine,
        dataframe,
        logger
    )

    logger.info(
        "Fact ETL completed successfully."
    )