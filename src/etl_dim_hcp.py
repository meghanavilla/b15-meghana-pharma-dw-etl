
#####################################################################################################
# Script Name    : etl_dim_hcp.py
# Objective      : Load HCP records using incremental processing and SCD Type 2.
# Created By     : Meghana V
# Created Date   : 21-12-2026
# Modified Date  : 21-12-2026
# Modified By    : Meghana V
# Comments       : Maintains historical HCP versions and tracks source watermarks.
#####################################################################################################

# PSEUDOCODE
#==============================================================================
# 1. Read and validate Day 1 and Day 2 HCP source CSV files.
# 2. Cleanse HCP records and remove duplicates.
# 3. Load Day 1 baseline records and initialize control table watermarks.
# 4. Identify Day 2 incremental records using the watermarks.
# 5. Apply SCD Type 2 to insert new HCPs and update changed HCPs.
# 6. Update watermarks and log the ETL execution results.
#==============================================================================


from pathlib import Path
import re

import pandas as pd
from sqlalchemy import text

from src.cleansing import (
    require_columns,
    upper_case,
    title_case,
    clean_email
)


#============================
# Configuration
#============================

COLUMNS = [
    "hcp_id",
    "npi",
    "full_name",
    "specialty",
    "clinic_city",
    "territory_code",
    "tier",
    "email",
    "created_date",
    "modified_date"
]

TRACKED_COLUMNS = [
    "territory_code",
    "tier",
    "specialty",
    "clinic_city"
]

OPEN_END = "9999-12-31 23:59:59"


#============================
# Step 1: Read HCP CSV files
#============================

def read_hcp_csv(path):

    dataframe = pd.read_csv(
        path,
        dtype={
            "hcp_id": "string",
            "npi": "string"
        }
    )

    return require_columns(
        dataframe,
        COLUMNS,
        Path(path).name
    )


#============================
# Step 2: Cleanse and deduplicate
#============================

def cleanse_hcp(dataframe):

    dataframe = dataframe.copy()

    # Clean HCP ID
    dataframe["hcp_id"] = dataframe["hcp_id"].map(upper_case)

    if dataframe["hcp_id"].isna().any():
        raise ValueError("hcp_id cannot be NULL or blank.")

    # Clean NPI
    dataframe["npi"] = dataframe["npi"].map(
        lambda value: upper_case(value, "UNKNOWN")
    )

    # Clean HCP name
    dataframe["full_name"] = dataframe["full_name"].map(
        lambda value: re.sub(
            r"[.,;:!?]+$",
            "",
            title_case(value, "Unknown")
        )
    )

    # Clean specialty
    dataframe["specialty"] = dataframe["specialty"].map(
        lambda value: upper_case(value, "GENERAL PRACTICE")
    )

    # Clean clinic city
    dataframe["clinic_city"] = dataframe["clinic_city"].map(
        lambda value: title_case(value, "Unknown")
    )

    # Clean territory
    dataframe["territory_code"] = dataframe["territory_code"].map(
        lambda value: upper_case(value, "UNASSIGNED")
    )

    # Clean tier
    dataframe["tier"] = dataframe["tier"].map(
        lambda value: title_case(value, "Standard")
    )

    # Clean email
    dataframe["email"] = dataframe["email"].map(clean_email)

    # Convert date columns
    for column in ["created_date", "modified_date"]:

        dataframe[column] = pd.to_datetime(
            dataframe[column],
            errors="raise"
        )

        if dataframe[column].isna().any():
            raise ValueError(
                f"{column} cannot contain NULL values."
            )

    # Keep the latest record for each HCP
    dataframe = dataframe.sort_values(
        ["modified_date", "created_date"]
    )

    dataframe = dataframe.drop_duplicates(
        subset=["hcp_id"],
        keep="last"
    )

    dataframe = dataframe.reset_index(drop=True)

    return dataframe


#============================
# Step 3: Load Day 1 baseline
#============================

def load_baseline(engine, dataframe, logger):

    with engine.begin() as connection:

        existing_count = connection.execute(
            text("""
                SELECT COUNT(*)
                FROM Dim_HCP
                WHERE hcp_id <> 'UNKNOWN'
            """)
        ).scalar_one()

        if existing_count > 0:

            logger.info(
                "Day 1 baseline already loaded. Skipping."
            )

            return

        insert_sql = text("""
            INSERT INTO Dim_HCP
            (
                hcp_id,
                npi,
                full_name,
                specialty,
                clinic_city,
                territory_code,
                tier,
                email,
                eff_start_date,
                eff_end_date,
                is_current,
                created_date,
                modified_date
            )
            VALUES
            (
                :hcp_id,
                :npi,
                :full_name,
                :specialty,
                :clinic_city,
                :territory_code,
                :tier,
                :email,
                :created_date,
                :open_end,
                TRUE,
                :created_date,
                :modified_date
            )
        """)

        records = []

        for row in dataframe.to_dict("records"):

            records.append({
                **row,
                "created_date": row["created_date"].to_pydatetime(),
                "modified_date": row["modified_date"].to_pydatetime(),
                "open_end": OPEN_END
            })

        if records:
            connection.execute(insert_sql, records)

        # Initialize control table watermarks
        connection.execute(
            text("""
                UPDATE control_table
                SET
                    max_created_date = :created,
                    max_modified_date = :modified
                WHERE table_id = 'Dim_HCP'
            """),
            {
                "created": dataframe["created_date"].max().to_pydatetime(),
                "modified": dataframe["modified_date"].max().to_pydatetime()
            }
        )

    logger.info(
        "Day 1 baseline loaded. Unique business HCPs: %s",
        len(dataframe)
    )


#============================
# Step 4: Identify incremental records
#============================

def get_delta(engine, dataframe):

    with engine.connect() as connection:

        watermark = connection.execute(
            text("""
                SELECT
                    max_created_date,
                    max_modified_date
                FROM control_table
                WHERE table_id = 'Dim_HCP'
            """)
        ).mappings().first()

    if watermark is None:
        raise ValueError(
            "Dim_HCP watermark not found in control_table."
        )

    if (
        watermark["max_created_date"] is None
        or watermark["max_modified_date"] is None
    ):
        raise ValueError(
            "Dim_HCP watermarks cannot be NULL."
        )

    delta = dataframe[
        (
            dataframe["created_date"]
            > watermark["max_created_date"]
        )
        |
        (
            dataframe["modified_date"]
            > watermark["max_modified_date"]
        )
    ].copy()

    return delta.reset_index(drop=True)


#============================
# Step 5: Apply SCD Type 2
#============================

def apply_scd2(engine, delta, effective_date, logger):

    if delta.empty:

        logger.info(
            "No incremental HCP records found."
        )

        return

    start_date = pd.Timestamp(
        effective_date
    ).to_pydatetime()

    end_date = (
        pd.Timestamp(effective_date)
        - pd.Timedelta(seconds=1)
    ).to_pydatetime()

    if end_date >= start_date:
        raise ValueError(
            "Invalid SCD Type 2 effective date."
        )

    inserted_count = 0
    updated_count = 0
    unchanged_count = 0

    with engine.begin() as connection:

        for row in delta.to_dict("records"):

            # Find the current HCP record
            current = connection.execute(
                text("""
                    SELECT *
                    FROM Dim_HCP
                    WHERE hcp_id = :hcp_id
                      AND is_current = TRUE
                    ORDER BY eff_start_date DESC
                    LIMIT 1
                """),
                {
                    "hcp_id": row["hcp_id"]
                }
            ).mappings().first()

            #----------------------------------
            # Case 1: New HCP record
            #----------------------------------

            if current is None:

                connection.execute(
                    text("""
                        INSERT INTO Dim_HCP
                        (
                            hcp_id,
                            npi,
                            full_name,
                            specialty,
                            clinic_city,
                            territory_code,
                            tier,
                            email,
                            eff_start_date,
                            eff_end_date,
                            is_current,
                            created_date,
                            modified_date
                        )
                        VALUES
                        (
                            :hcp_id,
                            :npi,
                            :full_name,
                            :specialty,
                            :clinic_city,
                            :territory_code,
                            :tier,
                            :email,
                            :start_date,
                            :open_end,
                            TRUE,
                            :created_date,
                            :modified_date
                        )
                    """),
                    {
                        **row,
                        "start_date": row["created_date"].to_pydatetime(),
                        "open_end": OPEN_END,
                        "created_date": row["created_date"].to_pydatetime(),
                        "modified_date": row["modified_date"].to_pydatetime()
                    }
                )

                inserted_count += 1

                logger.info(
                    "New HCP inserted: %s",
                    row["hcp_id"]
                )

                continue

            #----------------------------------
            # Case 2: Existing HCP record
            #----------------------------------

            changed = any(
                str(current[column] or "").strip().upper()
                != str(row[column] or "").strip().upper()
                for column in TRACKED_COLUMNS
            )

            # No tracked attribute changes
            if not changed:

                unchanged_count += 1

                continue

            # Validate effective date
            if start_date <= current["eff_start_date"]:

                raise ValueError(
                    f"Effective date must be later than the current "
                    f"version start date for HCP {row['hcp_id']}."
                )

            # Expire old record
            connection.execute(
                text("""
                    UPDATE Dim_HCP
                    SET
                        is_current = FALSE,
                        eff_end_date = :end_date
                    WHERE hcp_sk = :hcp_sk
                      AND is_current = TRUE
                """),
                {
                    "end_date": end_date,
                    "hcp_sk": current["hcp_sk"]
                }
            )

            # Insert new version
            connection.execute(
                text("""
                    INSERT INTO Dim_HCP
                    (
                        hcp_id,
                        npi,
                        full_name,
                        specialty,
                        clinic_city,
                        territory_code,
                        tier,
                        email,
                        eff_start_date,
                        eff_end_date,
                        is_current,
                        created_date,
                        modified_date
                    )
                    VALUES
                    (
                        :hcp_id,
                        :npi,
                        :full_name,
                        :specialty,
                        :clinic_city,
                        :territory_code,
                        :tier,
                        :email,
                        :start_date,
                        :open_end,
                        TRUE,
                        :created_date,
                        :modified_date
                    )
                """),
                {
                    **row,
                    "start_date": start_date,
                    "open_end": OPEN_END,
                    "created_date": row["created_date"].to_pydatetime(),
                    "modified_date": row["modified_date"].to_pydatetime()
                }
            )

            updated_count += 1

            logger.info(
                "HCP SCD Type 2 update completed: %s",
                row["hcp_id"]
            )

        # Update watermarks after processing all delta records
        connection.execute(
            text("""
                UPDATE control_table
                SET
                    max_created_date = GREATEST(
                        max_created_date,
                        :created
                    ),
                    max_modified_date = GREATEST(
                        max_modified_date,
                        :modified
                    )
                WHERE table_id = 'Dim_HCP'
            """),
            {
                "created": delta["created_date"].max().to_pydatetime(),
                "modified": delta["modified_date"].max().to_pydatetime()
            }
        )

    logger.info("SCD Type 2 processing completed.")
    logger.info("New HCP records inserted: %s", inserted_count)
    logger.info("Existing HCP records updated: %s", updated_count)
    logger.info("Unchanged HCP records skipped: %s", unchanged_count)


#============================
# Step 6: Orchestrate HCP ETL
#============================

def run_hcp_etl(engine, config, logger):

    data_folder = Path(
        config["resolved"]["data_dir"]
    )

    day1_path = (
        data_folder
        / config["paths"]["hcp_day1_file"]
    )

    day2_path = (
        data_folder
        / config["paths"]["hcp_day2_file"]
    )

    logger.info("Reading HCP source files.")

    # Read and cleanse Day 1
    day1 = cleanse_hcp(
        read_hcp_csv(day1_path)
    )

    # Read and cleanse Day 2
    day2 = cleanse_hcp(
        read_hcp_csv(day2_path)
    )

    logger.info("HCP source cleansing completed.")
    logger.info("Day 1 unique HCP records: %s", len(day1))
    logger.info("Day 2 unique HCP records: %s", len(day2))

    # Load Day 1 baseline
    logger.info("Loading Day 1 baseline.")

    load_baseline(
        engine,
        day1,
        logger
    )

    # Identify Day 2 delta
    logger.info("Identifying Day 2 incremental records.")

    delta = get_delta(
        engine,
        day2
    )

    logger.info(
        "Day 2 delta records: %s",
        len(delta)
    )

    # Apply SCD Type 2
    logger.info("Applying SCD Type 2 changes.")

    apply_scd2(
        engine,
        delta,
        config["pipeline"]["realignment_effective_date"],
        logger
    )

    logger.info("HCP ETL completed successfully.")