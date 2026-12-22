
#####################################################################################################
# Script Name    : cleansing.py
# Objective      : Provide reusable cleansing and validation functions for ETL source data.
# Created By     : Meghana V
# Created Date   : 21-12-2026
# Modified Date  : 21-12-2026
# Modified By    : Meghana V
# Comments       : Handles text normalization, casing, email and numeric validation.
#####################################################################################################

# PSEUDOCODE
#==============================================================================
# 1. Normalize NULL, blank and whitespace-only values.
# 2. Standardize text casing and remove unwanted characters.
# 3. Validate email formats and mandatory source columns.
# 4. Validate numeric and percentage values.
# 5. Return standardized values to the ETL modules.
#==============================================================================

import re
import pandas as pd


#============================
# Step 1: Normalize text
#============================

def clean_text(value, default=None):

    if pd.isna(value):
        return default

    value = re.sub(r"\s+", " ", str(value)).strip()

    return value if value else default


#============================
# Step 2: Standardize casing
#============================

def title_case(value, default=None):

    value = clean_text(value, default)

    return value.title() if value is not None else default


def upper_case(value, default=None):

    value = clean_text(value, default)

    return value.upper() if value is not None else default


def lower_case(value, default=None):

    value = clean_text(value, default)

    return value.lower() if value is not None else default


#============================
# Step 3: Validate email
#============================

EMAIL_PATTERN = re.compile(
    r"^[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+$"
)


def clean_email(value, default="not_provided@unknown.com"):

    value = lower_case(value)

    if value and EMAIL_PATTERN.fullmatch(value):
        return value

    return default


#============================
# Step 4: Validate source columns
#============================

def require_columns(dataframe, columns, file_name):

    missing = sorted(set(columns) - set(dataframe.columns))

    if missing:
        raise ValueError(
            f"{file_name} is missing required columns: {missing}"
        )

    return dataframe


#============================
# Step 5: Validate numeric values
#============================

def positive_decimal(value, field):

    number = pd.to_numeric(value, errors="coerce")

    if pd.isna(number) or number <= 0:
        raise ValueError(
            f"{field} must be a positive number. Received: {value!r}"
        )

    return round(float(number), 2)


def percentage_value(value, field, default=0.0):

    if pd.isna(value) or str(value).strip() == "":
        return default

    number = pd.to_numeric(value, errors="coerce")

    if pd.isna(number) or number < 0 or number > 100:
        raise ValueError(
            f"{field} must be between 0 and 100. Received: {value!r}"
        )

    return round(float(number), 2)