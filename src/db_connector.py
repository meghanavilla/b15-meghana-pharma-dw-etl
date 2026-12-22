
#####################################################################################################
# Script Name    : db_connector.py
# Objective      : Create the MySQL database and manage SQLAlchemy connections.
# Created By     : Meghana V
# Created Date   : 21-12-2026
# Modified Date  : 21-12-2026
# Modified By    : Meghana V
# Comments       : Database connection properties are read from config.ini.
#####################################################################################################

# PSEUDOCODE
#==============================================================================
# 1. Read database settings from configuration.
# 2. Create a server-level connection without selecting a database.
# 3. Create the project database if it does not exist.
# 4. Create a database-level connection.
# 5. Test database connectivity.
# 6. Return the database engine.
#==============================================================================

import re

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


#==============================================================================
# 1. Build MySQL connection URL
#==============================================================================
def build_mysql_url(db, database=None):

    return URL.create(
        "mysql+pymysql",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=db.getint("port"),
        database=database,
        query={"charset": db.get("charset", "utf8mb4")}
    )


#==============================================================================
# 2. Create server-level engine
#==============================================================================
def create_server_engine(config, logger):

    db = config["mysql"]

    logger.info("Reading MySQL server connection settings.")

    url = build_mysql_url(db)

    engine = create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=3600,
        future=True
    )

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        logger.info("MySQL server connection established successfully.")

        return engine

    except Exception:
        logger.exception("MySQL server connection failed.")
        engine.dispose()
        raise


#==============================================================================
# 3. Create database if it does not exist
#==============================================================================
def create_database_if_not_exists(config, server_engine, logger):

    database_name = config["mysql"]["database"]

    # Validate identifier before using it in the SQL statement.
    if not re.fullmatch(r"[A-Za-z0-9_]+", database_name):
        raise ValueError("Invalid MySQL database name.")

    logger.info("Checking project database: %s", database_name)

    with server_engine.begin() as connection:

        connection.execute(
            text(
                f"CREATE DATABASE IF NOT EXISTS `{database_name}` "
                "CHARACTER SET utf8mb4 "
                "COLLATE utf8mb4_unicode_ci"
            )
        )

    logger.info(
        "Database '%s' is ready.",
        database_name
    )


#==============================================================================
# 4. Create database-level engine
#==============================================================================
def create_db_engine(config, logger):

    db = config["mysql"]

    logger.info("Creating connection to project database.")

    url = build_mysql_url(
        db,
        database=db["database"]
    )

    engine = create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=3600,
        future=True
    )

    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        logger.info("MySQL database connection established successfully.")

        return engine

    except Exception:
        logger.exception("MySQL database connection failed.")
        engine.dispose()
        raise
