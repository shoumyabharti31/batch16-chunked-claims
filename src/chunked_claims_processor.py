
#########################################################################
#
# Script name: chunked_claims_processor.py
#
# Objective:
# Process a large pharmaceutical wholesaler claims CSV containing
# 250,000 records using memory-efficient chunk-based processing.
# The pipeline performs data cleansing, business-rule validation,
# quarantine handling, commercial aggregation and database loading.
#
# Created By: Shoumya Bharti
# Created Date: 24/12/2026
# Modified Date: 24/12/2026
#
# Comment:
# This script uses Pandas chunk-based reading to process large CSV files
# without loading the entire dataset into memory. Valid records are
# aggregated by territory and drug code, while rejected records are
# exported separately for quality review.
#
# Input files:
#   config/settings.ini
#   data/incoming/wholesaler_claims_250k.csv
#   sql/create_claims_summary_table.sql
#
# Output files:
#   output/quarantined_claims.csv
#   logs/chunked_processor.log
#   Database table: stg_claims_territory_summary
#
# How to run:
#   1. Open the project root directory in the terminal.
#   2. Install the required dependencies:
#
#          pip install -r requirements.txt
#
#   3. Configure database credentials and processing parameters
#      in config/settings.ini.
#   4. Generate the sample claims dataset if it does not exist:
#
#          python src/generate_sample_claims.py
#
#   5. Execute the main processing pipeline:
#
#          python src/chunked_claims_processor.py
#
#   6. Review the quarantine CSV, execution log and database summary.
#
# Dependencies:
#   pandas, SQLAlchemy, psycopg2-binary
#   Python standard libraries: configparser, logging, pathlib,
#   sys, time, tracemalloc, math
#
# Database:
#   PostgreSQL is the primary database.
#   SQLite is used as a fallback when PostgreSQL is unavailable.
#
# Important:
#   Database credentials must remain in the local settings.ini file.
#   Do not commit settings.ini, generated CSV files or execution logs
#   to the Git repository.
#
#########################################################################


#########################################################################
#
# PSEUDOCODE:
#
# Step 1: Load configuration, initialize directories, logging and database.
# Step 2: Start memory and execution-time monitoring.
# Step 3: Read the input CSV in chunks using a generator.
# Step 4: Normalize, cleanse, validate and quarantine rejected records.
# Step 5: Aggregate valid commercial records across all chunks.
# Step 6: Load the consolidated summary, reconcile and report performance.
#
#########################################################################


#<< SECTION A: IMPORT LIBRARIES AND CONFIGURATION >>


# Step 1: Import the required libraries.
# These modules support configuration management, chunk processing,
# database operations, logging and resource monitoring.

import configparser
import logging
import math
import sys
import time
import tracemalloc

from pathlib import Path

import pandas as pd

from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import SQLAlchemyError


# Resolve the project root independently of the terminal location.

BASE_DIR = Path(__file__).resolve().parent.parent


# Load project configuration from settings.ini.
# Fallback values are provided for missing configuration entries.

CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

config = configparser.ConfigParser()
config.read(CONFIG_FILE)


# Database configuration.

DB_HOST = config.get("database", "host", fallback="localhost")
DB_PORT = config.getint("database", "port", fallback=5432)
DB_NAME = config.get("database", "dbname", fallback="pharma_ops_db")
DB_USER = config.get("database", "user", fallback="pharma_admin")
DB_PASSWORD = config.get("database", "password", fallback="")


# File paths and processing configuration.

INPUT_FILE = BASE_DIR / config.get(
    "paths",
    "input_csv",
    fallback="data/incoming/wholesaler_claims_250k.csv"
)

QUARANTINE_FILE = BASE_DIR / config.get(
    "paths",
    "quarantine_csv",
    fallback="output/quarantined_claims.csv"
)

SQL_FILE = BASE_DIR / config.get(
    "paths",
    "sql_init_file",
    fallback="sql/create_claims_summary_table.sql"
)

LOG_FILE = BASE_DIR / config.get(
    "paths",
    "log_file",
    fallback="logs/chunked_processor.log"
)

CHUNK_SIZE = config.getint(
    "processing",
    "chunk_size",
    fallback=10000
)

MAX_REBATE_PCT = config.getfloat(
    "processing",
    "max_rebate_pct",
    fallback=25.0
)

VALID_TERRITORIES = [
    territory.strip().upper()
    for territory in config.get(
        "processing",
        "valid_territories",
        fallback="NORTH,SOUTH,EAST,WEST"
    ).split(",")
]


#<< SECTION B: DIRECTORY INITIALIZATION AND LOGGING >>


# Create the required project directories before processing starts.

DIRECTORIES = [
    INPUT_FILE.parent,
    QUARANTINE_FILE.parent,
    LOG_FILE.parent
]

for directory in DIRECTORIES:
    directory.mkdir(parents=True, exist_ok=True)


# Configure logging to display messages in both the terminal
# and the application log file.

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(LOG_FILE, encoding="utf-8")
    ],
    force=True
)

logger = logging.getLogger(__name__)

logger.info("Claims processing pipeline initialized.")
logger.info("Input file: %s", INPUT_FILE)
logger.info("Chunk size: %s", CHUNK_SIZE)


#<< SECTION C: DATABASE INITIALIZATION >>


# Step 1 continued: Establish the database connection.
# PostgreSQL is attempted first. If its connection is unavailable,
# the pipeline switches to a local SQLite database.

def initialize_database():

    try:
        database_url = URL.create(
            drivername="postgresql+psycopg2",
            username=DB_USER,
            password=DB_PASSWORD,
            host=DB_HOST,
            port=DB_PORT,
            database=DB_NAME
        )

        engine = create_engine(
            database_url,
            pool_pre_ping=True
        )

        # Verify that PostgreSQL is reachable before using the engine.
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logger.info("PostgreSQL database connection established.")

    except SQLAlchemyError as error:

        logger.warning(
            "PostgreSQL connection unavailable: %s",
            error
        )

        logger.warning("Switching to SQLite fallback database.")

        sqlite_file = BASE_DIR / "data" / "pharma_ops.db"
        sqlite_file.parent.mkdir(parents=True, exist_ok=True)

        engine = create_engine(
            f"sqlite:///{sqlite_file}"
        )

        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logger.info(
            "SQLite fallback database initialized: %s",
            sqlite_file
        )

    # Execute the supplied SQL script to create the destination table.
    sql_script = SQL_FILE.read_text(encoding="utf-8")

    with engine.begin() as conn:
        conn.execute(text(sql_script))

    logger.info("Destination database table is ready.")

    return engine


engine = initialize_database()


#<< SECTION D: GENERATOR-BASED CHUNK READER >>


# Step 2: Read the source CSV in manageable chunks.
# Using the chunksize and iterator functionality prevents the complete
# 250,000-row dataset from being loaded into memory at once.

def stream_claims_chunks(csv_path: Path, chunk_size: int):

    for chunk_index, chunk_df in enumerate(
        pd.read_csv(csv_path, chunksize=chunk_size),
        start=1
    ):

        yield chunk_index, chunk_df


#<< SECTION E: CHUNK CLEANSING AND VALIDATION >>


# Step 3: Normalize fields, handle missing values and apply
# pharmaceutical commercial validation rules to each chunk.

def process_claim_chunk(chunk_df: pd.DataFrame):

    # Normalize territory and drug code values.
    # Remove surrounding whitespace and convert text to uppercase.

    chunk_df["territory"] = (
        chunk_df["territory"]
        .astype("string")
        .str.strip()
        .str.upper()
    )

    chunk_df["drug_code"] = (
        chunk_df["drug_code"]
        .astype("string")
        .str.strip()
        .str.upper()
    )


    # Replace blank rebate values with 0.00.
    # Convert numerical fields into their required data types.

    chunk_df["rebate_pct"] = chunk_df["rebate_pct"].replace(
        r"^\s*$",
        pd.NA,
        regex=True
    )

    chunk_df["rebate_pct"] = (
        pd.to_numeric(
            chunk_df["rebate_pct"],
            errors="coerce"
        )
        .fillna(0.00)
        .astype(float)
    )

    chunk_df["vials_qty"] = (
        pd.to_numeric(
            chunk_df["vials_qty"],
            errors="coerce"
        )
        .fillna(0)
        .astype("int64")
    )

    chunk_df["unit_price_usd"] = (
        pd.to_numeric(
            chunk_df["unit_price_usd"],
            errors="coerce"
        )
        .fillna(0.0)
        .astype(float)
    )


    # Apply business validation rules.
    # Each rejected record receives exactly one rejection reason.
    # When multiple rules fail, the first matching rule takes priority.

    chunk_df["rejection_reason"] = ""

    invalid_qty = chunk_df["vials_qty"] <= 0

    chunk_df.loc[
        invalid_qty,
        "rejection_reason"
    ] = "INVALID_QTY"


    invalid_rebate = (
        (chunk_df["rebate_pct"] < 0.0)
        | (chunk_df["rebate_pct"] > MAX_REBATE_PCT)
    )

    invalid_rebate &= chunk_df["rejection_reason"].eq("")

    chunk_df.loc[
        invalid_rebate,
        "rejection_reason"
    ] = "REBATE_OUT_OF_RANGE"


    invalid_territory = ~chunk_df["territory"].isin(
        VALID_TERRITORIES
    )

    invalid_territory &= chunk_df["rejection_reason"].eq("")

    chunk_df.loc[
        invalid_territory,
        "rejection_reason"
    ] = "INVALID_TERRITORY"


    # Separate rejected records from valid commercial records.

    rejected_df = chunk_df[
        chunk_df["rejection_reason"] != ""
    ].copy()

    valid_df = chunk_df[
        chunk_df["rejection_reason"] == ""
    ].copy()

    return valid_df, rejected_df


#<< SECTION F: COMMERCIAL CALCULATION AND AGGREGATION >>


# Step 4: Calculate financial metrics and aggregate valid records.
# Only validated records participate in commercial calculations.

def aggregate_valid_claims(valid_df: pd.DataFrame):

    if valid_df.empty:
        return {}

    # Calculate gross and net sales for each valid claim.

    valid_df["gross_sales_usd"] = (
        valid_df["vials_qty"]
        * valid_df["unit_price_usd"]
    )

    valid_df["net_sales_usd"] = (
        valid_df["gross_sales_usd"]
        * (1 - valid_df["rebate_pct"] / 100.0)
    )


    # Group records by territory and drug code.
    # Aggregate the required commercial metrics for the current chunk.

    grouped_df = (
        valid_df
        .groupby(["territory", "drug_code"])
        .agg(
            claim_count=("claim_id", "count"),
            total_vials=("vials_qty", "sum"),
            gross_sales_usd=("gross_sales_usd", "sum"),
            net_sales_usd=("net_sales_usd", "sum")
        )
        .reset_index()
    )

    return grouped_df


#<< SECTION G: MAIN CHUNK PROCESSING PIPELINE >>


# Step 5: Process the complete source file chunk by chunk.
# Remove previous quarantine output before starting to prevent residual
# records from earlier executions from being included in this run.

def run_claims_pipeline():

    if not INPUT_FILE.exists():
        raise FileNotFoundError(
            f"Input claims CSV not found: {INPUT_FILE}"
        )

    if CHUNK_SIZE <= 0:
        raise ValueError("Chunk size must be greater than zero.")

    if QUARANTINE_FILE.exists():
        QUARANTINE_FILE.unlink()

        logger.info("Previous quarantine file removed.")


    # Initialize execution monitoring before ingestion begins.

    tracemalloc.start()
    start_time = time.perf_counter()


    # Maintain only aggregated metrics across chunks.
    # Raw DataFrames are never stored in a shared list.

    summary = {}

    quarantine_written = False

    total_source_rows = 0
    total_valid_rows = 0
    total_quarantined_rows = 0

    expected_chunks = math.ceil(
        250000 / CHUNK_SIZE
    )

    logger.info("Starting chunked claims ingestion.")


    try:

        # Stream and process one DataFrame chunk at a time.

        for chunk_index, chunk_df in stream_claims_chunks(
            INPUT_FILE,
            CHUNK_SIZE
        ):

            chunk_rows = len(chunk_df)

            total_source_rows += chunk_rows


            # Normalize and validate the current chunk.

            valid_df, rejected_df = process_claim_chunk(
                chunk_df
            )

            valid_count = len(valid_df)
            quarantine_count = len(rejected_df)

            total_valid_rows += valid_count
            total_quarantined_rows += quarantine_count


            # Append rejected records to the quarantine CSV.
            # The header is written only during the first quarantine write.

            if not rejected_df.empty:

                rejected_df.to_csv(
                    QUARANTINE_FILE,
                    mode="a",
                    index=False,
                    header=not quarantine_written
                )

                quarantine_written = True


            # Calculate and aggregate valid commercial records.

            grouped_df = aggregate_valid_claims(valid_df)

            for _, row in grouped_df.iterrows():

                key = (
                    row["territory"],
                    row["drug_code"]
                )

                if key not in summary:

                    summary[key] = {
                        "territory": row["territory"],
                        "drug_code": row["drug_code"],
                        "claim_count": 0,
                        "total_vials": 0,
                        "gross_sales_usd": 0.0,
                        "net_sales_usd": 0.0
                    }

                summary[key]["claim_count"] += int(
                    row["claim_count"]
                )

                summary[key]["total_vials"] += int(
                    row["total_vials"]
                )

                summary[key]["gross_sales_usd"] += float(
                    row["gross_sales_usd"]
                )

                summary[key]["net_sales_usd"] += float(
                    row["net_sales_usd"]
                )


            # Log processing statistics for every completed chunk.

            logger.info(
                "Chunk %s/%s | rows=%s | valid=%s | quarantined=%s",
                chunk_index,
                expected_chunks,
                chunk_rows,
                valid_count,
                quarantine_count
            )


        #<< SECTION H: FINAL SUMMARY AND DATABASE LOAD >>


        # Step 6: Prepare the consolidated summary for database loading.
        # Round financial values to two decimal places before persistence.

        summary_records = []

        for record in summary.values():

            summary_records.append({
                "territory": record["territory"],
                "drug_code": record["drug_code"],
                "claim_count": record["claim_count"],
                "total_vials": record["total_vials"],
                "gross_sales_usd": round(
                    record["gross_sales_usd"], 2
                ),
                "net_sales_usd": round(
                    record["net_sales_usd"], 2
                )
            })


        summary_df = pd.DataFrame(
            summary_records,
            columns=[
                "territory",
                "drug_code",
                "claim_count",
                "total_vials",
                "gross_sales_usd",
                "net_sales_usd"
            ]
        )


        # Replace the existing database summary atomically.
        # PostgreSQL uses TRUNCATE; SQLite uses DELETE.
        # Both operations and the subsequent insert run in one transaction.

        with engine.begin() as conn:

            if engine.dialect.name == "sqlite":

                conn.execute(
                    text(
                        "DELETE FROM stg_claims_territory_summary"
                    )
                )

            else:

                conn.execute(
                    text(
                        "TRUNCATE TABLE stg_claims_territory_summary"
                    )
                )

            if not summary_df.empty:

                summary_df.to_sql(
                    "stg_claims_territory_summary",
                    con=conn,
                    if_exists="append",
                    index=False
                )

        logger.info(
            "Database summary loaded successfully. Rows inserted: %s",
            len(summary_df)
        )


        #<< SECTION I: RECONCILIATION AND PERFORMANCE REPORT >>


        # Verify that every source record is either valid or quarantined.

        reconciliation_balanced = (
            total_source_rows
            == total_valid_rows + total_quarantined_rows
        )

        summary_claim_count = sum(
            record["claim_count"]
            for record in summary_records
        )

        summary_balanced = (
            summary_claim_count == total_valid_rows
        )

        if reconciliation_balanced and summary_balanced:

            logger.info(
                "Status: BALANCED | Total: %s | Valid: %s | Quarantined: %s",
                total_source_rows,
                total_valid_rows,
                total_quarantined_rows
            )

        else:

            logger.error(
                "Status: UNBALANCED | Total: %s | Valid: %s | Quarantined: %s",
                total_source_rows,
                total_valid_rows,
                total_quarantined_rows
            )

            raise RuntimeError(
                "Claims reconciliation failed."
            )


        # Report execution time and peak traced memory consumption.

        elapsed_time = time.perf_counter() - start_time

        peak_memory_mb = (
            tracemalloc.get_traced_memory()[1]
            / (1024 * 1024)
        )

        tracemalloc.stop()

        logger.info(
            "Execution Time: %.2f seconds",
            elapsed_time
        )

        logger.info(
            "Peak Memory Usage: %.2f MB",
            peak_memory_mb
        )

        logger.info("Claims processing pipeline completed successfully.")


    except Exception:

        logger.exception(
            "Claims processing pipeline failed."
        )

        raise

    finally:

        # Ensure memory monitoring is stopped even if processing fails.

        if tracemalloc.is_tracing():
            tracemalloc.stop()


#<< SECTION J: SCRIPT EXECUTION ENTRY POINT >>


# Execute the pipeline only when this file is run directly.
# This also allows its functions to be imported into other Python modules.

if __name__ == "__main__":

    run_claims_pipeline()
