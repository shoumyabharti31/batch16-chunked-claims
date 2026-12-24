
#########################################################################
#
# Script name: generate_sample_claims.py
#
# Objective:
# Generate a mock pharmaceutical wholesaler claims dataset containing
# 250,000 records for testing the chunked claims processing pipeline.
# The dataset includes valid records and intentional data-quality
# anomalies for downstream validation and quarantine testing.
#
# Created By: Shoumya Bharti
# Created Date: 24/12/2026
# Modified Date: 24/12/2026
#
# Comment:
# Generates sample claims using Python's native csv module and a fixed
# random seed. Records are written directly to the CSV file to avoid
# storing the entire dataset in memory.
#
# Input:
#   No external input files required.
#
# Output:
#   data/incoming/wholesaler_claims_250k.csv
#
# How to run:
#   1. Open the project root directory in the terminal.
#   2. Ensure Python 3.10 or later is installed.
#   3. Run:
#          python src/generate_sample_claims.py
#   4. The output CSV will be generated automatically.
#   5. Run the main processor afterward:
#          python src/chunked_claims_processor.py
#
# Dependencies:
#   Python standard libraries: csv, random, pathlib, datetime, logging.
#
# Notes:
#   The generated anomalies are intentional and support testing of
#   territory normalization, quantity validation and rebate handling.
#   A fixed random seed ensures reproducible sample data.
#
#########################################################################


#########################################################################
#
# PSEUDOCODE:
#
# Step 1: Import libraries and configure the random seed.
# Step 2: Define project paths, drug codes, territories and price ranges.
# Step 3: Configure the claim date range and CSV column structure.
# Step 4: Generate 250,000 claims with controlled data anomalies.
# Step 5: Write each generated record directly into the output CSV.
# Step 6: Log dataset generation details and output location.
#
#########################################################################


#<< SECTION A: INITIALIZATION AND CONFIGURATION >>


# Step 1: Import required libraries.
# These modules handle CSV writing, random sampling, file paths,
# date generation and execution logging.

import csv
import random
import logging

from pathlib import Path
from datetime import date, timedelta


# Set a fixed random seed to make dataset generation reproducible.
# Re-running the script with the same code produces the same dataset.

random.seed(42)


#<< SECTION B: OUTPUT PATH AND REFERENCE DATA >>


# Step 2: Define the project root and output CSV location.
# Resolve the path relative to this script so execution does not depend
# on the terminal's current working directory.

BASE_DIR = Path(__file__).resolve().parent.parent

OUTPUT_FILE = BASE_DIR / "data" / "incoming" / "wholesaler_claims_250k.csv"

# Create the destination directory if it does not already exist.
OUTPUT_FILE.parent.mkdir(parents=True, exist_ok=True)


# Define the total number of claims and available commercial products.

TOTAL_RECORDS = 250000

DRUG_CODES = [
    "DRG-ONC-01",
    "DRG-IMM-02",
    "DRG-CRD-03",
    "DRG-NEU-04",
    "DRG-ONC-05"
]

# Valid territories and an intentionally invalid territory value.

TERRITORIES = ["NORTH", "SOUTH", "EAST", "WEST"]

INVALID_TERRITORIES = ["UNKNOWN_ZONE"]


# Define drug-specific unit pricing ranges in USD.
# Oncology and cardiology follow the example price bands in the task.
# Immune and neurological pricing bands are sample assumptions.

PRICE_RANGES = {
    "DRG-ONC-01": (450.00, 1200.00),
    "DRG-IMM-02": (150.00, 650.00),
    "DRG-CRD-03": (45.00, 120.00),
    "DRG-NEU-04": (100.00, 500.00),
    "DRG-ONC-05": (450.00, 1200.00)
}


#<< SECTION C: CLAIM DATE AND CSV SCHEMA >>


# Step 3: Define the claim date range.
# All generated claims will receive random dates within calendar year 2026.

CLAIM_START_DATE = date(2026, 1, 1)
CLAIM_END_DATE = date(2026, 12, 31)

DATE_RANGE = (CLAIM_END_DATE - CLAIM_START_DATE).days


# Define the CSV column names in the exact order expected by
# the downstream chunked claims processor.

FIELDNAMES = [
    "claim_id",
    "drug_code",
    "territory",
    "vials_qty",
    "unit_price_usd",
    "rebate_pct",
    "claim_date"
]


#<< SECTION D: CLAIM GENERATION AND CSV WRITING >>


# Step 4: Generate 250,000 claims with controlled data anomalies.
# Open the output file in write mode and initialize csv.writer.
# The header is written once before the individual claim records.

with open(OUTPUT_FILE, mode="w", newline="", encoding="utf-8") as csv_file:

    writer = csv.writer(csv_file)

    writer.writerow(FIELDNAMES)

    for record_number in range(1, TOTAL_RECORDS + 1):

        # Generate sequential claim IDs and randomly select a drug code.

        claim_id = f"CLM-{record_number:06d}"

        drug_code = random.choice(DRUG_CODES)


        # Generate territory values with casing and whitespace variations.
        # Approximately 1% of records contain an invalid territory.

        if random.random() < 0.01:
            territory = random.choice(INVALID_TERRITORIES)
        else:
            territory = random.choice(TERRITORIES)

            if random.random() < 0.5:
                territory = territory.lower()

            if random.random() < 0.3:
                territory = f" {territory} "


        # Generate vial quantities between 1 and 20.
        # Approximately 1% contain zero or negative quantities.

        if random.random() < 0.01:
            vials_qty = random.choice([0, -1, -2])
        else:
            vials_qty = random.randint(1, 20)


        # Generate unit prices according to the selected drug's
        # configured commercial pricing range.

        min_price, max_price = PRICE_RANGES[drug_code]

        unit_price_usd = round(
            random.uniform(min_price, max_price), 2
        )


        # Generate rebate percentages.
        # Approximately 5% are blank and approximately 1% are
        # intentionally outside the permitted rebate threshold.

        if random.random() < 0.05:
            rebate_pct = ""
        elif random.random() < 0.01:
            rebate_pct = round(random.uniform(26.0, 40.0), 2)
        else:
            rebate_pct = round(random.uniform(0.0, 20.0), 2)


        # Generate a random claim date within the year 2026.

        claim_date = CLAIM_START_DATE + timedelta(
            days=random.randint(0, DATE_RANGE)
        )


        # Write each completed claim directly into the CSV file.
        # This avoids accumulating all generated records in memory.

        writer.writerow([
            claim_id,
            drug_code,
            territory,
            vials_qty,
            unit_price_usd,
            rebate_pct,
            claim_date.isoformat()
        ])


#<< SECTION E: EXECUTION COMPLETION >>


# Step 5: Configure logging and report successful dataset generation.
# Logging provides a consistent execution record instead of print()
# statements and can be extended to a file handler when required.

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logging.info("Sample claims dataset generated successfully.")
logging.info("Total records generated: %s", TOTAL_RECORDS)
logging.info("Output file: %s", OUTPUT_FILE)
logging.info("Dataset generation completed.")
