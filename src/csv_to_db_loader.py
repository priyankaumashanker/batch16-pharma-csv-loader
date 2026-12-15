
##############################################################
# Script Name: csv_to_db_loader.py
# Objective: CSV file validation, data cleansing and
#            database ingestion into PostgreSQL.
# Created By:
# Created Date: 15.12.2026
# Modified By:
# Modified Date:
# Comments: CSV-to-Database Ingestion Pipeline
##############################################################


# --------------------------------------------------
# IMPORT REQUIRED LIBRARIES
# --------------------------------------------------

import configparser
import logging
import shutil
import sys

from pathlib import Path
from datetime import datetime

import pandas as pd

from sqlalchemy import create_engine, text, bindparam
from sqlalchemy.engine import URL


# --------------------------------------------------
# PROJECT PATH
# --------------------------------------------------

# Get the main project directory
BASE_DIR = Path(__file__).resolve().parent.parent

# Configuration file location
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"

# Log directory
LOG_DIR = BASE_DIR / "logs"

# Create log directory
LOG_DIR.mkdir(parents=True, exist_ok=True)


# ==================================================
# LOGGING CONFIGURATION
# ==================================================

# Generate timestamp
timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")

# Get script name
script_name = Path(__file__).stem

# Generate dynamic log filename
LOG_FILE = LOG_DIR / f"{script_name}_{timestamp}.log"

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format="%(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout)
    ]
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# STEP LOGGING FUNCTIONS
# --------------------------------------------------

def log_step(step_number, description):

    logger.info(
        f"Step {step_number}: {description} started."
    )


def log_completed(step_number):

    logger.info(
        f"Step {step_number} completed successfully."
    )

    logger.info("")


# --------------------------------------------------
# GLOBAL VARIABLES
# --------------------------------------------------

config = None
engine = None

INCOMING_DIR = None
ARCHIVE_DIR = None
REJECTED_DIR = None

SQL_FILE = None
MIN_FILE_SIZE_KB = None


# ==================================================
# PART A: CONFIGURATION, LOGGING & DATABASE SETUP
# ==================================================


# --------------------------------------------------
# STEP 1: LOAD CONFIGURATION
# --------------------------------------------------

def load_config():

    global config
    global INCOMING_DIR
    global ARCHIVE_DIR
    global REJECTED_DIR
    global SQL_FILE
    global MIN_FILE_SIZE_KB

    log_step(1, "Reading configuration file")

    # Read settings.ini
    config = configparser.ConfigParser()

    if not config.read(CONFIG_FILE):
        raise FileNotFoundError(
            f"Configuration file not found: {CONFIG_FILE}"
        )

    # Read folder paths
    paths = config["paths"]

    INCOMING_DIR = BASE_DIR / paths["incoming_dir"]
    ARCHIVE_DIR = BASE_DIR / paths["archive_dir"]
    REJECTED_DIR = BASE_DIR / paths["rejected_dir"]

    SQL_FILE = BASE_DIR / paths["sql_init_file"]

    # Read minimum file size
    MIN_FILE_SIZE_KB = config.getfloat(
        "validation",
        "min_file_size_kb"
    )

    log_completed(1)


# --------------------------------------------------
# STEP 2: CREATE REQUIRED DIRECTORIES
# --------------------------------------------------

def create_directories():

    log_step(2, "Creating required directories")

    for folder in [
        INCOMING_DIR,
        ARCHIVE_DIR,
        REJECTED_DIR,
        LOG_DIR
    ]:

        folder.mkdir(
            parents=True,
            exist_ok=True
        )

    log_completed(2)


# --------------------------------------------------
# STEP 3: DATABASE CONNECTION
# --------------------------------------------------

def connect_database():

    global engine

    log_step(3, "Connecting to PostgreSQL")

    # Read database credentials
    db = config["database"]

    # Create database URL
    db_url = URL.create(

        drivername="postgresql+psycopg2",

        username=db["user"],

        password=db["password"],

        host=db["host"],

        port=int(db["port"]),

        database=db["dbname"]

    )

    # Create SQLAlchemy engine
    engine = create_engine(db_url)

    # Test database connection
    with engine.connect() as conn:

        conn.execute(text("SELECT 1"))

    logger.info(
        f"Connected to database: {db['dbname']}"
    )

    log_completed(3)


# --------------------------------------------------
# STEP 4: INITIALIZE DATABASE TABLES
# --------------------------------------------------

def initialize_database():

    log_step(4, "Initializing database tables")

    # Check SQL file availability
    if not SQL_FILE.exists():

        raise FileNotFoundError(
            f"SQL file not found: {SQL_FILE}"
        )

    # Read SQL script
    sql_script = SQL_FILE.read_text(
        encoding="utf-8"
    )

    # Execute SQL inside transaction
    with engine.begin() as conn:

        conn.exec_driver_sql(sql_script)

        # Verify table creation
        result = conn.execute(text("""
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'public'
            AND table_name IN (
                'pharma_clean_orders',
                'csv_load_audit'
            )
            ORDER BY table_name
        """))

        for row in result:
            logger.info(f"Table available: {row[0]}")

    log_completed(4)


# ==================================================
# PART B: CSV FILE VALIDATION
# ==================================================


# --------------------------------------------------
# REQUIRED CSV COLUMNS
# --------------------------------------------------

REQUIRED_COLUMNS = [

    "order_id",
    "hcp_name",
    "territory",
    "drug_code",
    "vials_qty",
    "unit_price",
    "rebate_pct",
    "order_date",
    "status"

]


# --------------------------------------------------
# AUDIT RECORD FUNCTION
# --------------------------------------------------

def insert_audit(
    conn,
    file_name,
    file_size,
    status,
    rows_read,
    rows_loaded,
    remarks
):

    # Insert processing details into audit table

    conn.execute(

        text("""
            INSERT INTO csv_load_audit
            (
                file_name,
                file_size_kb,
                status,
                rows_read,
                rows_loaded,
                remarks
            )
            VALUES
            (
                :file_name,
                :file_size,
                :status,
                :rows_read,
                :rows_loaded,
                :remarks
            )
        """),

        {
            "file_name": file_name,
            "file_size": file_size,
            "status": status,
            "rows_read": rows_read,
            "rows_loaded": rows_loaded,
            "remarks": remarks
        }

    )


# --------------------------------------------------
# REJECT INVALID FILE
# --------------------------------------------------

def reject_file(
    file_path,
    file_size,
    remarks
):

    # Insert rejection details
    with engine.begin() as conn:

        insert_audit(
            conn,
            file_path.name,
            file_size,
            "REJECTED",
            0,
            0,
            remarks
        )

    # Move file to rejected folder
    shutil.move(
        str(file_path),
        str(REJECTED_DIR / file_path.name)
    )

    logger.warning(
        f"{file_path.name} rejected: {remarks}"
    )


# --------------------------------------------------
# STEP 6: VALIDATE CSV FILE
# --------------------------------------------------

def validate_file(file_path):

    # Calculate file size in KB
    file_size = round(
        file_path.stat().st_size / 1024.0,
        2
    )

    # FILE SIZE VALIDATION

    if file_size < MIN_FILE_SIZE_KB:

        reject_file(
            file_path,
            file_size,
            "File size below minimum KB threshold"
        )

        return False, file_size

    # SCHEMA VALIDATION

    try:

        # Read only CSV headers
        header = pd.read_csv(
            file_path,
            nrows=0
        )

        # Identify missing columns
        missing_columns = [

            col for col in REQUIRED_COLUMNS

            if col not in header.columns

        ]

        # Reject incomplete schema
        if missing_columns:

            reject_file(
                file_path,
                file_size,
                f"Missing columns: {missing_columns}"
            )

            return False, file_size

    except Exception as error:

        reject_file(
            file_path,
            file_size,
            f"Invalid CSV file: {error}"
        )

        return False, file_size

    logger.info(
        f"{file_path.name} passed size and schema validation."
    )

    return True, file_size


# ==================================================
# PART C: DATA CLEANSING & TRANSFORMATION
# ==================================================


# --------------------------------------------------
# STEP 8: CLEAN CSV DATA
# --------------------------------------------------

def clean_data(df):

    # Capture original row count
    rows_read = len(df)

    logger.info(
        f"Original rows read: {rows_read}"
    )


    # STEP 1: STRING NORMALIZATION

    string_columns = [

        "order_id",
        "hcp_name",
        "territory",
        "drug_code",
        "status"

    ]

    # Remove spaces and convert to uppercase
    for col in string_columns:

        df[col] = (
            df[col]
            .astype("string")
            .str.strip()
            .str.upper()
        )

        # Convert empty strings into NULL
        df[col] = df[col].replace(
            "",
            pd.NA
        )


    # STEP 2: MANDATORY FIELD VALIDATION

    before = len(df)

    # Remove records with missing order_id or drug_code
    df = df.dropna(
        subset=["order_id", "drug_code"]
    )

    dropped_rows = before - len(df)

    logger.info(
        f"Mandatory field records dropped: {dropped_rows}"
    )


    # STEP 3: DATA TYPE CONVERSION

    # Convert vials quantity into integer
    df["vials_qty"] = pd.to_numeric(
        df["vials_qty"],
        errors="raise"
    ).astype("int64")

    # Convert unit price into float
    df["unit_price"] = pd.to_numeric(
        df["unit_price"],
        errors="raise"
    ).astype(float)

    # Convert rebate into float
    # Replace missing rebate values with 0.00
    df["rebate_pct"] = pd.to_numeric(
        df["rebate_pct"],
        errors="coerce"
    ).fillna(0.00).astype(float)


    # STEP 4: MIXED DATE FORMAT PARSING

    df["order_date"] = pd.to_datetime(
        df["order_date"],
        format="mixed",
        dayfirst=True,
        errors="raise"
    ).dt.date


    # STEP 5: REMOVE DUPLICATE ORDERS

    before = len(df)

    # Keep the last occurrence of duplicate order_id
    df = df.drop_duplicates(
        subset=["order_id"],
        keep="last"
    )

    duplicate_rows = before - len(df)

    logger.info(
        f"Duplicate records removed: {duplicate_rows}"
    )


    # STEP 6: CALCULATE NET AMOUNT

    # Net amount = Quantity x Unit Price x (1 - Rebate / 100)

    df["net_amount"] = (
        df["vials_qty"]
        * df["unit_price"]
        * (1 - df["rebate_pct"] / 100.0)
    ).round(2)


    # STEP 7: RENAME STATUS COLUMN

    df = df.rename(
        columns={
            "status": "order_status"
        }
    )

    logger.info(
        "Data cleansing and transformation completed."
    )

    return df, rows_read


# ==================================================
# PART D: DATABASE INGESTION, AUDIT & ARCHIVING
# ==================================================


# --------------------------------------------------
# STEP 10: LOAD CLEAN DATA INTO POSTGRESQL
# --------------------------------------------------

def load_to_database(
    df,
    file_path,
    file_size,
    rows_read
):

    # Get final number of cleaned records
    rows_loaded = len(df)

    # Start database transaction
    with engine.begin() as conn:

        # Delete existing matching order IDs
        # This prevents duplicate primary key errors
        # when the script runs again

        if not df.empty:

            delete_query = text("""
                DELETE FROM pharma_clean_orders
                WHERE order_id IN :ids
            """).bindparams(
                bindparam(
                    "ids",
                    expanding=True
                )
            )

            conn.execute(
                delete_query,
                {
                    "ids": df["order_id"].tolist()
                }
            )

            # Insert cleaned records into PostgreSQL
            df.to_sql(
                name="pharma_clean_orders",
                con=conn,
                if_exists="append",
                index=False
            )

        # Insert audit record in the same transaction
        insert_audit(
            conn,
            file_path.name,
            file_size,
            "SUCCESS",
            rows_read,
            rows_loaded,
            "Loaded successfully after cleansing and deduplication"
        )

    logger.info(
        f"Successfully loaded {rows_loaded} records."
    )


# --------------------------------------------------
# STEP 11: ARCHIVE PROCESSED FILE
# --------------------------------------------------

def archive_file(file_path):

    # Move processed CSV to archive folder
    shutil.move(
        str(file_path),
        str(ARCHIVE_DIR / file_path.name)
    )

    logger.info(
        f"File archived successfully: {file_path.name}"
    )


# ==================================================
# MAIN EXECUTION PIPELINE
# ==================================================

def main():

    start_time = datetime.now()

    logger.info("Log File:")
    logger.info(
        f"{script_name}.py started at "
        f"{start_time.strftime('%d/%m/%Y %H:%M:%S')}"
    )

    logger.info("")


    # PART A: CONFIGURATION

    load_config()

    create_directories()

    connect_database()

    initialize_database()


    # PART B: SCAN INCOMING CSV FILES

    log_step(5, "Scanning incoming CSV files")

    csv_files = sorted(
        INCOMING_DIR.glob("*.csv")
    )

    logger.info(
        f"Total CSV files found: {len(csv_files)}"
    )

    log_completed(5)


    # PROCESS EACH CSV FILE

    for file_path in csv_files:

        logger.info(
            f"Processing file: {file_path.name}"
        )

        try:

            # PART B: VALIDATION

            log_step(
                6,
                f"Validating {file_path.name}"
            )

            valid, file_size = validate_file(
                file_path
            )

            if not valid:

                logger.info(
                    f"Validation completed with rejection: {file_path.name}"
                )

                logger.info("")

                continue

            log_completed(6)


            # PART C: READ CSV

            log_step(7, "Reading CSV file")

            df = pd.read_csv(file_path)

            logger.info(
                f"Rows read: {len(df)}"
            )

            log_completed(7)


            # PART C: DATA CLEANSING

            log_step(8, "Cleaning and transforming CSV data")

            clean_df, rows_read = clean_data(df)

            log_completed(8)


            # PART C: NET AMOUNT CALCULATION

            log_step(9, "Calculating net amount")

            logger.info(
                "Net amount calculation completed."
            )

            log_completed(9)


            # PART D: DATABASE INGESTION AND AUDIT

            log_step(10, "Loading records into PostgreSQL")

            load_to_database(
                clean_df,
                file_path,
                file_size,
                rows_read
            )

            log_completed(10)


            # PART D: ARCHIVING

            log_step(11, "Archiving processed CSV")

            archive_file(file_path)

            log_completed(11)


        except Exception as error:

            logger.exception(
                f"Processing failed for {file_path.name}"
            )

            # Reject file if processing fails
            try:

                if file_path.exists():

                    file_size = round(
                        file_path.stat().st_size / 1024.0,
                        2
                    )

                    reject_file(
                        file_path,
                        file_size,
                        f"Processing failed: {error}"
                    )

            except Exception:

                logger.exception(
                    "Failed to reject or audit file"
                )


    # SCRIPT COMPLETION

    end_time = datetime.now()

    logger.info(
        f"{script_name}.py completed at "
        f"{end_time.strftime('%d/%m/%Y %H:%M:%S')}"
    )


# ==================================================
# SCRIPT EXECUTION
# ==================================================

if __name__ == "__main__":

    try:

        logger.info("CSV ingestion pipeline started.")
        logger.info("")

        main()

    except Exception:

        logger.exception(
            "Pipeline initialization failed."
        )

        sys.exit(1)

    finally:

        if engine is not None:
            engine.dispose()
