
##############################################################
# Script Name: csv_to_db_loader.py
# Objective: CSV file validation, data cleansing and
#            database ingestion into PostgreSQL.
# Created By: Priyanka U
# Created Date: 16.12.2026
# Modified By:
# Modified Date: 
# Comments: CSV-to-Database Ingestion Pipeline
##############################################################

# Pseudocode:
#  1. Read the configuration and set up logging
#  2. Create the required folders
#  3. Connect to PostgreSQL and create the tables
#  4. Find the CSV files in the incoming folder
#  5. Check each file's size and columns, rejecting invalid files
#  6. Clean the data and remove duplicates
#  7. Calculate the net amount
#  8. Load the data into PostgreSQL and record the audit
#  9. Move processed files to the archive



# IMPORT REQUIRED LIBRARIES
import configparser       # Read settings from settings.ini
import logging            # Record pipeline activities
import shutil             # Move processed files
import sys                # Handle system exit
from datetime import datetime
from pathlib import Path  # Handle file and folder paths
# Third-party libraries
import pandas as pd       # Read and clean CSV data
from sqlalchemy import bindparam, create_engine, text
from sqlalchemy.engine import URL
from sqlalchemy.exc import SQLAlchemyError


# PATHS AND CONSTANTS

# Get the main project folder
BASE_DIR = Path(__file__).resolve().parent.parent
# Define paths for configuration and logs
CONFIG_FILE = BASE_DIR / "config" / "settings.ini"
LOG_DIR = BASE_DIR / "logs"
# Get the Python script name without .py extension
SCRIPT_NAME = Path(__file__).stem
# Columns containing text that need standardisation
STRING_COLUMNS = ["order_id", "hcp_name", "territory", "drug_code", "status"]
# Columns that must be present in every CSV file
REQUIRED_COLUMNS = STRING_COLUMNS + [
    "vials_qty", "unit_price", "rebate_pct", "order_date",
]
# Final column structure expected by PostgreSQL
FINAL_COLUMNS = [
    "order_id", "hcp_name", "territory", "drug_code", "vials_qty",
    "unit_price", "rebate_pct", "net_amount", "order_date", "order_status",
]
# SQL query to store details of each processed CSV file
AUDIT_SQL = text("""
    INSERT INTO csv_load_audit
        (file_name, file_size_kb, status, rows_read, rows_loaded, remarks)
    VALUES
        (:file_name, :file_size_kb, :status, :rows_read, :rows_loaded, :remarks)
""")
# Delete existing order IDs before inserting updated records.

DELETE_SQL = text(
    "DELETE FROM pharma_clean_orders WHERE order_id IN :ids"
).bindparams(bindparam("ids", expanding=True))
# Count the inserted order IDs to verify successful loading
COUNT_SQL = text(
    "SELECT COUNT(*) FROM pharma_clean_orders WHERE order_id IN :ids"
).bindparams(bindparam("ids", expanding=True))
# Create a logger using the script name
logger = logging.getLogger(SCRIPT_NAME)
# Maintain warning and error counts throughout the execution
warning_count = 0
error_count = 0


# LOGGING

def setup_logging():
    """Create a timestamped log file and display logs in the console."""
    # Create logs folder if it does not exist
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    # Generate current timestamp for the log filename
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = LOG_DIR / f"{SCRIPT_NAME}_{timestamp}.log"
    # Configure log level, format and output locations
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%d/%m/%Y %H:%M:%S",
        handlers=[
            logging.FileHandler(log_file, encoding="utf-8"),
            logging.StreamHandler(sys.stdout),
        ],
    )
    return log_file

def current_time():
    """Return current date and time in the required format."""
    return datetime.now().strftime("%d/%m/%Y %H:%M:%S")

def log_warning(step, message):
    """Record a warning and increase the warning counter."""
    global warning_count
    warning_count += 1
    logger.warning("step_%s: %s", step, message)

def log_error(step, message):
    """Record an error and increase the error counter."""
    global error_count
    error_count += 1
    logger.error("step_%s: ERROR - %s", step, message)

def run_step(number, description, function, *args):
    """Run a pipeline step and record its execution status."""
    logger.info("step_%s: %s started.", number, description)
    # Store warning and error counts before starting the step
    warnings_before, errors_before = warning_count, error_count
    try:
        # Execute the function belonging to this step
        result = function(*args)
    except Exception as error:
        # Record the failure and stop this step
        log_error(number, f"{description} failed: {error}")
        raise
    # Identify whether the step completed with warnings or errors
    if error_count > errors_before:
        logger.info("step_%s completed with errors.", number)
    elif warning_count > warnings_before:
        logger.info("step_%s completed with warnings.", number)
    else:
        logger.info("step_%s completed successfully.", number)
    return result

# --------------------------------------------------
# PART A: CONFIGURATION AND DATABASE SETUP
# --------------------------------------------------
def load_config():
    # Read configuration values from settings.ini
    config = configparser.ConfigParser()
    # Stop execution if the configuration file is missing
    if not config.read(CONFIG_FILE):
        raise FileNotFoundError(f"Configuration file not found: {CONFIG_FILE}")
    return config

def create_directories(config):
    # Create incoming, archive and rejected folders if missing
    # Existing folders are retained
    for key in ("incoming_dir", "archive_dir", "rejected_dir"):
        (BASE_DIR / config["paths"][key]).mkdir(parents=True, exist_ok=True)

def connect_database(db):
    # Build the PostgreSQL connection URL using configuration values
    # URL.create safely handles special characters in passwords
    url = URL.create(
        drivername="postgresql+psycopg2",
        username=db["user"],
        password=db["password"],
        host=db["host"],
        port=int(db["port"]),
        database=db["dbname"],
    )
    # Create SQLAlchemy engine for database communication
    engine = create_engine(url)
    # Test whether the database connection works
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return engine

def initialize_database(engine, sql_file):
    # Read and execute the SQL script to create required tables
    # engine.begin() automatically commits if successful
    # and rolls back if an error occurs
    with engine.begin() as conn:
        conn.exec_driver_sql(sql_file.read_text(encoding="utf-8"))

def find_csv_files(incoming_dir):
    # Find all CSV files in the incoming folder
    # sorted() processes files in alphabetical order
    files = sorted(incoming_dir.glob("*.csv"))
    # Display a warning if no CSV files are available
    if not files:
        log_warning(4, f"No CSV files in {incoming_dir}. Nothing to process.")
    return files

# --------------------------------------------------
# PART B: FILE VALIDATION
# --------------------------------------------------
def write_audit(conn, file_name, size_kb, status, rows_read, rows_loaded, remarks):
    # Insert file processing details into the audit table
    # Parameterised values prevent SQL injection
    conn.execute(AUDIT_SQL, {
        "file_name": file_name,
        "file_size_kb": size_kb,
        "status": status,
        "rows_read": rows_read,
        "rows_loaded": rows_loaded,
        "remarks": remarks,
    })

def reject_file(engine, file_path, size_kb, rejected_dir, status, remarks, step):
    # Record the rejection/failure details in the audit table
    # Then move the invalid file into the rejected folder
    try:
        with engine.begin() as conn:
            write_audit(conn, file_path.name, size_kb, status, 0, 0, remarks[:500])
        shutil.move(str(file_path), str(rejected_dir / file_path.name))
        log_warning(step, f"{file_path.name} moved to rejected folder ({status}).")
    except (SQLAlchemyError, OSError) as error:
        log_error(step, f"Could not reject {file_path.name}: {error}")

def check_file_size(file_path, size_kb, min_size_kb):
    """Check whether the CSV file meets the minimum size requirement."""
    # Reject files smaller than the configured minimum size
    if size_kb < min_size_kb:
        log_warning(5, f"{file_path.name} is {size_kb} KB, minimum is {min_size_kb} KB.")
        return "File size below minimum KB threshold"
    # None means the file passed this validation
    return None

def check_columns(file_path):
    """Check whether all mandatory columns exist in the CSV."""
    try:
        # Read only the header row instead of the complete CSV
        header = pd.read_csv(file_path, nrows=0)
    except (pd.errors.ParserError, pd.errors.EmptyDataError, UnicodeDecodeError):
        log_warning(5, f"{file_path.name} is not a valid CSV file.")
        return "Invalid CSV file"
    # Standardise column names before comparing them
    present = {column.strip().lower() for column in header.columns}
    # Identify mandatory columns that are missing
    missing = [column for column in REQUIRED_COLUMNS if column not in present]
    if missing:
        reason = f"Missing columns: {', '.join(missing)}"
        log_warning(5, f"{file_path.name} - {reason}")
        return reason
    return None

# --------------------------------------------------
# PART C: CLEANSING AND TRANSFORMATION
# --------------------------------------------------
def read_csv_file(file_path):
    # Read every CSV value as a string initially
    # This allows controlled conversion in later steps
    df = pd.read_csv(file_path, dtype=str)
    # Remove spaces and standardise column names
    df.columns = df.columns.str.strip().str.lower()
    # Record the number of rows read
    logger.info("Rows read from %s: %d", file_path.name, len(df))
    if df.empty:
        log_warning(6, f"{file_path.name} has no data rows.")
    return df

def normalize_text(df):
    # Remove leading/trailing spaces and convert text to uppercase
    # Convert empty strings into missing values (NA)
    for column in STRING_COLUMNS:
        df[column] = (
            df[column].astype("string").str.strip().str.upper().replace("", pd.NA)
        )
    return df

def drop_missing_rows(df):
    # Remove records without order_id or drug_code
    # These two fields are mandatory for identifying an order
    before = len(df)
    df = df.dropna(subset=["order_id", "drug_code"]).copy()
    # Log how many rows were removed
    if before > len(df):
        log_warning(6, f"{before - len(df)} row(s) dropped: missing order_id or drug_code.")
    return df

def convert_types(df):
    # Convert rebate percentage into a numeric value
    # Invalid or blank rebate values are replaced with zero
    rebate = pd.to_numeric(df["rebate_pct"], errors="coerce")
    if rebate.isna().any():
        log_warning(6, f"{rebate.isna().sum()} blank or invalid rebate_pct value(s) set to 0.")
    df["rebate_pct"] = rebate.fillna(0.0).astype(float)
    # Convert quantity into integer
    # Invalid quantity values cause the file to fail
    df["vials_qty"] = pd.to_numeric(df["vials_qty"]).astype("int64")
    # Convert unit price into decimal number
    df["unit_price"] = pd.to_numeric(df["unit_price"]).astype(float)
    # Check for missing unit prices
    if df["unit_price"].isna().any():
        log_warning(6, f"{df['unit_price'].isna().sum()} row(s) have a blank unit_price.")
    return df

def parse_dates(column):
    """Convert date values into Python date format."""
    dates = column.astype("string").str.strip()
    # Identify dates in YYYY-MM-DD format
    is_iso = dates.str.match(r"^\d{4}-\d{2}-\d{2}$", na=False)
    # Create an empty date series
    parsed = pd.Series(pd.NaT, index=column.index, dtype="datetime64[ns]")
    # Parse ISO format dates
    parsed[is_iso] = pd.to_datetime(dates[is_iso], format="%Y-%m-%d")
    # Parse other supported formats, such as DD/MM/YYYY
    parsed[~is_iso] = pd.to_datetime(dates[~is_iso], format="mixed", dayfirst=True)
    # Return date without time information
    return parsed.dt.date

def convert_dates(df):
    # Convert order_date into a standard date format
    df["order_date"] = parse_dates(df["order_date"])
    # Log records with missing or invalid dates
    if df["order_date"].isna().any():
        log_warning(6, f"{df['order_date'].isna().sum()} row(s) have a blank order_date.")
    return df

def remove_duplicates(df):
    # Remove duplicate order IDs
    # Keep the last occurrence of each order ID
    before = len(df)
    df = df.drop_duplicates(subset=["order_id"], keep="last").copy()
    if before > len(df):
        log_warning(6, f"{before - len(df)} duplicate row(s) removed.")
    return df

def calculate_net_amount(df):
    # Calculate final amount after applying the rebate
    # Formula: Quantity x Unit Price x (1 - Rebate / 100)
    df["net_amount"] = (
        df["vials_qty"] * df["unit_price"] * (1 - df["rebate_pct"] / 100.0)
    ).round(2)
    # Rename status column to match the database column name
    df = df.rename(columns={"status": "order_status"})
    # Return only the required columns in the correct order
    return df[FINAL_COLUMNS]

# --------------------------------------------------
# PART D: LOAD, VALIDATE AND ARCHIVE
# --------------------------------------------------
def load_to_database(engine, df, file_name, size_kb, rows_read):
    # Perform deletion, insertion and audit logging
    # within one transaction
    with engine.begin() as conn:
        if df.empty:
            # Skip insertion if no valid records remain
            log_warning(8, f"No valid rows to load from {file_name}.")
        else:
            # Delete existing matching order IDs
            # This supports safe reprocessing of files
            conn.execute(DELETE_SQL, {"ids": df["order_id"].tolist()})
            # Insert cleaned records into PostgreSQL
            df.to_sql(
                "pharma_clean_orders", con=conn, if_exists="append", index=False
            )
        # Record file processing details in the audit table
        write_audit(
            conn, file_name, size_kb, "SUCCESS", rows_read, len(df),
            "Loaded successfully after cleansing and deduplication",
        )
    logger.info("Loaded %d rows into pharma_clean_orders from %s", len(df), file_name)

def validate_load(engine, df):
    # Skip validation if there are no records to load
    if df.empty:
        return
    try:
        # Count the inserted order IDs in PostgreSQL
        with engine.connect() as conn:
            found = conn.execute(COUNT_SQL, {"ids": df["order_id"].tolist()}).scalar()
    except SQLAlchemyError as error:
        log_warning(8, f"Could not validate the load: {error}")
        return
    # Compare actual database count with expected row count
    if found != len(df):
        log_warning(8, f"Row count mismatch: expected {len(df)}, found {found}.")

def archive_file(file_path, archive_dir):
    # Move successfully processed CSV into archive folder
    try:
        shutil.move(str(file_path), str(archive_dir / file_path.name))
        logger.info("Archived %s", file_path.name)
    except OSError as error:
        # Data is already loaded; only the file movement failed
        log_warning(9, f"Data loaded, but {file_path.name} was not archived: {error}")

# --------------------------------------------------
# PIPELINE STEPS
# --------------------------------------------------
def read_settings():
    """Step 1: Read configuration and initialise logging."""
    logger.info("Logging set up. Log folder: %s", LOG_DIR)
    return load_config()

def prepare_database(db, sql_file):
    """Step 3: Connect to PostgreSQL and create tables."""
    engine = connect_database(db)
    # Create the required database tables
    initialize_database(engine, sql_file)
    return engine

def for_each_file(step, batch, engine, rejected_dir, action):
    """Apply the same processing step to every CSV file."""
    if not batch:
        log_warning(step, "No files to process in this step.")
    # Store files that successfully complete the current step
    passed = []
    for item in batch:
        name = item["path"].name
        try:
            # Execute the function passed for the current step
            if action(item):
                passed.append(item)
        except Exception as error:
            # Log the file-specific failure
            log_error(step, f"{name} - {type(error).__name__}: {error}")
            # Move the failed file to rejected folder
            reject_file(
                engine, item["path"], item["size_kb"], rejected_dir,
                "FAILED", f"Processing failed: {error}", step
            )
    # Return only files that passed the current step
    return passed

def validate_file(item, engine, min_size_kb, rejected_dir):
    """Step 5: Validate file size and required columns."""
    path = item["path"]
    # Calculate file size in KB
    item["size_kb"] = round(path.stat().st_size / 1024.0, 2)
    logger.info(
        "File size of %s: %.2f KB (minimum required: %.2f KB)",
        path.name, item["size_kb"], min_size_kb
    )
    # Check file size first, then check mandatory columns
    reason = (
        check_file_size(path, item["size_kb"], min_size_kb)
        or check_columns(path)
    )
    if reason:
        # Record rejection and move invalid file
        reject_file(
            engine, path, item["size_kb"], rejected_dir,
            "REJECTED", reason, 5
        )
    return reason is None

def clean_file(item):
    """Step 6: Clean and transform CSV data."""
    # Read the CSV and store the original row count
    df = read_csv_file(item["path"])
    item["rows_read"] = len(df)
    # Perform cleaning in sequence:
    # 1. Standardise text
    # 2. Remove rows missing mandatory fields
    # 3. Convert numeric values
    # 4. Convert dates
    # 5. Remove duplicate orders
    df = drop_missing_rows(normalize_text(df))
    item["df"] = remove_duplicates(convert_dates(convert_types(df)))
    return True

def calculate_file(item):
    """Step 7: Calculate net amount for every order."""
    item["df"] = calculate_net_amount(item["df"])
    return True

def load_file(item, engine):
    """Step 8: Insert cleaned data and record audit."""
    # Load records and save audit information
    load_to_database(
        engine, item["df"], item["path"].name,
        item["size_kb"], item["rows_read"]
    )
    # Verify that the expected records exist in PostgreSQL
    validate_load(engine, item["df"])
    return True

def archive_processed(item, archive_dir):
    """Step 9: Move successfully processed file to archive."""
    archive_file(item["path"], archive_dir)
    return True

# --------------------------------------------------
# MAIN FUNCTION
# --------------------------------------------------
def main():
    # Set up logging before starting pipeline execution
    log_file = setup_logging()
    # Record log filename and pipeline start time
    logger.info("Log file: %s", log_file.name)
    logger.info("%s.py started at %s", SCRIPT_NAME, current_time())
    engine = None
    try:
        # STEP 1: Read configuration settings
        config = run_step(
            1, "Reading the configuration and setting up logging", read_settings
        )
        # STEP 2: Create incoming, archive and rejected folders
        run_step(2, "Creating the required folders", create_directories, config)
        # Get folder paths from settings.ini
        paths = config["paths"]
        incoming_dir = BASE_DIR / paths["incoming_dir"]
        archive_dir = BASE_DIR / paths["archive_dir"]
        rejected_dir = BASE_DIR / paths["rejected_dir"]
        # Get SQL initialisation file path
        sql_file = BASE_DIR / paths["sql_init_file"]
        # Get minimum allowed CSV file size
        min_size_kb = config.getfloat("validation", "min_file_size_kb")
        # STEP 3: Connect to PostgreSQL and create tables
        engine = run_step(
            3, "Connecting to PostgreSQL and creating the tables",
            prepare_database, config["database"], sql_file,
        )
        # STEP 4: Find CSV files in incoming folder
        files = run_step(4, "Finding the CSV files", find_csv_files, incoming_dir)
        # Store each file's path and initial size
        # Additional processing results are added to these dictionaries
        batch = [{"path": path, "size_kb": 0} for path in files]
        # STEP 5: Validate file size and required columns
        # Invalid files are rejected
        batch = run_step(
            5, "Checking file size and columns", for_each_file,
            5, batch, engine, rejected_dir,
            lambda item: validate_file(item, engine, min_size_kb, rejected_dir),
        )
        # STEP 6: Clean data and remove duplicates
        batch = run_step(
            6, "Cleaning the data and removing duplicates", for_each_file,
            6, batch, engine, rejected_dir, clean_file,
        )
        # STEP 7: Calculate net amount
        batch = run_step(
            7, "Calculating the net amount", for_each_file,
            7, batch, engine, rejected_dir, calculate_file,
        )
        # STEP 8: Load records into PostgreSQL
        # Record audit details and verify inserted records
        batch = run_step(
            8, "Loading the data and recording the audit", for_each_file,
            8, batch, engine, rejected_dir,
            lambda item: load_file(item, engine),
        )
        # STEP 9: Archive successfully processed files
        run_step(
            9, "Moving processed files to the archive", for_each_file,
            9, batch, engine, rejected_dir,
            lambda item: archive_processed(item, archive_dir),
        )
        # Display total warnings and errors after processing
        logger.info(
            "Total warnings: %d, total errors: %d", warning_count, error_count
        )
        # Record pipeline completion time
        logger.info("%s.py completed at %s", SCRIPT_NAME, current_time())
    except Exception:
        # Log unexpected errors and stop pipeline execution
        logger.exception("Pipeline stopped.")
        # Exit with error status
        sys.exit(1)
    finally:
        # Close database connections and release resources
        if engine is not None:
            engine.dispose()

# Execute main() only when this script is run directly
if __name__ == "__main__":
    main()