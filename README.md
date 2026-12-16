# Pharma CSV-to-Database Ingestion Pipeline

## 1. Project Overview

This project automates the ingestion of pharmaceutical order data from CSV files into a PostgreSQL database using Python.

It validates incoming files, cleans and transforms the data, removes duplicate records, calculates net order amounts, and loads the cleaned data into database tables.

## 2. Technologies Used

- Python
- PostgreSQL
- Pandas
- SQLAlchemy
- Git and GitHub

## 3. Project Structure

```text
batch16-pharma-csv-loader/
│
├── config/
│   ├── settings.ini
│   └── settings.example.ini
│
├── data/
│   ├── incoming/
│   ├── archive/
│   └── rejected/
│
├── logs/
├── sql/
│   └── create_order_tables.sql
│
├── src/
│   └── csv_to_db_loader.py
│
├── .gitignore
├── README.md
└── requirements.txt
```

## 4. Key Features

- CSV file size validation
- Column and schema validation
- Data cleansing and standardization
- Missing value handling
- Duplicate record removal
- Date format conversion
- Net amount calculation
- PostgreSQL database loading
- Audit logging
- File archiving and rejection handling

## 5. Database Tables

**pharma_clean_orders** – Stores cleaned pharmaceutical order records.

**csv_load_audit** – Stores file processing details, status, and row counts.

## 6. Installation and Execution

Install the required dependencies:

```bash
py -m pip install -r requirements.txt
```

Configure database credentials in:

```text
config/settings.ini
```

Run the pipeline:

```bash
py src/csv_to_db_loader.py
```

## 7. Output

- Cleaned records are stored in PostgreSQL.
- Successfully processed CSV files are moved to the archive folder.
- Invalid files are moved to the rejected folder.
- Processing details are recorded in log files and the audit table.

## 8. Version Control

Git is used for version control.

Feature branch:

```text
feature/csv-db-loader
```