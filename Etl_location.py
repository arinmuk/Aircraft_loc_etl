import datetime
import logging
import pandas as pd
import pymssql
from sqlalchemy import create_engine

# ==========================================
# 1. CONFIGURATION & LOGGING SETUP
# ==========================================
SERVER = "P17G2"
DATABASE = "AIRCRAFT_LOCATION"
USERNAME = "arindam"  # Replace with your SQL Server username
PASSWORD = "Airbusa350xwb"  # Replace with your SQL Server password

# List your Excel files here (use .csv if reading CSV files)
EXCEL_FILES = ["Master_Airport_Mat.xlsx", "MASTER_BOXES.xlsx", "MASTER_RACKS_CUPBOARDS.xlsx","MASTER_Special.xlsx"]

# Configure logging to write to both console and a log file
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("etl_sync.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)

# ==========================================
# 2. EXTRACT & NORMALIZE DATA
# ==========================================
COLUMN_MAPPING = {
    "AircraftModel": "Aircraft_Model",
    "SCALE": "Scale",
    "DESCRIPTION": "Description",
    "Quantity": "Qty",
    "Storage Location": "Location",
    "MODEL#": "ModelNumber",
    "Model#": "ModelNumber",
    "Livery / Notes": "SpecialLivery",
}

TARGET_COLUMNS = [
    "Manufacturer",
    "Airline",
    "Aircraft_Model",
    "Scale",
    "Description",
    "Registration",
    "Qty",
    "Location",
    "ModelNumber",
    "SpecialLivery",
    "Source",
]

df_list = []

logging.info("Starting ETL process...")

for file in EXCEL_FILES:
    logging.info(f"Reading file: {file}")
    # Change to pd.read_csv(file) if reading CSVs directly
    df = pd.read_excel(file)

    # Strip leading/trailing spaces from column headers
    df.columns = df.columns.str.strip()

    # Rename columns to match SQL table schema
    df.rename(columns=COLUMN_MAPPING, inplace=True)

    # Drop any footer/trailing rows where Airline & Description are empty
    df.dropna(subset=["Airline", "Description"], how="all", inplace=True)

    # Ensure all target columns exist in the DataFrame
    for col in TARGET_COLUMNS:
        if col not in df.columns:
            df[col] = None

    df = df[TARGET_COLUMNS]

    # Clean whitespace and standardize 'N/A' or 'NONE' strings to actual nulls
    for col in df.select_dtypes(include=["object"]).columns:
        df[col] = df[col].astype(str).str.strip()
        df[col] = df[col].replace(
            {"nan": None, "None": None, "N/A": None, "NONE": None, "": None}
        )

    # Ensure Qty is a valid integer
    df["Qty"] = pd.to_numeric(df["Qty"], errors="coerce").fillna(0).astype(int)

    df_list.append(df)

master_df = pd.concat(df_list, ignore_index=True)

# ==========================================
# 3. DEDUPLICATE SOURCE DATA
# ==========================================
BUSINESS_KEYS = [
    "Manufacturer",
    "Airline",
    "Aircraft_Model",
    "Scale",
    "Description",
    "Registration",
    "Location",
    "Source",
]

raw_count = len(master_df)
master_df = master_df.groupby(BUSINESS_KEYS, dropna=False, as_index=False).agg(
    {"Qty": "sum", "ModelNumber": "first", "SpecialLivery": "first"}
)
dedup_count = len(master_df)

if raw_count != dedup_count:
    logging.info(
        f"Consolidated {raw_count - dedup_count} duplicate rows within input files."
    )

master_df["LastUpdated"] = datetime.datetime.now()
logging.info(f"Total unique rows staged for sync: {dedup_count}")

# ==========================================
# 4. LOAD TO STAGING & MERGE WITH AUDIT LOG
# ==========================================
conn_str = f"mssql+pymssql://{USERNAME}:{PASSWORD}@{SERVER}/{DATABASE}"
engine = create_engine(conn_str)

master_df.to_sql(
    name="STAGING_MASTER_INVENTORY",
    con=engine,
    schema="dbo",
    if_exists="replace",
    index=False,
)

# Use OUTPUT $action to capture every INSERT, UPDATE, and DELETE
merge_sql = """
DECLARE @AuditLog TABLE (
    ActionType VARCHAR(10),
    Description VARCHAR(255),
    Registration VARCHAR(100),
    Location VARCHAR(100),
    OldQty INT,
    NewQty INT
);

MERGE INTO [dbo].[MASTER_INVENTORY] AS Target
USING [dbo].[STAGING_MASTER_INVENTORY] AS Source
ON (
    ISNULL(Target.[Manufacturer], '') = ISNULL(Source.[Manufacturer], '') AND
    ISNULL(Target.[Airline], '') = ISNULL(Source.[Airline], '') AND
    ISNULL(Target.[Aircraft_Model], '') = ISNULL(Source.[Aircraft_Model], '') AND
    ISNULL(Target.[Scale], '') = ISNULL(Source.[Scale], '') AND
    ISNULL(Target.[Description], '') = ISNULL(Source.[Description], '') AND
    ISNULL(Target.[Registration], '') = ISNULL(Source.[Registration], '') AND
    ISNULL(Target.[Location], '') = ISNULL(Source.[Location], '') AND
    ISNULL(Target.[Source], '') = ISNULL(Source.[Source], '')
)

-- 1. UPDATE existing rows if Qty, ModelNumber, or SpecialLivery changed
WHEN MATCHED AND (
    ISNULL(Target.[Qty], 0) <> ISNULL(Source.[Qty], 0) OR
    ISNULL(Target.[ModelNumber], '') <> ISNULL(Source.[ModelNumber], '') OR
    ISNULL(Target.[SpecialLivery], '') <> ISNULL(Source.[SpecialLivery], '')
) THEN
    UPDATE SET 
        Target.[Qty] = Source.[Qty],
        Target.[ModelNumber] = Source.[ModelNumber],
        Target.[SpecialLivery] = Source.[SpecialLivery],
        Target.[LastUpdated] = GETDATE()

-- 2. INSERT new rows
WHEN NOT MATCHED BY TARGET THEN
    INSERT (
        [Manufacturer], [Airline], [Aircraft_Model], [Scale], 
        [Description], [Registration], [Qty], [Location], 
        [ModelNumber], [SpecialLivery], [Source], [LastUpdated]
    )
    VALUES (
        Source.[Manufacturer], Source.[Airline], Source.[Aircraft_Model], Source.[Scale], 
        Source.[Description], Source.[Registration], Source.[Qty], Source.[Location], 
        Source.[ModelNumber], Source.[SpecialLivery], Source.[Source], GETDATE()
    )

-- 3. DELETE missing rows
WHEN NOT MATCHED BY SOURCE THEN
    DELETE

-- Capture details of all changes
OUTPUT 
    $action AS ActionType,
    COALESCE(inserted.[Description], deleted.[Description]) AS Description,
    COALESCE(inserted.[Registration], deleted.[Registration]) AS Registration,
    COALESCE(inserted.[Location], deleted.[Location]) AS Location,
    deleted.[Qty] AS OldQty,
    inserted.[Qty] AS NewQty
INTO @AuditLog;

-- Clean up staging table
DROP TABLE [dbo].[STAGING_MASTER_INVENTORY];

-- Return the audit log rows to Python
SELECT ActionType, Description, Registration, Location, OldQty, NewQty 
FROM @AuditLog
ORDER BY ActionType, Location, Description;
"""

with pymssql.connect(
    server=SERVER, user=USERNAME, password=PASSWORD, database=DATABASE
) as conn:
    with conn.cursor(as_dict=True) as cursor:
        cursor.execute(merge_sql)
        changes = cursor.fetchall()
        conn.commit()

# ==========================================
# 5. PARSE & WRITE AUDIT SUMMARY
# ==========================================
inserted_rows = [r for r in changes if r["ActionType"] == "INSERT"]
updated_rows = [r for r in changes if r["ActionType"] == "UPDATE"]
deleted_rows = [r for r in changes if r["ActionType"] == "DELETE"]

logging.info("=" * 45)
logging.info("ETL SYNC SUMMARY")
logging.info(f"  Inserted : {len(inserted_rows)} records")
logging.info(f"  Updated  : {len(updated_rows)} records")
logging.info(f"  Deleted  : {len(deleted_rows)} records")
logging.info("=" * 45)

# Log itemized changes for full traceability
for r in inserted_rows:
    logging.info(
        f"[INSERT] {r['Description']} (Reg: {r['Registration']}) | Loc: {r['Location']} | Qty: {r['NewQty']}"
    )

for r in updated_rows:
    logging.info(
        f"[UPDATE] {r['Description']} (Reg: {r['Registration']}) | Loc: {r['Location']} | Qty: {r['OldQty']} -> {r['NewQty']}"
    )

for r in deleted_rows:
    logging.info(
        f"[DELETE] {r['Description']} (Reg: {r['Registration']}) | Loc: {r['Location']} | Prev Qty: {r['OldQty']}"
    )

logging.info("ETL Sync completed successfully.")
