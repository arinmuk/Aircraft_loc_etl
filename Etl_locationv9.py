import datetime
import decimal
import hashlib
import json
import logging
import re
import pandas as pd
import pymssql
from pymongo import DeleteOne, InsertOne, MongoClient, ReplaceOne
from sqlalchemy import create_engine
from urllib.parse import quote_plus
from config import cloudM,cloudMpassword,sqluser,sqlpass,servername
# ==========================================
# 1. CONFIGURATION & LOGGING SETUP
# ==========================================
SERVER = servername
DATABASE = "AIRCRAFT_LOCATION"
USERNAME = sqluser  # Replace with your SQL Server username
PASSWORD = sqlpass  # Replace with your SQL Server password
# List your Excel files here (use .csv if reading CSV files)
EXCEL_FILES = ["Master_Airport_Mat.xlsx", "MASTER_BOXES.xlsx", "MASTER_RACKS_CUPBOARDS.xlsx","MASTER_Special.xlsx"]

# MongoDB target. Note: MongoDB's default port is 27017; change here if needed.
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DATABASE = "Aircraft"
MONGO_COLLECTION = "MASTER_INVENTORY_LOCATION"

# Cloud MongoDB (Atlas) target. Credentials come from config.py
CLOUD_MONGO_URI = (
    f"mongodb+srv://{quote_plus(cloudM)}:{quote_plus(cloudMpassword)}"
    "@cluster0-omshy.mongodb.net/?retryWrites=true&w=majority"
)
CLOUD_MONGO_DATABASE = "Aircraft"
CLOUD_MONGO_COLLECTION = MONGO_COLLECTION  # same name as local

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

def norm_header(name):
    """Ignore capitals, spaces and the characters / _ . - when matching headers."""
    return re.sub(r"[\s/_.\-]+", "", str(name).lower())


# Other names a column may have in the Excel files
EXTRA_HEADERS = {
    "Special Livery": "SpecialLivery",
    "Special Liveries": "SpecialLivery",
    "Livery": "SpecialLivery",
    "Model No": "ModelNumber",
    "Model Number": "ModelNumber",
}

HEADER_LOOKUP = {norm_header(c): c for c in TARGET_COLUMNS}
HEADER_LOOKUP.update({norm_header(k): v for k, v in COLUMN_MAPPING.items()})
HEADER_LOOKUP.update({norm_header(k): v for k, v in EXTRA_HEADERS.items()})

# Columns where an empty cell means "same as the cell above", for example
# when Excel cells are merged. Example: FILL_DOWN_COLUMNS = ["Location"]
FILL_DOWN_COLUMNS = []

NULL_TEXT = {"", "NAN", "NONE", "N/A"}


def clean_value(value):
    """Return clean text, or None for empty cells and N/A, NONE or nan text."""
    if value is None or (not isinstance(value, str) and pd.isna(value)):
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)  # 12.0 -> 12
    text = str(value).strip()
    return None if text.upper() in NULL_TEXT else text


df_list = []

logging.info("Starting ETL process...")

for file in EXCEL_FILES:
    logging.info(f"Reading file: {file}")
    # Change to pd.read_csv(file) if reading CSVs directly
    sheets = pd.ExcelFile(file).sheet_names
    if len(sheets) > 1:
        logging.warning(f"  {file}: has {len(sheets)} sheets {sheets}; only the first is read")
    df = pd.read_excel(file)
    original_columns = list(df.columns)

    # Rename columns to match the SQL table schema
    tidy = [" ".join(str(c).split()) for c in df.columns]
    df.columns = [HEADER_LOOKUP.get(norm_header(c), c) for c in tidy]
    not_loaded = [c for c in df.columns if c not in TARGET_COLUMNS]
    if not_loaded:
        logging.warning(f"  {file}: these columns are NOT loaded: {not_loaded}")
    if df.columns.duplicated().any():
        logging.warning(
            f"  {file}: more than one column maps to the same name "
            f"({sorted(set(df.columns[df.columns.duplicated()]))}); keeping the first"
        )
        df = df.loc[:, ~df.columns.duplicated()]

    no_column = [c for c in TARGET_COLUMNS if c not in df.columns]
    if no_column:
        logging.warning(
            f"  {file}: no column found for {no_column}, they will be empty. "
            f"Columns in the file: {original_columns}"
        )

    # Ensure all target columns exist in the DataFrame
    for col in TARGET_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[TARGET_COLUMNS].copy()

    # Clean whitespace and turn empty / N/A / NONE cells into real nulls
    for col in TARGET_COLUMNS:
        if col != "Qty":
            df[col] = df[col].map(clean_value).astype(object)
    for col in FILL_DOWN_COLUMNS:
        df[col] = df[col].ffill()

    # Drop any footer/trailing rows where Airline & Description are empty
    df = df.dropna(subset=["Airline", "Description"], how="all")

    # Ensure Qty is a valid integer
    df["Qty"] = pd.to_numeric(df["Qty"], errors="coerce").fillna(0).astype(int)

    no_location = int(df["Location"].isna().sum())
    logging.info(
        f"  {file}: {len(df)} rows, {df['Location'].nunique()} distinct locations, "
        f"{no_location} rows with no location"
    )
    if no_location:
        logging.warning(
            f"  {file}: rows with no location are treated as the SAME location "
            f"and will be merged if everything else matches."
        )

    df["_file"] = file  # only used to explain merged rows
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
    "ModelNumber",
    "SpecialLivery",
    "Source",
]

raw_count = len(master_df)

# List every group of rows that is about to be merged, and where it came from
merged_rows = master_df[master_df.duplicated(BUSINESS_KEYS, keep=False)]
if not merged_rows.empty:
    merged_rows.sort_values(BUSINESS_KEYS).to_csv("merged_duplicates.csv", index=False)
    logging.warning(
        f"{len(merged_rows)} rows share the same keys and will be merged. "
        "See merged_duplicates.csv"
    )
master_df = master_df.groupby(BUSINESS_KEYS, dropna=False, as_index=False).agg(
    {"Qty": "sum"}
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
    ISNULL(Target.[ModelNumber], '') = ISNULL(Source.[ModelNumber], '') AND
    ISNULL(Target.[SpecialLivery], '') = ISNULL(Source.[SpecialLivery], '') AND
    ISNULL(Target.[Source], '') = ISNULL(Source.[Source], '')
)

-- 1. UPDATE existing rows if Qty changed
WHEN MATCHED AND ISNULL(Target.[Qty], 0) <> ISNULL(Source.[Qty], 0) THEN
    UPDATE SET 
        Target.[Qty] = Source.[Qty],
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

# ==========================================
# 6. SYNC SQL SERVER -> MONGODB
# ==========================================
def _to_mongo_value(value):
    """Convert SQL Server values to the form MongoDB will store and return."""
    if isinstance(value, decimal.Decimal):
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, datetime.datetime):
        # MongoDB keeps milliseconds only
        return value.replace(microsecond=value.microsecond // 1000 * 1000)
    if isinstance(value, datetime.date):
        return datetime.datetime(value.year, value.month, value.day)
    return value


def _make_id(row):
    """Same business keys always give the same _id, so duplicates are impossible."""
    key = ["" if row[k] is None else str(row[k]) for k in BUSINESS_KEYS]
    return hashlib.sha256(json.dumps(key).encode("utf-8")).hexdigest()


def read_sql_documents():
    """Read MASTER_INVENTORY and return {_id: document}."""
    with pymssql.connect(
        server=SERVER, user=USERNAME, password=PASSWORD, database=DATABASE
    ) as conn:
        with conn.cursor(as_dict=True) as cursor:
            cursor.execute("SELECT * FROM [dbo].[MASTER_INVENTORY]")
            rows = cursor.fetchall()

    documents = {}
    for row in rows:
        doc = {col: _to_mongo_value(val) for col, val in row.items() if col != "_id"}
        doc_id = _make_id(doc)
        if doc_id in documents:
            logging.warning(
                f"[MONGO] SQL has duplicate rows, merging quantities: {doc['Description']} | Loc: {doc['Location']}"
            )
            documents[doc_id]["Qty"] = (documents[doc_id]["Qty"] or 0) + (doc["Qty"] or 0)
        else:
            doc["_id"] = doc_id
            documents[doc_id] = doc
    return documents


def compare_data(sql_docs, mongo_docs):
    """Return (ids to insert, ids to update, ids to delete)."""
    to_insert = [i for i in sql_docs if i not in mongo_docs]
    to_update = [i for i in sql_docs if i in mongo_docs and sql_docs[i] != mongo_docs[i]]
    to_delete = [i for i in mongo_docs if i not in sql_docs]
    return to_insert, to_update, to_delete


def sync_sql_to_mongo(allow_empty_source=False):
    """Make the MongoDB collection match the SQL table, then verify and report."""
    logging.info("Starting SQL Server -> MongoDB sync...")

    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as client:
        client.admin.command("ping")  # fail early if MongoDB is not reachable
        collection = client[MONGO_DATABASE][MONGO_COLLECTION]

        sql_docs = read_sql_documents()
        mongo_docs = {d["_id"]: d for d in collection.find()}

        # Safety net: an empty SQL table should not silently wipe MongoDB
        if not sql_docs and mongo_docs and not allow_empty_source:
            raise RuntimeError(
                "SQL table is empty but MongoDB is not. Sync aborted to protect data."
            )

        to_insert, to_update, to_delete = compare_data(sql_docs, mongo_docs)

        operations = (
            [InsertOne(sql_docs[i]) for i in to_insert]
            + [ReplaceOne({"_id": i}, sql_docs[i]) for i in to_update]
            + [DeleteOne({"_id": i}) for i in to_delete]
        )
        inserted = updated = deleted = 0
        if operations:
            result = collection.bulk_write(operations, ordered=False)
            inserted = result.inserted_count
            updated = result.modified_count
            deleted = result.deleted_count
        else:
            logging.info("[MONGO] Already in sync, nothing to change.")

        # Verify by reading MongoDB again
        final_docs = {d["_id"]: d for d in collection.find()}
        in_sync = not any(compare_data(sql_docs, final_docs))

    report = [
        "=" * 45,
        "MONGODB SYNC REPORT",
        f"  Run time          : {datetime.datetime.now():%Y-%m-%d %H:%M:%S}",
        f"  SQL records       : {len(sql_docs)}",
        f"  MongoDB records   : {len(final_docs)}",
        f"  Inserted          : {inserted}",
        f"  Updated           : {updated}",
        f"  Deleted           : {deleted}",
        f"  Verification      : {'IN SYNC' if in_sync else 'NOT IN SYNC'}",
        "=" * 45,
    ]
    for label, ids, source in (
        ("INSERT", to_insert, sql_docs),
        ("UPDATE", to_update, sql_docs),
        ("DELETE", to_delete, mongo_docs),
    ):
        for i in ids:
            d = source[i]
            line = f"[{label}] {d.get('Description')} (Reg: {d.get('Registration')}) | Loc: {d.get('Location')} | Qty: {d.get('Qty')}"
            if label == "UPDATE":
                changed = [
                    f"{k}: {mongo_docs[i].get(k)} -> {v}"
                    for k, v in d.items()
                    if k != "LastUpdated" and mongo_docs[i].get(k) != v
                ]
                line += f" | Changed: {', '.join(changed) or 'LastUpdated only'}"
            report.append(line)

    report_file = f"mongo_sync_report_{datetime.datetime.now():%Y%m%d_%H%M%S}.txt"
    with open(report_file, "w", encoding="utf-8") as f:
        f.write("\n".join(report) + "\n")
    for line in report:
        logging.info(line)

    if not in_sync:
        raise RuntimeError("MongoDB still differs from SQL Server. Check the log.")



# ==========================================
# 7. SYNC LOCAL MONGODB -> CLOUD MONGODB
# ==========================================
def sync_local_to_cloud(allow_empty_source=False):
    """Make the cloud collection match the local one, sending only the changes."""
    logging.info("Starting local MongoDB -> cloud MongoDB sync...")

    with MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000) as local_client, \
         MongoClient(CLOUD_MONGO_URI, serverSelectionTimeoutMS=15000) as cloud_client:
        cloud_client.admin.command("ping")  # fail early if the cloud is not reachable

        local = local_client[MONGO_DATABASE][MONGO_COLLECTION]
        cloud_db = cloud_client[CLOUD_MONGO_DATABASE]
        cloud = cloud_db[CLOUD_MONGO_COLLECTION]

        if CLOUD_MONGO_COLLECTION in cloud_db.list_collection_names():
            logging.info("[CLOUD] Collection exists, sending changes only.")
        else:
            logging.info("[CLOUD] Collection not found, it will be created.")

        local_docs = {d["_id"]: d for d in local.find()}
        cloud_docs = {d["_id"]: d for d in cloud.find()}

        # Safety net: an empty local collection should not wipe the cloud
        if not local_docs and cloud_docs and not allow_empty_source:
            raise RuntimeError(
                "Local collection is empty but cloud is not. Sync aborted to protect data."
            )

        to_insert, to_update, to_delete = compare_data(local_docs, cloud_docs)

        operations = (
            [InsertOne(local_docs[i]) for i in to_insert]
            + [ReplaceOne({"_id": i}, local_docs[i]) for i in to_update]
            + [DeleteOne({"_id": i}) for i in to_delete]
        )
        inserted = updated = deleted = 0
        if operations:
            result = cloud.bulk_write(operations, ordered=False)
            inserted = result.inserted_count
            updated = result.modified_count
            deleted = result.deleted_count
        else:
            logging.info("[CLOUD] Already in sync, nothing to change.")

        # Verify by reading the cloud again
        final_docs = {d["_id"]: d for d in cloud.find()}
        in_sync = not any(compare_data(local_docs, final_docs))

    report = [
        "=" * 45,
        "CLOUD MONGODB SYNC REPORT",
        f"  Run time          : {datetime.datetime.now():%Y-%m-%d %H:%M:%S}",
        f"  Local records     : {len(local_docs)}",
        f"  Cloud records     : {len(final_docs)}",
        f"  Inserted          : {inserted}",
        f"  Updated           : {updated}",
        f"  Deleted           : {deleted}",
        f"  Verification      : {'IN SYNC' if in_sync else 'NOT IN SYNC'}",
        "=" * 45,
    ]
    for label, ids, source in (
        ("INSERT", to_insert, local_docs),
        ("UPDATE", to_update, local_docs),
        ("DELETE", to_delete, cloud_docs),
    ):
        for i in ids:
            d = source[i]
            report.append(
                f"[{label}] {d.get('Description')} (Reg: {d.get('Registration')}) | Loc: {d.get('Location')} | Qty: {d.get('Qty')}"
            )

    report_file = f"cloud_sync_report_{datetime.datetime.now():%Y%m%d_%H%M%S}.txt"
    with open(report_file, "w", encoding="utf-8") as f:
        f.write("\n".join(report) + "\n")
    for line in report:
        logging.info(line)

    if not in_sync:
        raise RuntimeError("Cloud MongoDB still differs from local. Check the log.")


sync_sql_to_mongo()
sync_local_to_cloud()
