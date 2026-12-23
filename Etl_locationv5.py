import datetime
import decimal
import hashlib
import json
import logging
import os
import re
import sys
import pandas as pd
import pymssql
from flask import Flask, jsonify, request, send_file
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
merged = master_df[master_df.duplicated(BUSINESS_KEYS, keep=False)]
merged.sort_values(BUSINESS_KEYS).to_csv("rows_to_be_merged.csv", index=False)
print(master_df[master_df["Location"].isna()].groupby("Source").size())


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


# ==========================================
# 8. FLASK API (read only)
# ==========================================
FILTER_FIELDS = ["Manufacturer", "Airline", "Aircraft_Model", "Scale", "Registration", "Location", "Source"]


def create_api():
    """Build the Flask app that lists inventory records as JSON."""
    app = Flask(__name__)
    app.json.sort_keys = False
    targets = {
        "local": (MONGO_URI, MONGO_DATABASE, MONGO_COLLECTION),
        "cloud": (CLOUD_MONGO_URI, CLOUD_MONGO_DATABASE, CLOUD_MONGO_COLLECTION),
    }
    clients = {}  # one reusable connection per server

    def get_collection(source):
        uri, database, name = targets[source]
        if source not in clients:
            clients[source] = MongoClient(uri, serverSelectionTimeoutMS=3000)
        return clients[source][database][name]

    def fetch(source, query, page, limit):
        collection = get_collection(source)
        total = collection.count_documents(query)
        cursor = collection.find(query).sort([("Aircraft_Model", 1), ("Location", 1), ("_id", 1)]).skip((page - 1) * limit).limit(limit)
        return total, list(cursor)

    @app.get("/")
    def home():
        folder = os.path.dirname(os.path.abspath(__file__))
        return send_file(os.path.join(folder, "inventory.html"))

    @app.get("/api/values/<field>")
    def list_values(field):
        """Distinct values of one field, for the search suggestions."""
        if field not in FILTER_FIELDS:
            return jsonify(error="unknown field"), 404
        for name in ("local", "cloud"):
            try:
                values = get_collection(name).distinct(field)
                return jsonify(values=sorted(str(v) for v in values if v is not None))
            except Exception:
                logging.exception(f"[API] Could not read from {name} MongoDB")
        return jsonify(error="MongoDB is unavailable"), 503

    @app.get("/api/records")
    def list_records():
        source = request.args.get("source", "auto").lower()
        if source not in ("auto", "local", "cloud"):
            return jsonify(error="source must be auto, local or cloud"), 400

        page = max(request.args.get("page", 1, type=int), 1)
        limit = min(max(request.args.get("limit", 100, type=int), 1), 1000)

        # Exact match, ignoring case, e.g. ?airline=Emirates
        args = {k.lower(): v for k, v in request.args.items()}
        # Add &match=contains to search on part of a value
        start, end = ("", "") if args.get("match") == "contains" else ("^", "$")
        query = {
            field: {"$regex": f"{start}{re.escape(args[field.lower()])}{end}", "$options": "i"}
            for field in FILTER_FIELDS
            if field.lower() in args
        }

        # auto = local first, cloud if local is unavailable
        for name in (["local", "cloud"] if source == "auto" else [source]):
            try:
                total, records = fetch(name, query, page, limit)
                break
            except Exception:
                logging.exception(f"[API] Could not read from {name} MongoDB")
        else:
            return jsonify(error="MongoDB is unavailable"), 503

        for record in records:
            if isinstance(record.get("LastUpdated"), datetime.datetime):
                record["LastUpdated"] = record["LastUpdated"].isoformat()

        return jsonify(source=name, total=total, page=page, limit=limit, records=records)

    return app


# Start the API after the ETL and syncs:  python Etl_locationv5.py --api
if "--api" in sys.argv:
    create_api().run(host="127.0.0.1", port=5000)
