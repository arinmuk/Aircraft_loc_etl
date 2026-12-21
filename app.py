"""Web app and API for the aircraft inventory. Reads cloud MongoDB only."""
import datetime
import hmac
import logging
import os
import re
from urllib.parse import quote_plus

from flask import Flask, Response, jsonify, request, send_file
from pymongo import MongoClient
from pymongo.errors import PyMongoError

# Set these as Heroku config vars (never put them in the code)
MONGO_USER = os.environ["MONGO_USER"]
MONGO_PASSWORD = os.environ["MONGO_PASSWORD"]
APP_USER = os.environ["APP_USER"]          # sign-in for the web page
APP_PASSWORD = os.environ["APP_PASSWORD"]

MONGO_URI = (
    f"mongodb+srv://{quote_plus(MONGO_USER)}:{quote_plus(MONGO_PASSWORD)}"
    "@cluster0-omshy.mongodb.net/?retryWrites=true&w=majority"
)
FILTER_FIELDS = ["Manufacturer", "Airline", "Aircraft_Model", "Scale", "Registration", "Location", "Source"]
FOLDER = os.path.dirname(os.path.abspath(__file__))

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
app.json.sort_keys = False
client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=10000, connect=False)
collection = client["Aircraft"]["MASTER_INVENTORY_LOCATION"]


@app.before_request
def require_sign_in():
    auth = request.authorization
    if not (
        auth
        and auth.type == "basic"
        and hmac.compare_digest((auth.username or "").encode(), APP_USER.encode())
        and hmac.compare_digest((auth.password or "").encode(), APP_PASSWORD.encode())
    ):
        return Response("Sign in required", 401, {"WWW-Authenticate": 'Basic realm="Inventory"'})


@app.errorhandler(PyMongoError)
def mongo_error(error):
    logging.error("MongoDB error", exc_info=error)
    return jsonify(error="MongoDB is unavailable"), 503


@app.get("/")
def home():
    return send_file(os.path.join(FOLDER, "inventory.html"))


@app.get("/api/values/<field>")
def list_values(field):
    """Distinct values of one field, for the search suggestions."""
    if field not in FILTER_FIELDS:
        return jsonify(error="unknown field"), 404
    return jsonify(values=sorted(str(v) for v in collection.distinct(field) if v is not None))


@app.get("/api/records")
def list_records():
    page = max(request.args.get("page", 1, type=int), 1)
    limit = min(max(request.args.get("limit", 100, type=int), 1), 1000)

    # Exact match ignoring case; add &match=contains to search on part of a value
    args = {k.lower(): v for k, v in request.args.items()}
    start, end = ("", "") if args.get("match") == "contains" else ("^", "$")
    query = {
        field: {"$regex": f"{start}{re.escape(args[field.lower()])}{end}", "$options": "i"}
        for field in FILTER_FIELDS
        if field.lower() in args
    }

    total = collection.count_documents(query)
    cursor = collection.find(query).sort([("Aircraft_Model", 1), ("Location", 1), ("_id", 1)])
    records = list(cursor.skip((page - 1) * limit).limit(limit))
    for record in records:
        if isinstance(record.get("LastUpdated"), datetime.datetime):
            record["LastUpdated"] = record["LastUpdated"].isoformat()

    return jsonify(source="cloud", total=total, page=page, limit=limit, records=records)


if __name__ == "__main__":  # local testing only; Heroku uses gunicorn
    app.run(host="127.0.0.1", port=int(os.environ.get("PORT", 5000)))
