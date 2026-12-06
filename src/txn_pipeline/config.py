"""Pipeline settings; paths and connection can be overridden by environment variables."""

import os
from pathlib import Path

PROJECT_DIR = Path(__file__).resolve().parents[2]
LANDING_DIR = Path(os.getenv("LANDING_DIR", PROJECT_DIR / "data"))
OUTPUT_DIR = Path(os.getenv("OUTPUT_DIR", PROJECT_DIR / "output"))
WAREHOUSE_URI = os.getenv(
    "WAREHOUSE_URI", "postgresql+psycopg2://airflow:airflow@localhost:5432/warehouse"
)

MIN_FILE_SIZE = 50  # bytes
LOOKBACK_DAYS = 2
REJECT_RATIO_WARN = 0.5

REQUIRED_COLUMNS = ["transaction_id", "customer_id", "transaction_time", "amount", "status"]
VALID_STATUSES = {"SUCCESS", "FAILED", "PENDING"}
DEFAULT_CURRENCY = "TWD"
ALLOWED_CURRENCIES = {
    "TWD", "USD", "CNY", "HKD", "AUD", "NZD", "ZAR", "CAD",
    "GBP", "SGD", "CHF", "JPY", "SEK", "EUR", "THB",
}

DB_COLUMNS = [
    "data_date", "transaction_id", "customer_id", "transaction_time",
    "transaction_date", "amount", "status", "currency",
]
