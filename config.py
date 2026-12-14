import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")


class Config:
    DB_NAME = os.getenv("DB_NAME", "olist_dw")
    DB_USER = os.getenv("DB_USER", "postgres")
    DB_PASSWORD = os.getenv("DB_PASSWORD", "")
    DB_HOST = os.getenv("DB_HOST", "localhost")
    DB_PORT = os.getenv("DB_PORT", "5432")

    DATA_DIR = BASE_DIR / "data"
    SQL_DIR = BASE_DIR / "sql"
    LOG_DIR = BASE_DIR / "logs"
