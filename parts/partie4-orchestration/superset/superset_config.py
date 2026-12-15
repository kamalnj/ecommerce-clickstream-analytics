import os
from urllib.parse import quote_plus

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = (
    "postgresql+psycopg2://superset_user:"
    + quote_plus(os.environ["SUPERSET_DB_PASSWORD"])
    + "@analytics-postgres:5432/superset_meta"
)

SQLALCHEMY_TRACK_MODIFICATIONS = False

WTF_CSRF_ENABLED = True

ENABLE_PROXY_FIX = False

ROW_LIMIT = 50000

CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300
}

DATA_CACHE_CONFIG = {
    "CACHE_TYPE": "SimpleCache",
    "CACHE_DEFAULT_TIMEOUT": 300
}
