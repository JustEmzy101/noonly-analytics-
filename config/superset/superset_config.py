import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]

SQLALCHEMY_DATABASE_URI = (
    f"{os.environ['DATABASE_DIALECT']}+psycopg2://"
    f"{os.environ['DATABASE_USER']}:{os.environ['DATABASE_PASSWORD']}"
    f"@{os.environ['DATABASE_HOST']}:{os.environ['DATABASE_PORT']}/{os.environ['DATABASE_DB']}"
)

_cache = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
CACHE_CONFIG = _cache
DATA_CACHE_CONFIG = _cache
FILTER_STATE_CACHE_CONFIG = _cache
EXPLORE_FORM_DATA_CACHE_CONFIG = _cache
THUMBNAIL_CACHE_CONFIG = _cache
WTF_CSRF_ENABLED = False
ENABLE_PROXY_FIX = True
