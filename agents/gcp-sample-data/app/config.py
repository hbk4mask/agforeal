"""Settings, all read from environment variables."""
import os
import secrets


def _flag(name: str, default: str = "false") -> bool:
    return os.environ.get(name, default).strip().lower() in ("1", "true", "yes")


# Comma-separated prefixes the app may read, e.g.
#   gs://my-bucket/exports,bq://my-project.my_dataset
# "*" means everything the service account can read. Empty means nothing.
ALLOWED_PATHS = [p.strip() for p in os.environ.get("ALLOWED_PATHS", "").split(",") if p.strip()]
# Off: users can only get generated or hashed values, never real ones.
ALLOW_REAL_VALUES = _flag("ALLOW_REAL_VALUES")
MAX_ROWS = int(os.environ.get("MAX_ROWS", "100000"))
# Rows read to learn what the data looks like before generating.
PROFILE_ROWS = int(os.environ.get("PROFILE_ROWS", "5000"))
# Set this in production, otherwise hashes differ between instances.
HASH_KEY = os.environ.get("HASH_KEY", "") or secrets.token_hex(32)
FAKER_LOCALE = os.environ.get("FAKER_LOCALE", "en_US")
