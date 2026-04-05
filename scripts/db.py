"""
db.py — database connection helper.

Reads credentials from environment variables so the same code works both:
  - inside Docker (env vars set via docker-compose.yml / .env)
  - locally (env vars exported in your shell or a .env loaded by python-dotenv)
"""

import os
import psycopg2
import psycopg2.extras  # for execute_values (bulk insert)


def get_connection():
    """Return a live psycopg2 connection to the earthquakes database."""
    return psycopg2.connect(
        host=os.environ.get("EARTHQUAKE_DB_HOST", "localhost"),
        port=int(os.environ.get("EARTHQUAKE_DB_PORT", 5432)),
        dbname=os.environ.get("EARTHQUAKE_DB_NAME", "earthquakes"),
        user=os.environ.get("EARTHQUAKE_DB_USER", "postgres"),
        password=os.environ.get("EARTHQUAKE_DB_PASSWORD", "postgres"),
        connect_timeout=10,
    )


def get_connection_string():
    """Return a SQLAlchemy-style connection string (useful for pandas / debugging)."""
    host = os.environ.get("EARTHQUAKE_DB_HOST", "localhost")
    port = os.environ.get("EARTHQUAKE_DB_PORT", 5432)
    dbname = os.environ.get("EARTHQUAKE_DB_NAME", "earthquakes")
    user = os.environ.get("EARTHQUAKE_DB_USER", "postgres")
    password = os.environ.get("EARTHQUAKE_DB_PASSWORD", "postgres")
    return f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{dbname}"