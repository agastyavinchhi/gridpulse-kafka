"""Shared settings and helpers. Every value comes from the environment (.env)."""

import logging
import os
import signal
from pathlib import Path

import psycopg
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parent.parent
load_dotenv(ROOT / ".env")

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
READINGS_TOPIC = os.getenv("READINGS_TOPIC", "meter-readings")
GRID_LOAD_TOPIC = os.getenv("GRID_LOAD_TOPIC", "grid-load-per-minute")
ANOMALIES_TOPIC = os.getenv("ANOMALIES_TOPIC", "meter-anomalies")
DATABASE_URL = os.getenv("DATABASE_URL", "")

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(name)-18s %(message)s",
    datefmt="%H:%M:%S",
)


def connect_db() -> psycopg.Connection:
    """Open a Postgres connection from DATABASE_URL (local Docker or Supabase)."""
    if not DATABASE_URL:
        raise SystemExit("DATABASE_URL is not set. Copy .env.example to .env first.")
    # prepare_threshold=None: Supabase's pooler does not support prepared statements.
    return psycopg.connect(DATABASE_URL, autocommit=False, prepare_threshold=None)


def apply_schema(conn: psycopg.Connection) -> None:
    """Create the tables if they do not exist yet (idempotent)."""
    conn.execute((ROOT / "db" / "schema.sql").read_text())
    conn.commit()


class Stopper:
    """Turn Ctrl+C / SIGTERM into a flag so loops can finish cleanly and commit."""

    def __init__(self):
        self.stop = False
        signal.signal(signal.SIGINT, self._handle)
        signal.signal(signal.SIGTERM, self._handle)

    def _handle(self, *_):
        self.stop = True
