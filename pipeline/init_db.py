"""Create the GridPulse tables in whatever database DATABASE_URL points to.

Run:  python -m pipeline.init_db
"""

from pipeline.common import apply_schema, connect_db

if __name__ == "__main__":
    with connect_db() as conn:
        apply_schema(conn)
        tables = [r[0] for r in conn.execute(
            "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public' ORDER BY 1")]
    print("tables:", ", ".join(tables))
