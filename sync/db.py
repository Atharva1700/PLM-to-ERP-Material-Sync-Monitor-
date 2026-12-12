import os

import psycopg2

DSN = os.environ.get("SYNC_DSN", "postgresql://claude:claude@localhost:5432/syncdb")


def connect():
    conn = psycopg2.connect(DSN)
    conn.autocommit = False
    return conn
