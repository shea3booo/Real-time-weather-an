"""
Checks that the PostgreSQL part of the project is ready.

Install once:   python -m pip install pg8000
Run:            python test_db_connection.py
                python test_db_connection.py --host 192.168.1.20 --password MyPass
"""
import argparse
import sys
from datetime import datetime, timedelta, timezone

import pg8000.native

p = argparse.ArgumentParser()
p.add_argument("--host", default="localhost")
p.add_argument("--port", type=int, default=5432)
p.add_argument("--db", default="weather_db")
p.add_argument("--user", default="weather_user")
p.add_argument("--password", default="ChangeMe123")
a = p.parse_args()

TABLES = ["weather_temperature", "weather_wind", "weather_air_quality"]
VIEWS = ["v_latest_temperature", "v_latest_wind", "v_latest_air_quality",
         "v_country_summary", "v_temperature_hourly"]
failed = False


def check(ok, text):
    global failed
    print(("[ OK ] " if ok else "[FAIL] ") + text)
    failed = failed or not ok


try:
    con = pg8000.native.Connection(user=a.user, password=a.password,
                                   host=a.host, port=a.port, database=a.db)
    check(True, f"connected to {a.db} on {a.host}:{a.port} as {a.user}")
except Exception as e:
    check(False, f"cannot connect: {e}")
    sys.exit(1)

existing = {r[0] for r in con.run(
    "SELECT table_name FROM information_schema.tables WHERE table_schema='public'")}
for name in TABLES + VIEWS:
    check(name in existing, f"{name} exists")

# insert -> read -> delete a test row (same shape as what Spark writes)
try:
    now = datetime.now(timezone.utc)
    con.run("""INSERT INTO weather_temperature
               (country, window_start, window_end, avg_temp_c, record_count)
               VALUES (:c, :s, :e, :t, 1)""",
            c="__TEST__", s=now - timedelta(minutes=1), e=now, t=25.5)
    rows = con.run("SELECT avg_temp_c FROM weather_temperature WHERE country = :c", c="__TEST__")
    check(len(rows) == 1 and float(rows[0][0]) == 25.5, "INSERT and SELECT work")
    rows = con.run("SELECT country FROM v_country_summary WHERE country = :c", c="__TEST__")
    check(len(rows) == 1, "dashboard view v_country_summary works")
    con.run("DELETE FROM weather_temperature WHERE country = :c", c="__TEST__")
    rows = con.run("SELECT 1 FROM weather_temperature WHERE country = :c", c="__TEST__")
    check(len(rows) == 0, "DELETE works (test row removed)")
except Exception as e:
    check(False, f"write test failed: {e}")

con.close()
print("\nDatabase is READY" if not failed else "\nSomething is wrong - fix the [FAIL] lines above")
sys.exit(1 if failed else 0)
