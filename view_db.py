import sqlite3
import pandas as pd

DB_PATH = "football_analytics.db"
TABLES = [
    "goals_per_match",
    "goals_by_half",
    "home_vs_away",
    "cards",
    "assists",
    "team_performance",
]

conn = sqlite3.connect(DB_PATH)

for table in TABLES:
    print(f"\n--- {table} ---")
    try:
        df = pd.read_sql_query(f"SELECT * FROM {table}", conn)
        print(df.to_string(index=False))
    except Exception as e:
        print(e)

conn.close()