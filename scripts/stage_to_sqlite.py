import sqlite3
from pathlib import Path

import pandas as pd


def repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


DB = repo_root() / "data" / "processed" / "vinyl_dw.sqlite"
IN_DIR = repo_root() / "data" / "interim"
VIEWS_SQL = repo_root() / "sql" / "dw" / "create_views.sql"


def build_database(
    db_path: Path = DB,
    input_dir: Path = IN_DIR,
    views_sql_path: Path = VIEWS_SQL,
) -> None:
    db_path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(db_path)
    try:
        for csv_path in sorted(input_dir.glob("*.csv")):
            table_name = csv_path.stem
            df = pd.read_csv(csv_path, low_memory=False)
            df.to_sql(table_name, con, if_exists="replace", index=False)
            print(f"Loaded {len(df):,} rows into table {table_name}")

        con.executescript(views_sql_path.read_text(encoding="utf-8"))
        print("Created analysis views")
        con.execute("PRAGMA vacuum;")
    finally:
        con.close()

    print(f"Warehouse ready -> {db_path}")


if __name__ == "__main__":
    build_database()
