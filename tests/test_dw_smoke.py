from __future__ import annotations

import sqlite3
import pytest
from pathlib import Path
import pandas as pd

from scripts.stage_to_sqlite import build_database, table_sources

DB_PATH = Path("data/processed/vinyl_dw.sqlite")

# Core tables your validation script already expects
REQUIRED_TABLES = {
    "pitchfork_reviews",
    "pitchfork_review_artists",
    "spotify_youtube_clean",
    "dim_artist",
}

# Views you claim exist in README.
# If some are not created yet in your repo, remove them here for now.
REQUIRED_VIEWS = {
    "vw_review_with_artist",
    "vw_unmatched_artists",
    "vw_artist_summary",
    "vw_artist_streams",
    "vw_artist_critics_vs_streams",
}


def _connect() -> sqlite3.Connection:
    # fail fast with a clearer message than sqlite3 does
    if not DB_PATH.exists():
        pytest.skip(f"Warehouse DB not found: {DB_PATH} (run scripts/run_pipeline.py)")
    return sqlite3.connect(DB_PATH)


def _list_objects(con: sqlite3.Connection, obj_type: str) -> set[str]:
    rows = con.execute(
        "SELECT name FROM sqlite_master WHERE type=?",
        (obj_type,),
    ).fetchall()
    return {r[0] for r in rows}


def test_required_tables_exist() -> None:
    con = _connect()
    try:
        tables = _list_objects(con, "table")
        missing = REQUIRED_TABLES - tables
        assert not missing, f"Missing required tables: {sorted(missing)}"
    finally:
        con.close()


def test_required_views_exist() -> None:
    con = _connect()
    try:
        views = _list_objects(con, "view")
        missing = REQUIRED_VIEWS - views
        assert not missing, f"Missing required views: {sorted(missing)}"
    finally:
        con.close()


def test_views_execute_smoke() -> None:
    """
    Smoke test: views should be queryable.
    We don't validate business meaning here — just that they run.
    """
    con = _connect()
    try:
        for view in sorted(REQUIRED_VIEWS):
            con.execute(f"SELECT * FROM {view} LIMIT 1").fetchall()
    finally:
        con.close()


def test_build_database_creates_analysis_views(tmp_path: Path) -> None:
    input_dir = tmp_path / "interim"
    input_dir.mkdir()
    pd.DataFrame(
        [
            {
                "reviewid": 1,
                "title": "Album",
                "pub_year": 2000,
                "pub_month": 1,
                "score": 8.5,
                "best_new_music": 0,
            }
        ]
    ).to_csv(input_dir / "pitchfork_reviews.csv", index=False)
    pd.DataFrame([{"reviewid": 1, "artist": "Pitchfork Artist"}]).to_csv(
        input_dir / "pitchfork_review_artists.csv", index=False
    )
    pd.DataFrame(
        [
            {
                "artist": "Stream Artist",
                "streams": 100,
                "yt_views": 200,
                "yt_likes": 20,
                "yt_comments": 5,
                "danceability": 0.6,
                "energy": 0.7,
                "valence": 0.8,
            }
        ]
    ).to_csv(input_dir / "spotify_youtube_clean.csv", index=False)

    db_path = tmp_path / "warehouse.sqlite"
    with sqlite3.connect(db_path) as con:
        con.execute(
            """
            CREATE TABLE dim_artist (
                artist TEXT,
                artist_spotify TEXT,
                match_type TEXT,
                score REAL
            )
            """
        )
        con.execute(
            "INSERT INTO dim_artist VALUES (?, ?, ?, ?)",
            ("Pitchfork Artist", "Stream Artist", "exact_norm", 1.0),
        )

    build_database(db_path=db_path, input_dir=input_dir)

    with sqlite3.connect(db_path) as con:
        row = con.execute(
            """
            SELECT artist, review_count, avg_score, total_streams
            FROM vw_artist_critics_vs_streams
            """
        ).fetchone()

    assert row == ("Stream Artist", 1, 8.5, 100)


def test_staged_reviews_replace_raw_export(tmp_path: Path) -> None:
    for name in ("pitchfork_reviews", "pitchfork_reviews_typed", "spotify_youtube_clean"):
        (tmp_path / f"{name}.csv").write_text("x\n1\n", encoding="utf-8")

    sources = table_sources(tmp_path)

    assert sources["pitchfork_reviews"].name == "pitchfork_reviews_typed.csv"
    assert "pitchfork_reviews_typed" not in sources
    assert sources["spotify_youtube_clean"].name == "spotify_youtube_clean.csv"
