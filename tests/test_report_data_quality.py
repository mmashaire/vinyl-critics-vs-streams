from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from scripts.report_data_quality import build_data_quality_report, main


def _make_warehouse(db_path: Path) -> None:
    with sqlite3.connect(db_path) as con:
        con.executescript(
            """
            CREATE TABLE pitchfork_reviews (reviewid INTEGER);
            INSERT INTO pitchfork_reviews VALUES (1), (2);
            CREATE TABLE pitchfork_review_artists (reviewid INTEGER, artist TEXT);
            INSERT INTO pitchfork_review_artists VALUES
                (1, 'Mapped Artist'), (2, 'Unmatched Artist'), (2, 'Unmatched Artist');
            CREATE TABLE dim_artist (artist TEXT);
            INSERT INTO dim_artist VALUES ('Mapped Artist'), ('Unmatched Artist');
            CREATE TABLE spotify_youtube_clean (artist TEXT);
            INSERT INTO spotify_youtube_clean VALUES ('Mapped Artist');

            CREATE TABLE review_matches (
                reviewid INTEGER,
                pub_year INTEGER,
                bridge_artist TEXT,
                artist_spotify TEXT,
                match_type TEXT
            );
            INSERT INTO review_matches VALUES
                (1, 2000, 'Mapped Artist', 'Mapped Artist', 'exact_norm'),
                (2, 2001, 'Unmatched Artist', NULL, NULL),
                (3, 2001, 'Unmatched Artist', NULL, NULL);

            CREATE VIEW vw_review_with_artist AS
            SELECT * FROM review_matches;
            CREATE VIEW vw_unmatched_artists AS
            SELECT bridge_artist AS artist, COUNT(*) AS n_reviews
            FROM review_matches
            WHERE artist_spotify IS NULL
            GROUP BY bridge_artist;
            CREATE VIEW vw_artist_coverage_by_year AS
            SELECT
                pub_year,
                COUNT(DISTINCT bridge_artist) AS artists_total,
                COUNT(DISTINCT CASE
                    WHEN artist_spotify IS NOT NULL THEN bridge_artist
                END) AS artists_mapped
            FROM review_matches
            GROUP BY pub_year;
            """
        )


def test_report_summarizes_matching_coverage_and_prioritizes_unmatched(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    _make_warehouse(db_path)

    report = build_data_quality_report(db_path, top_unmatched=1)

    assert report["source_row_counts"] == {
        "pitchfork_reviews": 2,
        "pitchfork_review_artists": 3,
        "dim_artist": 2,
        "spotify_youtube_clean": 1,
    }
    assert report["artist_matching"] == {
        "artists_total": 2,
        "artists_mapped": 1,
        "artists_unmatched": 1,
        "artist_match_rate": 0.5,
        "review_artist_rows_total": 3,
        "review_artist_rows_mapped": 1,
        "review_artist_row_match_rate": 0.3333,
        "mapped_artists_by_method": {"exact_norm": 1},
    }
    assert report["coverage_by_year"] == [
        {
            "year": 2000,
            "artists_total": 1,
            "artists_mapped": 1,
            "match_rate": 1.0,
        },
        {
            "year": 2001,
            "artists_total": 1,
            "artists_mapped": 0,
            "match_rate": 0.0,
        },
    ]
    assert report["highest_review_count_unmatched_names"] == [
        {"artist": "Unmatched Artist", "review_count": 2}
    ]


def test_report_is_read_only_and_cli_can_write_json(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "warehouse.sqlite"
    _make_warehouse(db_path)
    output_path = tmp_path / "reports" / "quality.json"
    monkeypatch.setattr(
        "sys.argv",
        [
            "report_data_quality.py",
            "--db",
            str(db_path),
            "--out",
            str(output_path),
        ],
    )

    assert main() == 0

    with sqlite3.connect(db_path) as con:
        assert con.execute("SELECT COUNT(*) FROM pitchfork_reviews").fetchone() == (2,)
    assert json.loads(output_path.read_text(encoding="utf-8"))["warehouse"] == "warehouse.sqlite"


def test_report_rejects_missing_database_and_negative_limit(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError, match="Warehouse database not found"):
        build_data_quality_report(tmp_path / "missing.sqlite")

    existing_db = tmp_path / "empty.sqlite"
    existing_db.touch()
    with pytest.raises(ValueError, match="zero or greater"):
        build_data_quality_report(existing_db, top_unmatched=-1)
