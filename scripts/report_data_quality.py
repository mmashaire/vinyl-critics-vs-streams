#!/usr/bin/env python3
"""Summarize warehouse size and artist-matching coverage without modifying data."""

from __future__ import annotations

import argparse
import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any


DEFAULT_DB = Path("data/processed/vinyl_dw.sqlite")
REQUIRED_OBJECTS = {
    "pitchfork_reviews": "table",
    "pitchfork_review_artists": "table",
    "spotify_youtube_clean": "table",
    "dim_artist": "table",
    "vw_review_with_artist": "view",
    "vw_unmatched_artists": "view",
    "vw_artist_coverage_by_year": "view",
}


def _require_objects(con: sqlite3.Connection) -> None:
    available = {
        name: object_type
        for object_type, name in con.execute(
            "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'view')"
        )
    }
    missing = [
        f"{object_type} {name}"
        for name, object_type in REQUIRED_OBJECTS.items()
        if available.get(name) != object_type
    ]
    if missing:
        raise RuntimeError(
            "Warehouse is missing required objects: " + ", ".join(missing)
        )


def _match_rate(mapped: int, total: int) -> float | None:
    return round(mapped / total, 4) if total else None


def build_data_quality_report(
    db_path: Path = DEFAULT_DB, top_unmatched: int = 10
) -> dict[str, Any]:
    """Build descriptive data-quality metrics from the read-only warehouse."""
    if top_unmatched < 0:
        raise ValueError("top_unmatched must be zero or greater")
    if not db_path.is_file():
        raise FileNotFoundError(f"Warehouse database not found: {db_path}")

    db_uri = f"{db_path.resolve().as_uri()}?mode=ro"
    with closing(sqlite3.connect(db_uri, uri=True)) as con:
        _require_objects(con)

        source_row_counts = {
            table: int(con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0])
            for table in (
                "pitchfork_reviews",
                "pitchfork_review_artists",
                "dim_artist",
                "spotify_youtube_clean",
            )
        }

        coverage = con.execute(
            """
            SELECT
                COUNT(*) AS review_artist_rows,
                COUNT(artist_spotify) AS mapped_review_artist_rows,
                COUNT(DISTINCT bridge_artist) AS artists,
                COUNT(DISTINCT CASE
                    WHEN artist_spotify IS NOT NULL THEN bridge_artist
                END) AS mapped_artists
            FROM vw_review_with_artist
            """
        ).fetchone()
        review_artist_rows, mapped_review_artist_rows, artists, mapped_artists = (
            int(value) for value in coverage
        )

        match_methods = {
            str(method): int(count)
            for method, count in con.execute(
                """
                SELECT
                    COALESCE(NULLIF(TRIM(match_type), ''), 'unspecified') AS method,
                    COUNT(DISTINCT bridge_artist) AS artists
                FROM vw_review_with_artist
                WHERE artist_spotify IS NOT NULL
                GROUP BY method
                ORDER BY method
                """
            )
        }

        coverage_by_year = [
            {
                "year": int(year),
                "artists_total": int(total),
                "artists_mapped": int(mapped),
                "match_rate": _match_rate(int(mapped), int(total)),
            }
            for year, total, mapped in con.execute(
                """
                SELECT pub_year, artists_total, artists_mapped
                FROM vw_artist_coverage_by_year
                ORDER BY pub_year
                """
            )
        ]

        highest_review_count_unmatched_names = [
            {"artist": artist, "review_count": int(review_count)}
            for artist, review_count in con.execute(
                """
                SELECT artist, n_reviews
                FROM vw_unmatched_artists
                ORDER BY n_reviews DESC, artist
                LIMIT ?
                """,
                (top_unmatched,),
            )
        ]

        unmatched_artists = int(
            con.execute("SELECT COUNT(*) FROM vw_unmatched_artists").fetchone()[0]
        )

    return {
        "warehouse": db_path.name,
        "source_row_counts": source_row_counts,
        "artist_matching": {
            "artists_total": artists,
            "artists_mapped": mapped_artists,
            "artists_unmatched": unmatched_artists,
            "artist_match_rate": _match_rate(mapped_artists, artists),
            "review_artist_rows_total": review_artist_rows,
            "review_artist_rows_mapped": mapped_review_artist_rows,
            "review_artist_row_match_rate": _match_rate(
                mapped_review_artist_rows, review_artist_rows
            ),
            "mapped_artists_by_method": match_methods,
        },
        "coverage_by_year": coverage_by_year,
        "highest_review_count_unmatched_names": highest_review_count_unmatched_names,
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Report warehouse size and artist-matching coverage."
    )
    parser.add_argument("--db", type=Path, default=DEFAULT_DB, help="SQLite warehouse path")
    parser.add_argument(
        "--top-unmatched",
        type=int,
        default=10,
        help="Number of highest-review-count unmatched artists to include",
    )
    parser.add_argument(
        "--out",
        type=Path,
        help="Optional path to save the JSON report; otherwise print it",
    )
    args = parser.parse_args()

    report = build_data_quality_report(args.db, args.top_unmatched)
    report_json = json.dumps(report, indent=2, ensure_ascii=False) + "\n"

    if args.out:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(report_json, encoding="utf-8")
        print(f"Data quality report written to {args.out}")
    else:
        print(report_json, end="")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
