# Data Contract — Vinyl Critics vs Streams

This project only analyzes and models data that meets a small set of clear checks. If data fails a check, the pipeline stops rather than producing misleading results.

**Scope:** SQLite warehouse at `data/processed/vinyl_dw.sqlite`  
**Checked by:** `scripts/validate_dw.py` and the tests in `tests/`

---

## Inspect coverage

The contract validator stops on structural or value-range failures. For a descriptive
summary of source row counts, artist-match rates, coverage by publication year, match
methods, and the highest-review-count unmatched names, run:

```bash
python scripts/report_data_quality.py
```

The report is read-only and distinguishes artist-level match rate from the share of
individual review-artist rows that are matched. Unmatched names can include grouping
labels such as "various artists", so treat the ranked list as triage input rather than
an automatic match queue. Save the JSON output with `--out` to compare snapshots:

```bash
python scripts/report_data_quality.py --out reports/data_quality.json
```

---

## What we guarantee

- **Required tables & views:** these must exist and contain rows:
  - Tables: `pitchfork_reviews`, `pitchfork_review_artists`, `dim_artist`, `spotify_youtube_clean`
  - Views: `vw_review_with_artist`, `vw_artist_summary`, `vw_artist_streams`, `vw_artist_critics_vs_streams`, `vw_unmatched_artists`
- **Unique identifiers:** primary keys must be unique to avoid double-counting:
  - `pitchfork_reviews.reviewid`
  - `dim_artist.artist_key` and `dim_artist.artist_norm`
  - No duplicate artist rows for the same `reviewid` in `pitchfork_review_artists`
- **Referential integrity:** references must point to real rows (no dangling links):
  - Every `pitchfork_review_artists.reviewid` must exist in `pitchfork_reviews.reviewid`
  - Artist keys used to join critics data to streams must be valid
- **Required fields (non-null):** essential columns must be present:
  - `pitchfork_reviews`: `reviewid`, `artist`, `score`, `pub_year`
  - `pitchfork_review_artists`: `reviewid`, `artist`
  - `dim_artist`: `artist`, `artist_norm`
  - `vw_artist_critics_vs_streams`: fields used by notebooks/models (score, streams, etc.)
  - Allowed to be null: `dim_artist.artist_spotify` (not all artists match)
- **Reasonable value ranges:** numeric values must fall in sensible ranges:
  - Pitchfork `score`: 0.0 — 10.0
  - Streams, views, likes, comments: >= 0
  - Audio features (when present): typically 0.0 — 1.0 (danceability, energy, valence)

If any of the above checks fail, the dataset does not meet the contract and processing should stop.

## Staging rules

`scripts/stage_reviews.py` fixes two known problems in the raw review export before anything
is loaded, so a fresh rebuild meets the checks above without manual patching:

- Exact duplicate review rows are dropped (4 in the current export). A review ID that repeats
  with different content stops the pipeline instead.
- Reviews with no artist name are dropped (2 in the current export), because they cannot be
  attributed to an artist.

---

## What we do not promise

- Perfect cross-platform artist matches — we prefer conservative matches over incorrect ones.
- Causal claims — correlation between critics and streams does not imply cause.
- Complete Spotify/YouTube coverage — some artists will remain unmatched.

---

## Verify locally

Run the pipeline and checks. Without the raw downloads, build from the committed staged CSVs
with `--from load_reviews_and_bridge`:

```bash
python scripts/run_pipeline.py
pytest tests/ -v
```
