# Data Dictionary – Vinyl Critics vs Streams

This document describes the key tables and SQL views inside the SQLite warehouse  
`data/processed/vinyl_dw.sqlite`.  
It explains the structure, fields, and purpose of each object so future users or recruiters can
understand how the analytical layer is organised.

---

# 1. Warehouse Tables

These are the core objects created or loaded during the ETL process.

---

## **pitchfork_reviews**

One row per Pitchfork album review.

| Column          | Type    | Description |
|-----------------|---------|-------------|
| reviewid        | INTEGER | Unique review identifier |
| title           | TEXT    | Album title |
| artist          | TEXT    | Raw artist string from Pitchfork (may contain multiple artists) |
| url             | TEXT    | Review URL on pitchfork.com |
| score           | REAL    | Pitchfork review score (0.0–10.0) |
| best_new_music  | INTEGER | `1` if the album was tagged Best New Music, else `0` |
| author          | TEXT    | Reviewer name |
| author_type     | TEXT    | Reviewer role, e.g. `contributor` or `senior editor` (nullable) |
| pub_date        | TEXT    | Publication date (`YYYY-MM-DD`) |
| pub_weekday     | INTEGER | Day of the week of `pub_date` (0 = Monday … 6 = Sunday) |
| pub_day         | INTEGER | Day of the month of `pub_date` |
| pub_month       | INTEGER | Month of `pub_date` (1–12) |
| pub_year        | INTEGER | Year of `pub_date` |

**Notes:**  
- Loaded from `data/interim/pitchfork_reviews_typed.csv`, the output of `scripts/stage_reviews.py`.
  Staging drops exact duplicate reviews and reviews with no artist name, so `reviewid` is unique
  and `artist` is never blank.  
- `artist` may name several artists, separated by commas, `&`, `/` or "and" (e.g., `"kleenex, liliput"`).  
- The date parts come with the source export; staging only enforces their types.

---

## **pitchfork_review_artists**

Bridge table resolving multi-artist reviews into one artist per row.

| Column   | Type    | Description |
|----------|---------|-------------|
| reviewid | INTEGER | Review ID |
| artist   | TEXT    | Normalised individual artist extracted from the raw string |

**Notes:**  
- Ensures consistency for aggregation and analysis.  
- Deduplicated so that an artist appears once per review.
- `artist` is the join key to `dim_artist.artist`.

---

## **dim_artist**

Unified artist dimension created after matching Pitchfork artist names to Spotify names.
One row per normalised Pitchfork artist. Built by `scripts/load_dim_artist.py` from
`data/processed/artist_map.csv`, which `scripts/match_artists_offline.py` produces.

| Column            | Type    | Description |
|-------------------|---------|-------------|
| artist_key        | INTEGER | Surrogate key (primary key) |
| artist            | TEXT    | Pitchfork artist name; joins to `pitchfork_review_artists.artist` (not null) |
| artist_norm       | TEXT    | Normalised name used for matching (not null, unique) |
| n_reviews         | INTEGER | Number of Pitchfork reviews crediting this artist |
| artist_spotify    | TEXT    | Matched Spotify artist name (nullable) |
| match_type        | TEXT    | `exact_norm`, `jaccard_token`, or an empty string when unmatched |
| score             | REAL    | Match confidence (0–1): `1.0` for `exact_norm`, token Jaccard similarity for `jaccard_token`, `0.0` when unmatched |
| spotify_artist_id | TEXT    | Reserved for Spotify API enrichment; currently always NULL |

**Notes:**  
- `exact_norm` means the normalised names are identical. `jaccard_token` is the best token-overlap
  match among Spotify names that start with the same letter or digit, kept only if its score is at least 0.65.  
- Rows where `artist_spotify` is NULL represent unresolved artists; their `match_type` is `''` and `score` is `0.0`.  
- There is no manual-override path: every match comes from one of the two methods above.  
- If the map has several rows for one `artist_norm`, the loader keeps the highest `score`, then the highest `n_reviews`.  
- A few bridge artists have no row here (e.g., `various artists`); the views treat them as unmatched.

---

## **spotify_youtube_clean**

Cleaned streaming dataset combining Spotify features and YouTube metrics.

| Column       | Type  | Description |
|--------------|-------|-------------|
| artist       | TEXT  | Spotify artist name, whitespace-trimmed; joins to `dim_artist.artist_spotify` |
| song         | TEXT  | Track title |
| danceability | REAL  | Spotify audio feature (0.0–1.0) |
| energy       | REAL  | Spotify audio feature (0.0–1.0) |
| loudness     | REAL  | Track loudness (dB) |
| valence      | REAL  | Spotify audio feature (0.0–1.0) |
| yt_views     | REAL  | YouTube total views |
| yt_likes     | REAL  | YouTube likes |
| yt_comments  | REAL  | YouTube comments |
| streams      | REAL  | Spotify total streams |

**Notes:**  
- Aggregations happen later in SQL views.  
- Built by `scripts/clean_spotify_youtube.py`, which drops rows without an artist or song and exact duplicate rows.  
- Stream and YouTube counts are NULL where the source has no value.

---

## **Other tables**

`scripts/stage_to_sqlite.py` also loads the remaining Pitchfork export CSVs from `data/interim/` unchanged.
No view uses them.

| Table             | Columns |
|-------------------|---------|
| pitchfork_artists | `reviewid`, `artist` |
| pitchfork_genres  | `reviewid`, `genre` |
| pitchfork_labels  | `reviewid`, `label` |
| pitchfork_years   | `reviewid`, `year` |

`dim_artist_stage` is a scratch table that `scripts/load_dim_artist.py` leaves behind while building `dim_artist`.

---

# 2. SQL Views (Semantic Layer)

These views provide a stable interface to the notebook and any future dashboards.
All of them are defined in `sql/dw/create_views.sql`.

---

## **vw_review_with_artist**

Expands each review into rows per artist and attaches match information.

**Purpose:**
- Normalises multi-artist reviews
- Connects to the artist dimension if available

| Column         | Notes |
|----------------|-------|
| reviewid       | From Pitchfork |
| title          | Album title |
| pub_year       | Year |
| pub_month      | Month (1–12) |
| score          | Review score |
| bridge_artist  | Artist from the bridge table |
| artist_spotify | Matched Spotify artist (`dim_artist.artist_spotify`); NULL when unmatched |
| match_type     | `exact_norm`, `jaccard_token`, `''` when unmatched, or NULL when the artist has no `dim_artist` row |
| match_conf     | Match confidence, 0–1 (`dim_artist.score`) |

---

## **vw_unmatched_artists**

A backlog of artists that failed Spotify matching.

| Column | Description |
|--------|-------------|
| artist | Bridge artist not matched |
| n_reviews | Number of Pitchfork reviews involving this artist |

**Use cases:**  
- Good starting point for improving the mapping system

---

## **vw_artist_coverage_by_year**

Spotify match coverage of Pitchfork artists, per publication year.

| Column | Meaning |
|--------|---------|
| pub_year | Review publication year |
| artists_total | Distinct bridge artists reviewed that year |
| artists_mapped | Of those, artists with a Spotify match in `dim_artist` |
| pct_mapped | `artists_mapped / artists_total`, rounded to 3 decimals (0–1) |

**Use cases:**  
- Shows whether matching quality drifts across publication years

---

## **vw_artist_summary**

Aggregates critic information per artist.
Only artists with a Spotify match are included, keyed by their Spotify name.

| Column | Meaning |
|--------|---------|
| artist | Spotify artist name (`artist_spotify`) |
| review_count | Total Pitchfork reviews |
| avg_score | Average review score |
| min_score | Lowest score |
| max_score | Highest score |
| first_review_year | First review |
| last_review_year | Most recent review |

---

## **vw_artist_streams**

Aggregates streaming data per artist.

| Column | Meaning |
|--------|---------|
| artist | Spotify artist name |
| track_count | Number of tracks in `spotify_youtube_clean` |
| total_streams | Sum of Spotify streams |
| avg_streams_per_track | Mean Spotify streams per track (tracks with no stream count are skipped) |
| total_yt_views | Sum of YouTube views |
| avg_yt_views_per_track | Mean YouTube views per track (tracks with no view count are skipped) |
| total_yt_likes | Sum of YouTube likes |
| total_yt_comments | Sum of YouTube comments |
| avg_danceability | Mean of Spotify audio feature |
| avg_energy | Mean energy |
| avg_valence | Mean valence |

---

## **vw_artist_critics_vs_streams**

Final combined dataset: one row per Spotify-matched artist, joining `vw_artist_summary` to
`vw_artist_streams` on the Spotify artist name. Columns keep the meaning they have in those views.

| Column | From |
|--------|------|
| artist | `vw_artist_summary` (Spotify artist name) |
| review_count | `vw_artist_summary` |
| avg_score | `vw_artist_summary` |
| min_score | `vw_artist_summary` |
| max_score | `vw_artist_summary` |
| first_review_year | `vw_artist_summary` |
| last_review_year | `vw_artist_summary` |
| track_count | `vw_artist_streams` |
| total_streams | `vw_artist_streams` |
| avg_streams_per_track | `vw_artist_streams` |
| total_yt_views | `vw_artist_streams` |
| avg_yt_views_per_track | `vw_artist_streams` |
| total_yt_likes | `vw_artist_streams` |
| total_yt_comments | `vw_artist_streams` |
| avg_danceability | `vw_artist_streams` |
| avg_energy | `vw_artist_streams` |
| avg_valence | `vw_artist_streams` |

**Notes:**  
- The join is a LEFT JOIN, so artists with no tracks in `spotify_youtube_clean` have NULL streaming columns.  
- No log-scaled columns are stored; the notebook and dashboard apply log scaling when plotting.  
- This is the view powering the notebook's scatter plot and the Streamlit dashboard.

---

# 3. Example Queries

Useful for dashboards or sanity checks.

```sql
SELECT *
FROM vw_unmatched_artists
ORDER BY n_reviews DESC
LIMIT 20;

SELECT artist, avg_score, total_streams
FROM vw_artist_critics_vs_streams
WHERE review_count >= 2
ORDER BY total_streams DESC;

SELECT *
FROM vw_artist_critics_vs_streams
WHERE avg_score >= 9.0
ORDER BY total_streams;
```
