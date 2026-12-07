# Architecture Overview

## Data Pipeline Flow

```mermaid
graph TD
    A[Raw Data Sources] --> B[Extract Pitchfork]
    A --> C[Clean Streaming Data]
    B --> D[Inspect Pitchfork]
    D --> E[Stage Reviews]
    E --> F[Bridge Extraction]
    F --> G[Build Artist Universe]
    G --> H[Entity Matching]
    A --> H
    H --> I[Load Reviews]
    I --> J[Load Dimension]
    J --> K[Finalize Warehouse]
    C --> K
    K --> L[Build Features]
    L --> M[Train Models]
    M --> N[Generate Reports]
    N --> O[Analysis Notebook]
    O --> P[Dashboard]

    subgraph "Data Sources"
        A1[Pitchfork SQLite Dump]
        A2[Spotify/YouTube CSVs]
        A
    end

    subgraph "ETL Pipeline (scripts/)"
        B
        C
        D
        E
        F
        G
        H
        I
        J
        K
    end

    subgraph "Modeling (models/)"
        L
        M
    end

    subgraph "Outputs (reports/, notebooks/)"
        N
        O
        P
    end

    style A fill:#e1f5fe
    style B fill:#f3e5f5
    style L fill:#e8f5e8
    style N fill:#fff3e0
```

## Component Details

### Data Sources
- **Pitchfork**: SQLite database export (~18K reviews)
- **Spotify/YouTube**: CSV files with streaming metrics and audio features

### ETL Pipeline Stages
1. **Extract Pitchfork** (`scripts/extract_pitchfork.py`): Exports SQLite to CSVs with SHA256 manifest
2. **Inspect Pitchfork** (`scripts/inspect_pitchfork.py`): Validates data quality
3. **Stage Reviews** (`scripts/stage_reviews.py`): Types review data and drops exact duplicate reviews and reviews with no artist name
4. **Bridge Extraction** (`scripts/make_review_artists_bridge.py`): Handles multi-artist reviews
5. **Build Artist Universe** (`scripts/build_artist_universe.py`): Aggregates bridge artists from `data/interim/pitchfork_review_artists.csv` into `data/processed/artist_universe.csv`
6. **Clean Streaming Data** (`scripts/clean_spotify_youtube.py`): Deduplicates and cleans streaming data
7. **Entity Matching** (`scripts/match_artists_offline.py`): Matches the artist universe to Spotify artist names in the local raw CSVs (exact normalized name, then token overlap) and writes `data/processed/artist_map.csv`
8. **Load Reviews** (`scripts/load_reviews_and_bridge.py`): Populates staging tables
9. **Load Dimension** (`scripts/load_dim_artist.py`): Creates unified artist dimension from `data/processed/artist_map.csv`
10. **Finalize** (`scripts/stage_to_sqlite.py` + `scripts/validate_dw.py`): Builds warehouse and enforces data contracts

Steps 1–7 only read and write files. The warehouse (`data/processed/vinyl_dw.sqlite`) is created in step 8, so earlier steps must not read from it.

### Data Quality Reporting

`scripts/report_data_quality.py` reads the finished warehouse without modifying it.
It summarizes source row counts, artist-name and review-row matching rates, matching
methods, coverage by year, and frequently occurring unmatched names. Unmatched names
can include grouping labels, so the ranked list is a triage aid rather than an
automatic matching queue.

### Data Warehouse Schema
- **Core Tables**: `pitchfork_reviews`, `pitchfork_review_artists`, `dim_artist`, `spotify_youtube_clean`
- **Views**: 6 semantic views for analysis (defined in `sql/dw/create_views.sql`): `vw_review_with_artist`, `vw_unmatched_artists`, `vw_artist_summary`, `vw_artist_streams`, `vw_artist_critics_vs_streams`, `vw_artist_coverage_by_year`

### Modeling Pipeline
- **Feature Engineering** (`models/build_features.py`): Creates 14-feature dataset
- **Model Training** (`models/train_baseline.py`): Compares critic-only, critic + audio, YouTube-only, and all-feature sets with linear regression and random forest, using repeated 5-fold cross-validation. Critic features alone explain little (R² ≤ 0.12); see [the model card](reports/model_card.md)

### Outputs
- **Reports**: Metrics, feature importance, predictions, model card
- **Notebook**: Exploratory analysis with visualizations
- **Dashboard**: Streamlit app (`dashboard.py`) for review, artist, prediction (including the feature-set comparison), and data-coverage exploration; artist comparisons use the warehouse analysis view

## Key Design Decisions

- **Idempotent Operations**: All scripts can be re-run safely with backups and changelogs
- **Data Contracts**: Explicit validation rules enforced at pipeline end
- **Conservative Matching**: Prioritizes accuracy over coverage in artist matching
- **Normalized Warehouse**: Kimball-style design for analytical flexibility
- **Defensive Coding**: Extensive error handling, logging, and validation

## Technology Stack

| Component | Technology |
|-----------|------------|
| Language | Python 3.10+ |
| Data Processing | Pandas |
| Database | SQLite |
| Machine Learning | Scikit-learn |
| Testing | Pytest |
| Code Quality | Black, Flake8, Isort |
| CI/CD | GitHub Actions |
| Visualization | Jupyter, Matplotlib, Seaborn, Power BI |

## Performance Characteristics

- **Pipeline Runtime**: ~5-10 minutes on modern hardware
- **Memory Usage**: < 2GB peak during processing
- **Data Volume**: ~18K reviews, 283 artists in the modeling set
- **Model Training**: about 2 minutes for the full feature-set comparison

## Maintenance & Safety

- **Backup Strategy**: Automatic DB backups with timestamps before mutations
- **Change Tracking**: Maintenance changelog table for all operations
- **Validation Gates**: Pipeline stops on data contract violations; CI rebuilds the warehouse from the committed staged CSVs and runs these checks on every push
- **Dry-Run Mode**: Available for testing changes without committing

## Future Extensions

- **Additional Data Sources**: Social media metrics, playlist data
- **Model Improvements**: Neural networks, hyperparameter tuning
- **Real-time Pipeline**: Event-driven updates vs batch processing
- **API Deployment**: REST endpoints for predictions
- **Advanced Matching**: ML-based entity resolution
