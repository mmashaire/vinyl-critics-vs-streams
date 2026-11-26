# Vinyl: Critics vs Streams

This project explores whether artists with higher Pitchfork review scores also tend to have more Spotify and YouTube activity. It combines review and track-level listening data, conservatively matches artist names, and compares a few baseline models.

## What happens

1. Clean review and listening data.
2. Match artists across the sources and retain unresolved names for review.
3. Store the results and analytical views in a local SQLite warehouse.
4. Validate the warehouse and profile source size and matching coverage.
5. Explore critic scores and track-level streaming activity in reports, a notebook, and the dashboard.

The main pipeline is `scripts/run_pipeline.py`. It runs each step in order and stops if one fails.

## Current results and coverage

The modeling dataset has 282 artists. Results below use the same 57-artist test group:

| Model | R² |
| --- | ---: |
| Predict the average (simple baseline) | 0.000 |
| Linear regression | 0.322 |
| Random forest | 0.560 |

R² is a rough measure of how much the model explains differences between artists; higher is better. These results come from one small test group. They do not show that reviews cause listening activity or predict future success. More detail is in [the model card](reports/model_card.md) and [the metrics report](reports/metrics.json).

The latest local warehouse snapshot contains 18,389 reviews and 8,801 distinct review-artist names. Of those names, 657 (7.5%) are matched to streaming data; 2,363 of 19,465 review-artist rows (12.1%) are matched. These are different coverage measures: a frequently reviewed matched artist can account for many review-artist rows. The low coverage limits how broadly the joined analysis can be interpreted. The raw datasets and warehouse are not included in Git, so these counts may change when the pipeline is rebuilt; run the report below for current local figures.

The dashboard uses the warehouse's artist-level analysis view and distinguishes observed track-stream totals from monthly listeners. Its **Data Quality** page shows matching coverage by year and the most frequent unmatched names. Unmatched names can include grouping labels such as “various artists,” so the list is for triage, not an automatic match queue.

## Try it

The raw input files and SQLite database are not included in Git. You need local copies of the source files before you can rebuild the database or run the dashboard.

Set up Python and install the packages:

```bash
python -m venv .venv
```

Activate the environment, then install the project packages:

```bash
# Windows
.venv\Scripts\activate

# macOS or Linux
source .venv/bin/activate

python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
```

With the required input files in place, rebuild the database and check the project:

```bash
python scripts/run_pipeline.py
python -m pytest -q
```

To open the dashboard, first make sure `data/processed/vinyl_dw.sqlite` exists, then run:

```bash
python -m streamlit run dashboard.py
```

To inspect warehouse size and artist-matching coverage without changing the database:

```bash
python scripts/report_data_quality.py
python scripts/report_data_quality.py --top-unmatched 25 --out reports/data_quality.json
```

You can browse the notebook at `notebooks/01_critics_vs_streams.ipynb`, the Power BI report at `reports/vinyl_critics_vs_streams_dashboard.pbix`, or the saved results in `reports/` without rebuilding the database.

## Project files

- `scripts/`: data cleaning, matching, and database steps
- `models/`: feature building and model training
- `reports/`: saved results and model limitations
- `notebooks/`: analysis
- `tests/`: automated checks
- `scripts/report_data_quality.py`: read-only warehouse and artist-match coverage report

See [ARCHITECTURE.md](ARCHITECTURE.md) for the pipeline overview, [the data dictionary](docs/data_dictionary.md) for table descriptions, and [CONTRIBUTING.md](CONTRIBUTING.md) for contributor setup.
