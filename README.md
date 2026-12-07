# Vinyl: Critics vs Streams

Do artists that Pitchfork rates highly also get more Spotify streams? This project joins Pitchfork album reviews to Spotify and YouTube track data, matches artist names conservatively, and measures how much critic reception explains streaming activity compared with other signals.

## What we found

For the 283 artists in the modeling set, **critic scores do not explain streaming totals.** The rank correlation between an artist's average Pitchfork score and their Spotify streams is −0.04 (p = 0.46), and models that see only critic information barely beat predicting the average for every artist.

Mean R² from 5-fold cross-validation repeated 10 times, ± the standard deviation across folds:

| Features the model sees | Linear regression | Random forest |
| --- | ---: | ---: |
| Critic reviews only | 0.10 ± 0.11 | 0.03 ± 0.13 |
| Critic reviews + audio features | 0.08 ± 0.12 | 0.12 ± 0.10 |
| YouTube engagement only | 0.37 ± 0.08 | 0.47 ± 0.11 |
| All features | 0.40 ± 0.11 | 0.57 ± 0.11 |

R² is a rough measure of how much of the difference between artists a model explains: 1 is perfect, and 0 is no better than predicting the average (a mean baseline scores −0.02).

- **Score features carry no signal.** Average, lowest and highest score and review count each do no better than the average on their own.
- **The small signal in critic data is timing.** Artists Pitchfork reviewed more recently have more streams (rank correlation about 0.3 for first and last review year), which fits streaming data that leans toward recent music.
- **YouTube engagement explains most of what the models capture.** It measures the same tracks' popularity on another platform, so it is a reference point, not evidence about critics. The all-features random forest leans mostly on YouTube likes.

These are associations within a matched sample, not evidence that reviews cause or prevent listening. The [model card](reports/model_card.md) covers the method and its limitations, and the dashboard's **Predictions** page charts the comparison.

## What happens

1. Clean review and listening data, removing duplicate reviews and reviews with no artist name.
2. Match artists across the sources and retain unresolved names for review.
3. Store the results and analytical views in a local SQLite warehouse.
4. Validate the warehouse and profile source size and matching coverage.
5. Compare feature sets with repeated cross-validation, and explore the results in reports, a notebook, and the dashboard.

The main pipeline is `scripts/run_pipeline.py`. It runs each step in order and stops if one fails.

## Data coverage

The warehouse holds 18,387 reviews and 8,801 distinct review-artist names. Of those names, 657 (7.5%) are matched to streaming data; 2,363 of 19,465 review-artist rows (12.1%) are matched. These are different coverage measures: a frequently reviewed matched artist can account for many review-artist rows. The modeling set keeps matched artists with at least two reviews and five tracks.

Low coverage limits how broadly the results can be read. Matched artists are ones popular enough to appear in the streaming dataset, and that dataset has up to 10 tracks per artist, so "streams" means the sum over those tracks, not an all-time total or monthly listeners.

The dashboard's **Data Quality** page shows matching coverage by year and the most frequent unmatched names. Unmatched names can include grouping labels such as “various artists,” so the list is for triage, not an automatic match queue.

## Try it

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

The raw downloads are not in Git, but the repository includes the staged CSVs and the artist map, so you can build the warehouse without them. This takes a few seconds and ends with the data-contract checks:

```bash
python scripts/run_pipeline.py --from load_reviews_and_bridge
```

If you have the raw source files in `data/raw/`, run the full pipeline instead:

```bash
python scripts/run_pipeline.py
```

Check the project:

```bash
python -m pytest -q
```

Rerun the feature-set comparison. It takes about two minutes and rewrites the files in `reports/`:

```bash
python models/build_features.py
python models/train_baseline.py
```

Open the dashboard:

```bash
python -m streamlit run dashboard.py
```

Inspect warehouse size and artist-matching coverage without changing the database:

```bash
python scripts/report_data_quality.py
python scripts/report_data_quality.py --top-unmatched 25 --out reports/data_quality.json
```

You can browse the notebook at `notebooks/01_critics_vs_streams.ipynb`, the Power BI report at `reports/vinyl_critics_vs_streams_dashboard.pbix`, or the saved results in `reports/` without building anything.

## Project files

- `scripts/`: data cleaning, matching, and database steps
- `models/`: feature building and the feature-set comparison
- `reports/`: saved results and model limitations
- `notebooks/`: analysis
- `tests/`: automated checks
- `scripts/report_data_quality.py`: read-only warehouse and artist-match coverage report

See [ARCHITECTURE.md](ARCHITECTURE.md) for the pipeline overview, [the data dictionary](docs/data_dictionary.md) for table descriptions, and [CONTRIBUTING.md](CONTRIBUTING.md) for contributor setup.
