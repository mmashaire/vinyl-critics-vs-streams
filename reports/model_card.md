# Model Card — Critic Signals vs Streaming Scale

## Objective
Measure how much critic reception explains an artist's streaming scale, and compare it
with other signals.

**Target:** `log1p(total_streams)`  
**Data source:** `vw_artist_critics_vs_streams` (SQLite warehouse)

## Intended Use
- Show whether critic signals explain a meaningful share of streaming variance, and how
  that compares with audio features and YouTube engagement.
- Provide a baseline for future modeling (e.g., adding genre signals, playlist exposure proxies).

Not intended for:
- Causal claims (“reviews cause streams”)
- Production forecasting

## Data
Row unit: **artist**  
Filters used in feature build:
- `review_count >= 2`
- `track_count >= 5`

This leaves 283 artists. The streaming source has up to 10 tracks per artist (281 of the
283 have exactly 10), so `total_streams` is the sum over those tracks, not an all-time total.

## Feature sets
| Feature set | Columns |
| --- | --- |
| `critic_only` | `review_count`, `avg_score`, `min_score`, `max_score`, `first_review_year`, `last_review_year` |
| `critic_and_audio` | critic columns + `avg_danceability`, `avg_energy`, `avg_valence` |
| `youtube_only` | `total_yt_views`, `avg_yt_views_per_track`, `total_yt_likes`, `total_yt_comments` |
| `all_features` | every column above + `track_count` |

YouTube engagement measures the same tracks' popularity on another platform. It is kept in
its own set because a model that leans on it shows that popularity predicts popularity, not
that critics matter.

## Models
- Mean baseline (predicts the training-fold average)
- Linear regression on standardized features
- Random forest regressor (300 trees)

Standardizing does not change what a linear model can fit, but it matters numerically here:
without it, the solver effectively ignored scores and years next to YouTube totals in the
billions, and the all-features linear model scored exactly the same as the YouTube-only one.

## Evaluation
Each feature set and model is scored with 5-fold cross-validation repeated 10 times
(seed 42). `reports/metrics.json` records the mean and standard deviation of R², and the
mean RMSE and MAE, for each combination. This replaces an earlier single 80/20 split: with a
fold-to-fold R² standard deviation of about 0.1, one 57-artist test set could not tell close
results apart.

Other outputs use the all-features models:
- `predictions_top50_*.csv`: out-of-fold predictions (each artist predicted by a model that
  did not train on it) for the 50 most-streamed artists.
- `feature_importance.csv`: fitted on all rows. Linear values are coefficients per standard
  deviation of each feature; random-forest values are impurity importances. YouTube totals
  and per-track averages are nearly collinear (most artists have exactly 10 tracks), so their
  linear coefficients offset each other and should not be read one at a time.

## Results
| Feature set | Linear regression R² | Random forest R² |
| --- | ---: | ---: |
| `critic_only` | 0.10 ± 0.11 | 0.03 ± 0.13 |
| `critic_and_audio` | 0.08 ± 0.12 | 0.12 ± 0.10 |
| `youtube_only` | 0.37 ± 0.08 | 0.47 ± 0.11 |
| `all_features` | 0.40 ± 0.11 | 0.57 ± 0.11 |

The mean baseline scores −0.02 ± 0.02.

- On its own, each of average, lowest and highest score and review count scores below zero.
  The rank correlation between average score and streams is −0.04 (p = 0.46).
- The small critic-side signal is timing: first and last review year each have a rank
  correlation of about 0.3 with streams, consistent with streaming data that favors recent music.
- Most of the all-features result comes from YouTube engagement; YouTube likes carry over
  half of the random forest's importance.

## Limitations
- Streaming metrics reflect platform dynamics (playlisting, algorithmic exposure), not only taste/quality.
- Selection: only 7.5% of Pitchfork artist names match the streaming data, and matched
  artists are ones popular enough to appear in it. Results may not hold for less-streamed artists.
- Feature set is incomplete (no marketing spend, tour activity, social media, playlist adds).

## Ethical Considerations
- **Bias in Critic Data**: Pitchfork reviews may reflect cultural biases in music criticism, potentially underrepresenting certain genres or artists.
- **Data Privacy**: Ensure all data sources comply with privacy regulations; no personal user data is used here.
- **Fair Representation**: Models should not reinforce stereotypes about "critic-approved" vs. "popular" music; this is exploratory only.

## Leakage / Integrity Notes
- YouTube engagement is a second measure of the same popularity the target measures. It is
  reported as its own feature set rather than presented as part of a critic-based model.
- The model predicts scale, not future growth; this is cross-sectional.

## Next Improvements
- Add time-windowed targets (streams within N years after first review)
- Add genre/label features (the warehouse already has `pitchfork_genres` and `pitchfork_labels`)
- Improve artist-match coverage, which limits every result above
- Add calibration plots / residual diagnostics
