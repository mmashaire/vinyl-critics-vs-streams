#!/usr/bin/env python3
"""
Measure how much different kinds of signal explain an artist's streaming scale.

The project asks whether critic reception relates to streaming. YouTube engagement
for the same tracks is another measure of popularity, so it gets its own feature
set: comparing the sets shows where the predictive power comes from.

- target: log1p(total_streams)
- feature sets: critic_only, critic_and_audio, youtube_only, all_features
- models: mean baseline, linear regression (standardized inputs), random forest
- evaluation: repeated k-fold cross-validation, reported as mean and spread
"""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.dummy import DummyRegressor
from sklearn.ensemble import RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LinearRegression
from sklearn.model_selection import KFold, RepeatedKFold, cross_val_predict, cross_validate
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler


DEFAULT_FEATURES = Path("data/processed/model_features.csv")
REPORTS_DIR = Path("reports")
TARGET = "total_streams"
TARGET_TRANSFORM = "log1p(total_streams)"

CRITIC_COLS = [
    "review_count",
    "avg_score",
    "min_score",
    "max_score",
    "first_review_year",
    "last_review_year",
]
AUDIO_COLS = ["avg_danceability", "avg_energy", "avg_valence"]
YOUTUBE_COLS = [
    "total_yt_views",
    "avg_yt_views_per_track",
    "total_yt_likes",
    "total_yt_comments",
]

# Named subsets. "all_features" is added at run time: every column except artist and target.
FEATURE_SETS = {
    "critic_only": CRITIC_COLS,
    "critic_and_audio": [*CRITIC_COLS, *AUDIO_COLS],
    "youtube_only": YOUTUBE_COLS,
}
ALL_FEATURES = "all_features"


@dataclass
class CVMetrics:
    feature_set: str
    model: str
    n_rows: int
    n_features: int
    cv_folds: int
    cv_repeats: int
    seed: int
    target_transform: str
    r2_mean: float
    r2_std: float
    rmse_mean: float
    mae_mean: float


def feature_sets(columns: list[str]) -> dict[str, list[str]]:
    """Resolve the named feature sets against the columns of a features CSV."""
    available = [c for c in columns if c not in ("artist", TARGET)]
    sets: dict[str, list[str]] = {}
    for name, cols in FEATURE_SETS.items():
        missing = [c for c in cols if c not in available]
        if missing:
            raise RuntimeError(f"Feature set '{name}' needs missing columns: {missing}")
        sets[name] = cols
    sets[ALL_FEATURES] = available
    return sets


def make_models(seed: int, rf_trees: int, rf_max_depth: int | None) -> dict[str, Pipeline]:
    # Scaling does not change what OLS can fit, but without it the solver effectively
    # ignored small-scale features (scores, years) next to YouTube totals in the billions.
    return {
        "linear_regression": Pipeline(
            steps=[
                ("impute", SimpleImputer(strategy="median")),
                ("scale", StandardScaler()),
                ("model", LinearRegression()),
            ]
        ),
        "random_forest": Pipeline(
            steps=[
                ("impute", SimpleImputer(strategy="median")),
                (
                    "model",
                    RandomForestRegressor(
                        n_estimators=rf_trees,
                        max_depth=rf_max_depth,
                        random_state=seed,
                        n_jobs=-1,
                    ),
                ),
            ]
        ),
    }


def cross_validate_model(estimator, X: pd.DataFrame, y: np.ndarray, cv) -> dict[str, float]:
    scores = cross_validate(
        estimator,
        X,
        y,
        cv=cv,
        scoring=("r2", "neg_root_mean_squared_error", "neg_mean_absolute_error"),
    )
    return {
        "r2_mean": float(np.mean(scores["test_r2"])),
        "r2_std": float(np.std(scores["test_r2"])),
        "rmse_mean": float(-np.mean(scores["test_neg_root_mean_squared_error"])),
        "mae_mean": float(-np.mean(scores["test_neg_mean_absolute_error"])),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument(
        "--features", type=Path, default=DEFAULT_FEATURES, help="CSV from build_features.py"
    )
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--cv-folds", type=int, default=5)
    ap.add_argument("--cv-repeats", type=int, default=10)
    ap.add_argument("--rf-trees", type=int, default=300)
    ap.add_argument("--rf-max-depth", type=int, default=None)
    args = ap.parse_args()

    if not args.features.exists():
        raise FileNotFoundError(
            f"Missing features CSV: {args.features} (run models/build_features.py first)"
        )

    df = pd.read_csv(args.features)

    if "artist" not in df.columns:
        raise RuntimeError("Expected 'artist' column in features CSV.")
    if TARGET not in df.columns:
        raise RuntimeError(f"Expected '{TARGET}' column in features CSV.")

    # Target: log1p(total_streams) to reduce skew
    y = np.log1p(df[TARGET].astype(float).to_numpy())
    sets = feature_sets(df.columns.tolist())
    cv = RepeatedKFold(n_splits=args.cv_folds, n_repeats=args.cv_repeats, random_state=args.seed)

    results: list[CVMetrics] = []

    def record(feature_set: str, model_name: str, n_features: int, scores: dict) -> None:
        results.append(
            CVMetrics(
                feature_set=feature_set,
                model=model_name,
                n_rows=len(df),
                n_features=n_features,
                cv_folds=args.cv_folds,
                cv_repeats=args.cv_repeats,
                seed=args.seed,
                target_transform=TARGET_TRANSFORM,
                **scores,
            )
        )
        print(
            f"[ok] {feature_set:17s} {model_name:18s} "
            f"R2={scores['r2_mean']:+.3f} (sd {scores['r2_std']:.3f})  "
            f"RMSE={scores['rmse_mean']:.3f}  MAE={scores['mae_mean']:.3f}"
        )

    # The mean baseline ignores features, so it is evaluated once.
    baseline = cross_validate_model(DummyRegressor(strategy="mean"), df[sets[ALL_FEATURES]], y, cv)
    record("none", "mean_baseline", 0, baseline)

    for set_name, cols in sets.items():
        for model_name, model in make_models(args.seed, args.rf_trees, args.rf_max_depth).items():
            record(set_name, model_name, len(cols), cross_validate_model(model, df[cols], y, cv))

    REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    (REPORTS_DIR / "metrics.json").write_text(
        json.dumps([asdict(m) for m in results], indent=2),
        encoding="utf-8",
    )
    print(f"[ok] wrote {REPORTS_DIR / 'metrics.json'}")

    # Per-artist predictions and feature importance use all features. Predictions are
    # out-of-fold: each artist is predicted by a model that did not train on it.
    all_cols = sets[ALL_FEATURES]
    X_all = df[all_cols]
    oof_cv = KFold(n_splits=args.cv_folds, shuffle=True, random_state=args.seed)
    fi_rows: list[dict] = []

    for model_name, model in make_models(args.seed, args.rf_trees, args.rf_max_depth).items():
        preds = cross_val_predict(model, X_all, y, cv=oof_cv)
        pred_df = pd.DataFrame(
            {"artist": df["artist"].astype(str), "y_true_log1p": y, "y_pred_log1p": preds}
        ).sort_values("y_true_log1p", ascending=False)
        pred_df.head(50).to_csv(REPORTS_DIR / f"predictions_top50_{model_name}.csv", index=False)

        model.fit(X_all, y)
        fitted = model.named_steps["model"]
        # Linear: coefficients per standard deviation of each feature. Forest: impurity importance.
        weights = fitted.coef_ if hasattr(fitted, "coef_") else fitted.feature_importances_
        fi_rows += [
            {"model": model_name, "feature": f, "importance": float(w)}
            for f, w in zip(all_cols, weights)
        ]

    fi = pd.DataFrame(fi_rows).sort_values(["model", "importance"], ascending=[True, False])
    fi.to_csv(REPORTS_DIR / "feature_importance.csv", index=False)
    print(f"[ok] wrote predictions and {REPORTS_DIR / 'feature_importance.csv'}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
