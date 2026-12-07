from __future__ import annotations

import json

import numpy as np
import pandas as pd
import pytest

from models import train_baseline


def _features_frame(row_count: int = 40) -> pd.DataFrame:
    """Synthetic artists whose streams depend on avg_score and on YouTube engagement."""
    rng = np.random.default_rng(0)
    critic_signal = rng.uniform(0, 10, row_count)
    youtube_signal = rng.uniform(0, 10, row_count)
    df = pd.DataFrame(
        {
            "artist": [f"Artist {index}" for index in range(row_count)],
            "total_streams": np.expm1(critic_signal + youtube_signal),
            "track_count": 10,
        }
    )
    for col in [*train_baseline.CRITIC_COLS, *train_baseline.AUDIO_COLS]:
        df[col] = rng.normal(size=row_count)
    df["avg_score"] = critic_signal
    # YouTube totals are in the billions, like the real data.
    for col in train_baseline.YOUTUBE_COLS:
        df[col] = youtube_signal * 1e9 + rng.normal(size=row_count) * 1e7
    return df


def test_main_compares_feature_sets_with_cross_validation(tmp_path, monkeypatch) -> None:
    feature_path = tmp_path / "model_features.csv"
    _features_frame().to_csv(feature_path, index=False)

    reports_dir = tmp_path / "reports"
    monkeypatch.setattr(train_baseline, "REPORTS_DIR", reports_dir)
    monkeypatch.setattr(
        "sys.argv",
        [
            "train_baseline.py",
            "--features",
            str(feature_path),
            "--seed",
            "7",
            "--cv-folds",
            "4",
            "--cv-repeats",
            "2",
            "--rf-trees",
            "5",
        ],
    )

    assert train_baseline.main() == 0

    metrics = json.loads((reports_dir / "metrics.json").read_text(encoding="utf-8"))
    r2 = {(m["feature_set"], m["model"]): m["r2_mean"] for m in metrics}

    assert set(r2) == {("none", "mean_baseline")} | {
        (feature_set, model)
        for feature_set in ("critic_only", "critic_and_audio", "youtube_only", "all_features")
        for model in ("linear_regression", "random_forest")
    }
    # Each subset sees only half of the signal; all features together see all of it.
    assert r2[("critic_only", "linear_regression")] < 0.8
    assert r2[("youtube_only", "linear_regression")] < 0.8
    # Without standardized inputs, billion-scale YouTube totals hide avg_score from the fit.
    assert r2[("all_features", "linear_regression")] > 0.95
    assert r2[("none", "mean_baseline")] < 0
    for metric in metrics:
        assert metric["n_rows"] == 40
        assert metric["cv_folds"] == 4
        assert metric["cv_repeats"] == 2
        assert metric["seed"] == 7

    for model in ("linear_regression", "random_forest"):
        predictions = pd.read_csv(reports_dir / f"predictions_top50_{model}.csv")
        assert list(predictions.columns) == ["artist", "y_true_log1p", "y_pred_log1p"]
        assert len(predictions) == 40
    assert not (reports_dir / "predictions_top50_mean_baseline.csv").exists()
    assert (reports_dir / "feature_importance.csv").exists()


def test_feature_sets_reject_missing_columns() -> None:
    with pytest.raises(RuntimeError, match="critic_only"):
        train_baseline.feature_sets(["artist", "total_streams", "avg_score"])
