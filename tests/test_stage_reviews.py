from __future__ import annotations

import pandas as pd
import pytest

from scripts.stage_reviews import stage_reviews


def _review(reviewid: int, artist: str | None = "artist", score: float = 7.0) -> dict:
    return {
        "reviewid": reviewid,
        "title": "album",
        "artist": artist,
        "score": score,
        "best_new_music": 0,
        "pub_date": "2006-10-10",
        "pub_day": 10,
        "pub_month": 10,
        "pub_year": 2006,
    }


def test_stage_reviews_drops_exact_duplicates_and_artistless_rows() -> None:
    raw = pd.DataFrame(
        [
            _review(1),
            _review(1),
            _review(2, artist=None),
            _review(3, artist="   "),
            _review(4),
        ]
    )

    staged = stage_reviews(raw)

    assert staged["reviewid"].tolist() == [1, 4]
    assert staged["score"].dtype == "float32"
    assert str(staged["pub_date"].dtype).startswith("datetime64")


def test_stage_reviews_rejects_conflicting_duplicate_ids() -> None:
    raw = pd.DataFrame([_review(1, score=7.0), _review(1, score=8.0)])

    with pytest.raises(ValueError, match="different content"):
        stage_reviews(raw)


def test_stage_reviews_rejects_scores_outside_range() -> None:
    raw = pd.DataFrame([_review(1, score=11.0)])

    with pytest.raises(ValueError, match="Score domain"):
        stage_reviews(raw)
