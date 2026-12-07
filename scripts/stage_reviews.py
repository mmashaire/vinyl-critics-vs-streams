from pathlib import Path

import pandas as pd

SRC = Path("data/interim/pitchfork_reviews.csv")
OUT = Path("data/interim/pitchfork_reviews_typed.csv")


def stage_reviews(df: pd.DataFrame) -> pd.DataFrame:
    """Type, de-duplicate and validate raw Pitchfork reviews.

    The raw export repeats a few reviews as identical rows; those copies are dropped.
    A review ID that appears with different content is ambiguous, so it stops the run.
    Reviews without an artist name cannot be attributed to an artist, so they are dropped.
    """
    df = df.drop_duplicates().copy()

    conflicting = df.loc[df["reviewid"].duplicated(keep=False), "reviewid"].unique()
    if len(conflicting):
        raise ValueError(
            f"{len(conflicting)} review IDs appear with different content: "
            f"{sorted(conflicting.tolist())[:10]}"
        )

    has_artist = df["artist"].fillna("").astype(str).str.strip() != ""
    df = df[has_artist].copy()

    # Convert strings → datetime; invalids become NaT so we can count them
    df["pub_date"] = pd.to_datetime(df["pub_date"], errors="coerce")

    # Enforce compact, explicit dtypes (saves space; prevents silent float/int drift)
    df["best_new_music"] = df["best_new_music"].astype("int8")
    df["pub_year"] = df["pub_year"].astype("int16")
    df["pub_month"] = df["pub_month"].astype("int8")
    df["pub_day"] = df["pub_day"].astype("int8")
    df["score"] = df["score"].astype("float32")

    # Guardrails: Pitchfork scores are 0.0–10.0
    bad = df[(df["score"] < 0) | (df["score"] > 10) | (df["score"].isna())]
    if len(bad):
        raise ValueError(f"Score domain violated on {len(bad)} rows")

    return df.reset_index(drop=True)


def main() -> None:
    raw = pd.read_csv(SRC)
    df = stage_reviews(raw)

    n_duplicates = int(raw.duplicated().sum())
    n_without_artist = len(raw) - n_duplicates - len(df)
    print(f"[check] dropped {n_duplicates} exact duplicate rows")
    print(f"[check] dropped {n_without_artist} rows without an artist name")
    print(f"[check] null pub_date after parse: {df['pub_date'].isna().sum()}")

    df.to_csv(OUT, index=False)
    print(f"[ok] wrote {OUT} with {len(df):,} rows")


if __name__ == "__main__":
    main()
