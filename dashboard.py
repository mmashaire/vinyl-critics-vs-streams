"""Explore Pitchfork reviews, streaming activity, and warehouse coverage."""

from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from scripts.report_data_quality import build_data_quality_report


PROJECT_ROOT = Path(__file__).resolve().parent
DATABASE_PATH = PROJECT_ROOT / "data" / "processed" / "vinyl_dw.sqlite"

FEATURE_SET_LABELS = {
    "critic_only": "Critic reviews only",
    "critic_and_audio": "Critic reviews + audio features",
    "youtube_only": "YouTube engagement only",
    "all_features": "All features",
}
MODEL_LABELS = {
    "linear_regression": "Linear regression",
    "random_forest": "Random forest",
}

st.set_page_config(
    page_title="Vinyl Critics vs Streams",
    page_icon="🎵",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data
def load_data() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, dict[str, Any]]:
    """Load dashboard datasets from the warehouse's analytical views."""
    if not DATABASE_PATH.exists():
        st.error("Database not found. Please run the ETL pipeline first.")
        st.stop()

    with closing(sqlite3.connect(str(DATABASE_PATH))) as connection:
        artists_df = pd.read_sql_query(
            """
            SELECT
                artist AS artist_name,
                review_count,
                avg_score AS avg_critic_score,
                min_score,
                max_score,
                first_review_year,
                last_review_year,
                track_count,
                total_streams AS streams_total,
                avg_streams_per_track,
                total_yt_views,
                total_yt_likes,
                total_yt_comments,
                avg_danceability,
                avg_energy,
                avg_valence
            FROM vw_artist_critics_vs_streams
            ORDER BY artist
            """,
            connection,
        )
        reviews_df = pd.read_sql_query(
            """
            SELECT
                reviewid AS review_id,
                title,
                artist,
                score,
                best_new_music AS bnm,
                pub_year
            FROM pitchfork_reviews
            ORDER BY pub_year, reviewid
            """,
            connection,
        )

    predictions_df = _load_predictions()
    quality_report = build_data_quality_report(DATABASE_PATH)
    return artists_df, reviews_df, predictions_df, quality_report


@st.cache_data
def load_feature_set_metrics() -> pd.DataFrame:
    """Load cross-validated scores per feature set and model from the metrics report."""
    metrics_path = PROJECT_ROOT / "reports" / "metrics.json"
    if not metrics_path.exists():
        return pd.DataFrame()

    metrics = pd.DataFrame(json.loads(metrics_path.read_text(encoding="utf-8")))
    required_columns = {"feature_set", "model", "r2_mean", "r2_std"}
    if not required_columns.issubset(metrics.columns):
        return pd.DataFrame()

    metrics = metrics[
        metrics["feature_set"].isin(FEATURE_SET_LABELS)
        & metrics["model"].isin(MODEL_LABELS)
    ].copy()
    metrics["feature_set_label"] = metrics["feature_set"].map(FEATURE_SET_LABELS)
    metrics["model_label"] = metrics["model"].map(MODEL_LABELS)
    return metrics


def _load_predictions() -> pd.DataFrame:
    prediction_frames = []
    prediction_files = (
        ("predictions_top50_linear_regression.csv", "linear_regression"),
        ("predictions_top50_random_forest.csv", "random_forest"),
    )
    required_columns = {"artist", "y_true_log1p", "y_pred_log1p"}

    for filename, model_name in prediction_files:
        prediction_path = PROJECT_ROOT / "reports" / filename
        if not prediction_path.exists():
            continue

        model_df = pd.read_csv(prediction_path)
        if not required_columns.issubset(model_df.columns):
            continue

        model_df["actual_streams"] = np.expm1(model_df["y_true_log1p"])
        model_df["predicted_streams"] = np.expm1(model_df["y_pred_log1p"])
        model_df["prediction_error"] = (
            model_df["predicted_streams"] - model_df["actual_streams"]
        )
        model_df["model_used"] = model_name
        prediction_frames.append(
            model_df[
                [
                    "artist",
                    "predicted_streams",
                    "actual_streams",
                    "prediction_error",
                    "model_used",
                ]
            ].rename(columns={"artist": "artist_name"})
        )

    columns = [
        "artist_name",
        "predicted_streams",
        "actual_streams",
        "prediction_error",
        "model_used",
    ]
    if not prediction_frames:
        return pd.DataFrame(columns=columns)
    return pd.concat(prediction_frames, ignore_index=True)


artists_df, reviews_df, predictions_df, quality_report = load_data()
matching = quality_report["artist_matching"]

st.sidebar.title("Vinyl: Critics vs Streams")
page = st.sidebar.radio(
    "Navigate",
    [
        "Overview",
        "Artist Explorer",
        "Review Analysis",
        "Data Quality",
        "Predictions",
        "About",
    ],
)
st.sidebar.markdown("---")
st.sidebar.metric("Matched artists in analysis", f"{len(artists_df):,}")
st.sidebar.metric("Pitchfork reviews", f"{len(reviews_df):,}")
average_score = reviews_df["score"].mean()
st.sidebar.metric(
    "Average critic score",
    f"{average_score:.1f}" if pd.notna(average_score) else "N/A",
)


if page == "Overview":
    st.title("Vinyl: Critics vs Streams")
    st.markdown(
        """
        Explore how Pitchfork review scores relate to Spotify track-stream totals.
        The analysis uses curated artist mappings and aggregated warehouse views;
        associations here are descriptive, not evidence that reviews cause streams.
        """
    )

    total_streams = artists_df["streams_total"].sum()
    coverage_rate = matching["artist_match_rate"]
    col1, col2, col3 = st.columns(3)
    col1.metric(
        "Pitchfork artist names matched",
        f"{matching['artists_mapped']:,} / {matching['artists_total']:,}",
        f"{coverage_rate:.1%}" if coverage_rate is not None else "N/A",
    )
    col2.metric("Pitchfork reviews", f"{len(reviews_df):,}")
    col3.metric("Observed Spotify track streams", f"{total_streams:,.0f}")

    st.subheader("Critic scores and streaming activity")
    scatter_data = artists_df.dropna(
        subset=["avg_critic_score", "streams_total", "track_count"]
    )
    scatter_data = scatter_data[scatter_data["streams_total"] > 0]
    if scatter_data.empty:
        st.info("No matched artists with streaming observations are available.")
    else:
        fig = px.scatter(
            scatter_data,
            x="avg_critic_score",
            y="streams_total",
            size="track_count",
            hover_name="artist_name",
            log_y=True,
            title="Average Pitchfork Score vs Spotify Track Streams",
            labels={
                "avg_critic_score": "Average Pitchfork score",
                "streams_total": "Spotify streams across tracks (log scale)",
                "track_count": "Tracks",
            },
        )
        fig.update_layout(height=520)
        st.plotly_chart(fig, width="stretch")

        correlation_data = scatter_data[
            ["avg_critic_score", "streams_total"]
        ].copy()
        correlation_data["log1p_streams"] = np.log1p(
            correlation_data["streams_total"]
        )
        correlation = correlation_data["avg_critic_score"].corr(
            correlation_data["log1p_streams"]
        )
        st.caption(
            f"Pearson correlation between average score and log1p(streams): "
            f"{correlation:.3f}. Streaming totals are track aggregates, not "
            "monthly listener counts."
        )

elif page == "Artist Explorer":
    st.title("Artist Explorer")
    st.caption(
        "Streaming values aggregate track-level observations in this dataset; "
        "they are not monthly listeners."
    )

    min_streams = st.number_input(
        "Minimum observed Spotify streams",
        min_value=0,
        value=0,
        step=1_000_000,
    )
    sort_by = st.selectbox(
        "Sort by",
        [
            "Spotify streams",
            "Average critic score",
            "Average streams per track",
            "Review count",
        ],
    )
    sort_columns = {
        "Spotify streams": "streams_total",
        "Average critic score": "avg_critic_score",
        "Average streams per track": "avg_streams_per_track",
        "Review count": "review_count",
    }

    filtered_artists = artists_df[
        artists_df["streams_total"].fillna(-1) >= min_streams
    ].sort_values(sort_columns[sort_by], ascending=False, na_position="last")
    st.caption(
        f"{artists_df['streams_total'].isna().sum():,} matched artists have no "
        "streaming rows in this dataset."
    )

    display_columns = [
        "artist_name",
        "review_count",
        "avg_critic_score",
        "track_count",
        "streams_total",
        "avg_streams_per_track",
    ]
    st.dataframe(
        filtered_artists[display_columns].head(50).style.format(
            {
                "review_count": "{:,.0f}",
                "avg_critic_score": "{:.1f}",
                "track_count": "{:,.0f}",
                "streams_total": "{:,.0f}",
                "avg_streams_per_track": "{:,.0f}",
            },
            na_rep="N/A",
        ),
        width="stretch",
        hide_index=True,
    )

    top_artists = filtered_artists.dropna(subset=["streams_total"]).head(20)
    if not top_artists.empty:
        fig = px.bar(
            top_artists.sort_values("streams_total"),
            x="streams_total",
            y="artist_name",
            orientation="h",
            title="Artists by observed Spotify track streams",
            labels={
                "streams_total": "Spotify streams across tracks",
                "artist_name": "Artist",
            },
        )
        fig.update_layout(height=600)
        st.plotly_chart(fig, width="stretch")

elif page == "Review Analysis":
    st.title("Review Analysis")

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Critic score distribution")
        fig = px.histogram(
            reviews_df,
            x="score",
            nbins=20,
            labels={"score": "Pitchfork score", "count": "Reviews"},
        )
        st.plotly_chart(fig, width="stretch")

    with col2:
        st.subheader("Average score by publication year")
        yearly_scores = (
            reviews_df.dropna(subset=["pub_year", "score"])
            .groupby("pub_year", as_index=False)
            .agg(avg_score=("score", "mean"), review_count=("review_id", "count"))
        )
        fig = px.line(
            yearly_scores,
            x="pub_year",
            y="avg_score",
            markers=True,
            hover_data=["review_count"],
            labels={
                "pub_year": "Publication year",
                "avg_score": "Average score",
                "review_count": "Reviews",
            },
        )
        st.plotly_chart(fig, width="stretch")

    bnm_reviews = reviews_df.dropna(subset=["bnm", "score"]).copy()
    if not bnm_reviews.empty:
        bnm_reviews["review_type"] = bnm_reviews["bnm"].map(
            {0: "Other review", 1: "Best New Music"}
        )
        bnm_stats = (
            bnm_reviews.groupby("review_type", as_index=False)
            .agg(avg_score=("score", "mean"), review_count=("review_id", "count"))
        )
        st.subheader("Best New Music and critic scores")
        fig = px.bar(
            bnm_stats,
            x="review_type",
            y="avg_score",
            color="review_count",
            labels={
                "review_type": "Review category",
                "avg_score": "Average score",
                "review_count": "Reviews",
            },
        )
        st.plotly_chart(fig, width="stretch")

elif page == "Data Quality":
    st.title("Data Quality & Coverage")
    st.caption(
        "Coverage describes artist-name matching in this dataset. Low coverage "
        "limits how broadly critic and streaming metrics can be compared."
    )

    source_counts = quality_report["source_row_counts"]
    count_columns = st.columns(len(source_counts))
    for column, (source, count) in zip(count_columns, source_counts.items()):
        column.metric(source.replace("_", " ").title(), f"{count:,}")

    col1, col2 = st.columns(2)
    artist_rate = matching["artist_match_rate"]
    row_rate = matching["review_artist_row_match_rate"]
    col1.metric(
        "Distinct artist names matched",
        f"{matching['artists_mapped']:,} / {matching['artists_total']:,}",
        f"{artist_rate:.1%}" if artist_rate is not None else "N/A",
    )
    col2.metric(
        "Review–artist rows matched",
        f"{matching['review_artist_rows_mapped']:,} / "
        f"{matching['review_artist_rows_total']:,}",
        f"{row_rate:.1%}" if row_rate is not None else "N/A",
    )

    st.subheader("Artist matching by publication year")
    coverage_df = pd.DataFrame(quality_report["coverage_by_year"])
    if coverage_df.empty:
        st.info("No year-level coverage data is available.")
    else:
        coverage_df["match_rate_pct"] = coverage_df["match_rate"] * 100
        fig = px.bar(
            coverage_df,
            x="year",
            y="match_rate_pct",
            hover_data=["artists_total", "artists_mapped"],
            labels={
                "year": "Publication year",
                "match_rate_pct": "Matched artist names (%)",
                "artists_total": "Artist names",
                "artists_mapped": "Matched names",
            },
        )
        fig.update_yaxes(range=[0, 100])
        st.plotly_chart(fig, width="stretch")

    method_counts = matching["mapped_artists_by_method"]
    if method_counts:
        st.subheader("Mapped artists by match method")
        st.dataframe(
            pd.DataFrame(
                [
                    {"Match method": method, "Artists": count}
                    for method, count in method_counts.items()
                ]
            ),
            hide_index=True,
            width="stretch",
        )

    st.subheader("Highest-frequency unmatched names")
    st.caption(
        "Some entries are grouping labels (for example, 'various artists'), "
        "so review this list before treating names as match candidates."
    )
    unmatched_df = pd.DataFrame(
        quality_report["highest_review_count_unmatched_names"]
    ).rename(columns={"artist": "Unmatched name", "review_count": "Review count"})
    st.dataframe(unmatched_df, hide_index=True, width="stretch")

elif page == "Predictions":
    st.title("Model Predictions")

    st.subheader("What explains streaming totals?")
    feature_set_metrics = load_feature_set_metrics()
    if feature_set_metrics.empty:
        st.info("No cross-validated metrics found. Run models/train_baseline.py first.")
    else:
        dark_theme = st.context.theme.type == "dark"
        model_colors = {
            "Linear regression": "#338ced" if dark_theme else "#257de0",
            "Random forest": "#e76624" if dark_theme else "#f47230",
        }
        fig = px.bar(
            feature_set_metrics,
            x="r2_mean",
            y="feature_set_label",
            color="model_label",
            error_x="r2_std",
            orientation="h",
            barmode="group",
            category_orders={
                "feature_set_label": list(FEATURE_SET_LABELS.values()),
                "model_label": list(MODEL_LABELS.values()),
            },
            color_discrete_map=model_colors,
            hover_name="feature_set_label",
            hover_data={"r2_mean": ":.3f", "r2_std": ":.3f", "feature_set_label": False},
            labels={
                "r2_mean": "Mean R² across folds",
                "r2_std": "Standard deviation",
                "feature_set_label": "",
                "model_label": "Model",
            },
        )
        fig.add_vline(x=0, line_width=1, line_color="#8c8c8c")
        fig.update_yaxes(autorange="reversed")
        fig.update_layout(
            height=360,
            barcornerradius=4,
            bargap=0.3,
            bargroupgap=0.08,
            legend={"title": None, "orientation": "h", "yanchor": "bottom", "y": 1.04, "x": 0},
            margin={"t": 40},
        )
        st.plotly_chart(fig, width="stretch")

        first = feature_set_metrics.iloc[0]
        st.caption(
            f"Mean R² from {int(first['cv_folds'])}-fold cross-validation repeated "
            f"{int(first['cv_repeats'])} times on {int(first['n_rows'])} artists; whiskers "
            "show ±1 standard deviation across folds. An R² of 0 is no better than "
            "predicting the average. YouTube engagement measures the same tracks' "
            "popularity on another platform, so it is a reference point, not a critic signal."
        )
        with st.expander("Show as table"):
            st.dataframe(
                feature_set_metrics[
                    ["feature_set_label", "model_label", "r2_mean", "r2_std", "rmse_mean"]
                ].rename(
                    columns={
                        "feature_set_label": "Feature set",
                        "model_label": "Model",
                        "r2_mean": "Mean R²",
                        "r2_std": "R² std. dev.",
                        "rmse_mean": "Mean RMSE (log streams)",
                    }
                ),
                hide_index=True,
                width="stretch",
            )

    if predictions_df.empty:
        st.warning("No prediction data available. Run the modeling pipeline first.")
    else:
        st.subheader("Predictions for the most-streamed artists")
        st.caption(
            "Out-of-fold predictions from models that use all features, including "
            "YouTube engagement: each artist is predicted by a model that did not "
            "train on it. These are not forecasts of future artist performance."
        )
        performance = predictions_df.groupby("model_used").agg(
            mean_error=("prediction_error", "mean"),
            error_std=("prediction_error", "std"),
            predictions=("prediction_error", "count"),
        )
        st.dataframe(performance.round(2), width="stretch")

        fig = px.scatter(
            predictions_df,
            x="actual_streams",
            y="predicted_streams",
            color="model_used",
            hover_name="artist_name",
            labels={
                "actual_streams": "Actual streams",
                "predicted_streams": "Predicted streams",
                "model_used": "Model",
            },
        )
        limits = [
            predictions_df["actual_streams"].min(),
            predictions_df["actual_streams"].max(),
        ]
        fig.add_trace(
            go.Scatter(
                x=limits,
                y=limits,
                mode="lines",
                name="Perfect prediction",
                line={"dash": "dash"},
            )
        )
        st.plotly_chart(fig, width="stretch")

        fig = px.histogram(
            predictions_df,
            x="prediction_error",
            color="model_used",
            labels={"prediction_error": "Predicted minus actual streams"},
        )
        st.plotly_chart(fig, width="stretch")

elif page == "About":
    st.title("About this project")
    st.markdown(
        """
        **Vinyl: Critics vs Streams** explores the relationship between Pitchfork
        review scores and Spotify/YouTube track activity.

        The project combines data cleaning, conservative artist-name matching, a
        local SQLite warehouse, SQL analysis views, exploratory models, and this
        dashboard. Matching coverage is incomplete, and the dashboard exposes that
        limitation rather than treating unmatched artists as having zero streams.

        Results are descriptive. They do not show that reviews cause listening
        activity or predict future success. Streaming counts are track-level dataset
        observations, not current monthly listeners.
        """
    )

st.markdown("---")
st.caption("Vinyl: Critics vs Streams — an exploratory music analytics project.")
