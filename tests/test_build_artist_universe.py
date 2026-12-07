from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pandas as pd

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "build_artist_universe.py"


def test_builds_universe_from_bridge_csv_without_warehouse(tmp_path: Path) -> None:
    # Same state as a fresh run: the bridge CSV exists, the warehouse does not yet.
    bridge = tmp_path / "data" / "interim" / "pitchfork_review_artists.csv"
    bridge.parent.mkdir(parents=True)
    pd.DataFrame(
        {
            "reviewid": [1, 2, 3, 3, 4],
            "artist": [
                "neil young",
                "neil young",
                "radiohead",
                "portishead",
                "various artists",
            ],
        }
    ).to_csv(bridge, index=False)

    result = subprocess.run(
        [sys.executable, str(SCRIPT)], cwd=tmp_path, capture_output=True, text=True
    )
    assert result.returncode == 0, result.stderr

    processed = tmp_path / "data" / "processed"
    assert not (processed / "vinyl_dw.sqlite").exists()
    out = pd.read_csv(processed / "artist_universe.csv")
    assert dict(zip(out["artist"], out["n_reviews"])) == {
        "neil young": 2,
        "portishead": 1,
        "radiohead": 1,
        "various artists": 1,
    }
    assert out.set_index("artist")["is_various"].to_dict()["various artists"]
