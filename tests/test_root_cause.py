import numpy as np
import pytest

from backend.root_cause import (
    BaselineProfile,
    build_baseline,
    load_baseline,
    save_baseline,
)

FEATURES = ["log_count", "E1", "E2"]


def make_data():
    # Four normal blocks and one anomaly with extreme values.
    X = np.array(
        [
            [10, 0, 1],
            [12, 0, 1],
            [11, 2, 1],
            [13, 0, 1],
            [500, 99, 50],  # anomaly
        ],
        dtype=np.float32,
    )
    y = np.array([0, 0, 0, 0, 1])
    return X, y


def test_baseline_uses_only_normal_blocks():
    X, y = make_data()
    profile = build_baseline(X, y, FEATURES)

    assert profile.normal_blocks == 4
    assert profile.get("log_count").max == 13
    assert profile.get("log_count").mean == pytest.approx(11.5)


def test_presence_rate_counts_blocks_with_the_event():
    X, y = make_data()
    profile = build_baseline(X, y, FEATURES)

    assert profile.get("E1").presence_rate == pytest.approx(0.25)
    assert profile.get("E2").presence_rate == pytest.approx(1.0)


def test_percentiles_are_ordered():
    X, y = make_data()
    stats = build_baseline(X, y, FEATURES).get("log_count")

    assert stats.median <= stats.p95 <= stats.p99 <= stats.max


def test_unknown_feature_raises_key_error():
    X, y = make_data()
    profile = build_baseline(X, y, FEATURES)

    with pytest.raises(KeyError):
        profile.get("E99")


def test_no_normal_blocks_is_rejected():
    X = np.ones((3, 3))
    y = np.ones(3)

    with pytest.raises(ValueError, match="No normal blocks"):
        build_baseline(X, y, FEATURES)


def test_mismatched_inputs_are_rejected():
    X, y = make_data()

    with pytest.raises(ValueError):
        build_baseline(X, y[:-1], FEATURES)

    with pytest.raises(ValueError):
        build_baseline(X, y, FEATURES[:-1])


def test_save_and_load_round_trip(tmp_path):
    X, y = make_data()
    profile = build_baseline(X, y, FEATURES)

    path = tmp_path / "baseline.json"
    save_baseline(profile, path)
    loaded = load_baseline(path)

    assert isinstance(loaded, BaselineProfile)
    assert loaded == profile
