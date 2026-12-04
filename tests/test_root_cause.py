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


# ---------------------------------------------------------------------------
# Step 2: explanations
# ---------------------------------------------------------------------------

from backend.root_cause import (  # noqa: E402
    check_feature,
    explain_block,
    flag_mask,
    load_event_descriptions,
)

EXPLAIN_FEATURES = ["log_count", "E1", "E5", "E9"]


def make_profile():
    # 100 normal blocks:
    # - log_count between 10 and 20
    # - E1 never appears
    # - E5 appears 3 times in every block
    # - E9 appears 3 times in every block
    rng = np.random.default_rng(0)
    rows = [[rng.integers(10, 21), 0, 3, 3] for _ in range(100)]
    X = np.array(rows, dtype=np.float32)
    y = np.zeros(len(X))
    return build_baseline(X, y, EXPLAIN_FEATURES)


def test_normal_block_has_no_findings():
    profile = make_profile()
    assert explain_block([15, 0, 3, 3], EXPLAIN_FEATURES, profile) == []


def test_event_never_seen_in_normal_blocks_is_top_cause():
    profile = make_profile()
    findings = explain_block([200, 4, 3, 3], EXPLAIN_FEATURES, profile)

    assert findings[0].feature == "E1"
    assert findings[0].kind == "UNSEEN_IN_NORMAL"
    assert "never appears in normal blocks" in findings[0].message


def test_missing_expected_event_is_reported():
    profile = make_profile()
    findings = explain_block([15, 0, 0, 3], EXPLAIN_FEATURES, profile)

    assert [item.kind for item in findings] == ["MISSING_EXPECTED"]
    assert findings[0].feature == "E5"


def test_counts_above_and_below_range_are_reported():
    profile = make_profile()
    findings = explain_block([100, 0, 3, 1], EXPLAIN_FEATURES, profile)
    kinds = {item.feature: item.kind for item in findings}

    assert kinds["log_count"] == "ABOVE_NORMAL_RANGE"
    assert kinds["E9"] == "BELOW_NORMAL_RANGE"


def test_findings_are_sorted_and_limited():
    profile = make_profile()
    findings = explain_block([100, 2, 0, 1], EXPLAIN_FEATURES, profile, top_n=2)

    assert len(findings) == 2
    assert findings[0].score >= findings[1].score


def test_wrong_number_of_values_is_rejected():
    profile = make_profile()
    with pytest.raises(ValueError):
        explain_block([1, 2], EXPLAIN_FEATURES, profile)


def test_old_baseline_without_low_range_still_works():
    profile = make_profile()
    stats = profile.get("E9")
    old_stats = type(stats)(**{**stats.__dict__, "p1": None, "min": None})

    assert check_feature("E9", 1, old_stats) is None


def test_flag_mask_matches_explain_block():
    profile = make_profile()
    blocks = np.array(
        [[15, 0, 3, 3], [200, 4, 3, 3], [15, 0, 0, 3], [100, 0, 3, 1]],
        dtype=np.float32,
    )
    mask = flag_mask(blocks, EXPLAIN_FEATURES, profile)
    expected = [
        bool(explain_block(row, EXPLAIN_FEATURES, profile)) for row in blocks
    ]

    assert mask.tolist() == expected


def test_event_descriptions_make_messages_readable(tmp_path):
    templates = tmp_path / "templates.csv"
    templates.write_text(
        "EventId,EventTemplate\nE1,[*]Adding an already existing block[*]\n",
        encoding="utf-8",
    )
    descriptions = load_event_descriptions(templates)
    profile = make_profile()

    findings = explain_block([15, 2, 3, 3], EXPLAIN_FEATURES, profile, descriptions)

    assert descriptions["E1"] == "Adding an already existing block"
    assert 'E1 "Adding an already existing block"' in findings[0].message


def test_event_rare_in_normal_blocks_is_a_strong_signal():
    # E2 appears in 1 of 200 normal blocks (0.5%).
    X = np.array([[1 if i == 0 else 0] for i in range(200)], dtype=np.float32)
    y = np.zeros(len(X))
    profile = build_baseline(X, y, ["E2"])

    findings = explain_block([3], ["E2"], profile)

    assert findings[0].kind == "RARE_IN_NORMAL"
    assert "0.50% of normal blocks" in findings[0].message
    assert flag_mask(np.array([[3]]), ["E2"], profile).tolist() == [True]
