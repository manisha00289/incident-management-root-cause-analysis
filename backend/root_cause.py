"""
Root cause analysis for HDFS block anomalies.

Step 1: a baseline profile of normal behavior.
Step 2: explain a block by comparing it with that baseline.

The baseline records, for every block-level feature (log counts and the
29 event-type counts), what a *normal* block usually looks like. Only
blocks labeled Normal are used, so anomalies cannot distort what
"normal" means.

An explanation lists the features of one block that fall outside the
normal range, ranked by how unusual they are (strongest signal first):

- UNSEEN_IN_NORMAL: an event that never appears in any normal block.
- RARE_IN_NORMAL: an event that appears in under 1% of normal blocks.
- MISSING_EXPECTED: an event that appears in almost every normal block
  but is absent here.
- ABOVE_NORMAL_RANGE: a count above the 99th percentile of normal blocks.
- BELOW_NORMAL_RANGE: a count below the 1st percentile of normal blocks.
"""

import csv
import json
import math
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

PERCENTILES = (1, 50, 95, 99)

# An event this common in normal blocks is "expected" in every block.
EXPECTED_PRESENCE_RATE = 0.95

# An event this uncommon in normal blocks is a strong signal when present.
RARE_PRESENCE_RATE = 0.01

FRIENDLY_NAMES = {
    "log_count": "total log lines",
    "info_count": "INFO log lines",
    "warn_count": "WARN log lines",
}


@dataclass(frozen=True)
class FeatureBaseline:
    """Summary of one feature across normal blocks."""

    feature: str
    mean: float
    std: float
    median: float
    p95: float
    p99: float
    max: float
    presence_rate: float  # share of normal blocks where the count is > 0
    min: float | None = None  # None for baselines built before step 2
    p1: float | None = None


@dataclass(frozen=True)
class BaselineProfile:
    """Normal-behavior profile for every feature."""

    normal_blocks: int
    features: dict[str, FeatureBaseline]

    def get(self, feature: str) -> FeatureBaseline:
        if feature not in self.features:
            raise KeyError(f"Feature not in baseline: {feature}")
        return self.features[feature]

    def to_dict(self) -> dict:
        return {
            "normal_blocks": self.normal_blocks,
            "features": {
                name: asdict(stats) for name, stats in self.features.items()
            },
        }

    @classmethod
    def from_dict(cls, data: dict) -> "BaselineProfile":
        return cls(
            normal_blocks=int(data["normal_blocks"]),
            features={
                name: FeatureBaseline(**stats)
                for name, stats in data["features"].items()
            },
        )


def build_baseline(X, y, feature_names) -> BaselineProfile:
    """
    Build a baseline profile from normal blocks only.

    X: 2-D array of feature values, one row per block.
    y: 1-D array of labels (0 = Normal, 1 = Anomaly).
    feature_names: column names for X, in order.
    """

    X = np.asarray(X, dtype=np.float64)
    y = np.asarray(y)

    if X.ndim != 2:
        raise ValueError("X must be a 2-D array.")

    if len(X) != len(y):
        raise ValueError("X and y must have the same number of rows.")

    if X.shape[1] != len(feature_names):
        raise ValueError(
            f"Expected {X.shape[1]} feature names, got {len(feature_names)}."
        )

    normal = X[y == 0]

    if len(normal) == 0:
        raise ValueError("No normal blocks found; cannot build a baseline.")

    p1, p50, p95, p99 = np.percentile(normal, PERCENTILES, axis=0)

    features = {}
    for index, name in enumerate(feature_names):
        column = normal[:, index]
        features[name] = FeatureBaseline(
            feature=name,
            mean=float(column.mean()),
            std=float(column.std()),
            median=float(p50[index]),
            p95=float(p95[index]),
            p99=float(p99[index]),
            max=float(column.max()),
            presence_rate=float(np.mean(column > 0)),
            min=float(column.min()),
            p1=float(p1[index]),
        )

    return BaselineProfile(normal_blocks=int(len(normal)), features=features)


def save_baseline(profile: BaselineProfile, path) -> None:
    """Save a baseline profile to JSON."""

    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(profile.to_dict(), indent=2), encoding="utf-8")


def load_baseline(path) -> BaselineProfile:
    """Load a baseline profile from JSON."""

    data = json.loads(Path(path).read_text(encoding="utf-8"))
    return BaselineProfile.from_dict(data)


# ---------------------------------------------------------------------------
# Step 2: explanations
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Finding:
    """One way a block differs from normal behavior."""

    feature: str
    kind: str
    observed: float
    normal_median: float
    normal_p99: float
    normal_max: float
    score: float
    message: str


def load_event_descriptions(template_file) -> dict[str, str]:
    """Read LogHub event templates as {event_id: readable text}."""

    descriptions = {}
    with Path(template_file).open("r", newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            text = row["EventTemplate"].replace("[*]", " ").split()
            descriptions[row["EventId"].strip()] = " ".join(text)
    return descriptions


def _label(feature: str, descriptions: dict[str, str] | None) -> str:
    if feature in FRIENDLY_NAMES:
        return FRIENDLY_NAMES[feature]
    if descriptions and feature in descriptions:
        return f'{feature} "{descriptions[feature]}"'
    return feature


def _times(value: float) -> str:
    value = int(value) if float(value).is_integer() else value
    return f"{value} time" if value == 1 else f"{value} times"


def _share(rate: float) -> str:
    return "under 0.01%" if 0 < rate < 0.0001 else f"{rate:.2%}"


def check_feature(
    feature: str,
    observed: float,
    stats: FeatureBaseline,
    descriptions: dict[str, str] | None = None,
) -> Finding | None:
    """Return a Finding if this value is outside the normal range."""

    observed = float(observed)
    label = _label(feature, descriptions)

    def finding(kind, score, message):
        return Finding(
            feature=feature,
            kind=kind,
            observed=observed,
            normal_median=stats.median,
            normal_p99=stats.p99,
            normal_max=stats.max,
            score=round(score, 3),
            message=message,
        )

    # Never seen in a normal block: the strongest signal.
    if stats.max == 0 and observed > 0:
        return finding(
            "UNSEEN_IN_NORMAL",
            100 + math.log1p(observed),
            f"{label} appeared {_times(observed)}; it never appears in normal blocks.",
        )

    # Seen in a few normal blocks only: still a strong signal.
    if stats.presence_rate < RARE_PRESENCE_RATE and observed > stats.p99:
        return finding(
            "RARE_IN_NORMAL",
            80 + math.log1p(observed),
            f"{label} appeared {_times(observed)}; it appears in only "
            f"{_share(stats.presence_rate)} of normal blocks.",
        )

    # Present in almost every normal block, but missing here.
    if stats.presence_rate >= EXPECTED_PRESENCE_RATE and observed == 0:
        return finding(
            "MISSING_EXPECTED",
            50 + 10 * stats.presence_rate,
            f"{label} is missing; it appears in "
            f"{stats.presence_rate:.0%} of normal blocks.",
        )

    # Higher than the normal range.
    if observed > stats.p99:
        excess = (observed - stats.p99) / max(stats.p99, 1.0)
        beyond_max = observed > stats.max
        if beyond_max:
            note = "higher than any normal block"
        elif stats.p99 == 0:
            note = f"it appears in only {_share(stats.presence_rate)} of normal blocks"
        else:
            note = f"normal blocks rarely exceed {_times(stats.p99)}"
        return finding(
            "ABOVE_NORMAL_RANGE",
            10 + min(10 * excess, 30) + (10 if beyond_max else 0),
            f"{label} appeared {_times(observed)}; {note}.",
        )

    # Lower than the normal range.
    if stats.p1 is not None and stats.p1 > 0 and observed < stats.p1:
        shortfall = (stats.p1 - observed) / stats.p1
        return finding(
            "BELOW_NORMAL_RANGE",
            10 + 10 * shortfall,
            f"{label} appeared only {_times(observed)}; "
            f"normal blocks have at least {_times(stats.p1)}.",
        )

    return None


def explain_block(
    values,
    feature_names,
    profile: BaselineProfile,
    descriptions: dict[str, str] | None = None,
    top_n: int | None = 5,
) -> list[Finding]:
    """
    Explain one block: list its features that fall outside the normal
    range, most unusual first.
    """

    values = list(values)
    if len(values) != len(feature_names):
        raise ValueError(
            f"Expected {len(feature_names)} values, got {len(values)}."
        )

    findings = []
    for feature, observed in zip(feature_names, values):
        result = check_feature(feature, observed, profile.get(feature), descriptions)
        if result is not None:
            findings.append(result)

    findings.sort(key=lambda item: (-item.score, item.feature))
    return findings if top_n is None else findings[:top_n]


def flag_mask(X, feature_names, profile: BaselineProfile):
    """
    Vectorized check: True for each row with at least one finding.

    Uses the same rules as check_feature, but runs on a whole matrix at
    once, which is much faster for scanning hundreds of thousands of blocks.
    """

    X = np.asarray(X, dtype=np.float64)
    mask = np.zeros(len(X), dtype=bool)

    for index, feature in enumerate(feature_names):
        stats = profile.get(feature)
        column = X[:, index]

        if stats.max == 0:
            mask |= column > 0
            continue

        if stats.presence_rate >= EXPECTED_PRESENCE_RATE:
            mask |= column == 0

        mask |= column > stats.p99

        if stats.p1 is not None and stats.p1 > 0:
            mask |= column < stats.p1

    return mask
