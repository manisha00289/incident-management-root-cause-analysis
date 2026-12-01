"""
Root cause analysis for HDFS block anomalies.

Step 1: a baseline profile of normal behavior.

The baseline records, for every block-level feature (log counts and the
29 event-type counts), what a *normal* block usually looks like. Later
steps compare a flagged block against this baseline to explain which
events were unusual.

Only blocks labeled Normal are used, so anomalies cannot distort what
"normal" means.
"""

import json
from dataclasses import asdict, dataclass
from pathlib import Path

import numpy as np

PERCENTILES = (50, 95, 99)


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

    p50, p95, p99 = np.percentile(normal, PERCENTILES, axis=0)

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
