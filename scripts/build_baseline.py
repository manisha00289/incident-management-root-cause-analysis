"""
Build the normal-behavior baseline used for root cause analysis.

Run from the project root (after building block features):
    python scripts/build_baseline.py \
        --features data/processed/spark_block_features.csv \
        --labels data/raw/anomaly_label.csv \
        --output reports/normal_baseline.json
"""

import argparse
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from backend.dataset_preparation import load_hdfs_dataset  # noqa: E402
from backend.root_cause import build_baseline, save_baseline  # noqa: E402


def main():
    parser = argparse.ArgumentParser(
        description="Build a normal-behavior baseline from HDFS block features."
    )
    parser.add_argument("--features", default="data/processed/block_features.csv")
    parser.add_argument("--labels", default="data/raw/anomaly_label.csv")
    parser.add_argument("--output", default="reports/normal_baseline.json")
    args = parser.parse_args()

    print("Loading dataset...")
    X, y, _, feature_names = load_hdfs_dataset(args.features, args.labels)
    print(f"  {len(y):,} blocks, {int((y == 0).sum()):,} normal")

    profile = build_baseline(X, y, feature_names)
    save_baseline(profile, args.output)

    print(f"\nBaseline built from {profile.normal_blocks:,} normal blocks.")

    rare = sorted(
        (stats for stats in profile.features.values()
         if stats.feature.startswith("E")),
        key=lambda stats: stats.presence_rate,
    )

    print("\nRarest events in normal blocks (share of blocks where they appear):")
    for stats in rare[:8]:
        print(
            f"  {stats.feature:>4}: {stats.presence_rate:7.3%}   "
            f"p99={stats.p99:g}   max={stats.max:g}"
        )

    print(f"\nBaseline written to {args.output}")


if __name__ == "__main__":
    main()
