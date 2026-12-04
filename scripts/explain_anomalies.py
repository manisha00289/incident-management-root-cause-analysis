"""
Explain anomalous HDFS blocks by comparing them with normal behavior.

Run from the project root (after building features and the baseline):
    python scripts/explain_anomalies.py \
        --features data/processed/spark_block_features.csv \
        --labels data/raw/anomaly_label.csv \
        --baseline reports/normal_baseline.json \
        --templates data/raw/HDFS.log_templates.csv \
        --output reports/root_cause_summary.json

The report shows:
- coverage: how many anomalous blocks get at least one explanation,
  and how many normal blocks would also be flagged (false alarms);
- the most common root-cause findings across all anomalies;
- a handful of example explanations for individual blocks.
"""

import argparse
import json
import sys
from collections import Counter
from dataclasses import asdict
from pathlib import Path

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from backend.dataset_preparation import load_hdfs_dataset  # noqa: E402
from backend.root_cause import (  # noqa: E402
    explain_block,
    flag_mask,
    load_baseline,
    load_event_descriptions,
)


def summarize(X, y, block_ids, feature_names, profile, descriptions, examples=10):
    anomaly_rows = np.flatnonzero(y == 1)
    normal_rows = np.flatnonzero(y == 0)

    explained = 0
    pattern_counts = Counter()
    top_cause_counts = Counter()
    example_reports = []

    for row in anomaly_rows:
        findings = explain_block(
            X[row], feature_names, profile, descriptions, top_n=None
        )
        if not findings:
            continue

        explained += 1
        top_cause_counts[findings[0].feature] += 1
        for item in findings:
            pattern_counts[(item.kind, item.feature)] += 1

        if len(example_reports) < examples:
            example_reports.append({
                "block_id": block_ids[row],
                "label": "Anomaly",
                "findings": [asdict(item) for item in findings[:5]],
            })

    normal_flagged = int(flag_mask(X[normal_rows], feature_names, profile).sum())

    def rate(part, whole):
        return round(part / whole, 4) if whole else 0.0

    return {
        "anomalous_blocks": int(len(anomaly_rows)),
        "anomalies_explained": explained,
        "anomaly_coverage": rate(explained, len(anomaly_rows)),
        "normal_blocks": int(len(normal_rows)),
        "normal_blocks_flagged": normal_flagged,
        "normal_flag_rate": rate(normal_flagged, len(normal_rows)),
        "top_root_causes": [
            {
                "feature": feature,
                "description": descriptions.get(feature, feature),
                "anomalies": count,
                "share": rate(count, explained),
            }
            for feature, count in top_cause_counts.most_common(10)
        ],
        "most_common_findings": [
            {"kind": kind, "feature": feature, "anomalies": count}
            for (kind, feature), count in pattern_counts.most_common(15)
        ],
        "examples": example_reports,
    }


def main():
    parser = argparse.ArgumentParser(
        description="Explain anomalous HDFS blocks against a normal baseline."
    )
    parser.add_argument("--features", default="data/processed/block_features.csv")
    parser.add_argument("--labels", default="data/raw/anomaly_label.csv")
    parser.add_argument("--baseline", default="reports/normal_baseline.json")
    parser.add_argument("--templates", default=None,
                        help="Optional LogHub template CSV for readable event names.")
    parser.add_argument("--output", default="reports/root_cause_summary.json")
    parser.add_argument("--examples", type=int, default=10)
    args = parser.parse_args()

    print("Loading dataset and baseline...")
    X, y, block_ids, feature_names = load_hdfs_dataset(args.features, args.labels)
    profile = load_baseline(args.baseline)
    descriptions = load_event_descriptions(args.templates) if args.templates else {}

    if any(stats.p1 is None for stats in profile.features.values()):
        print("  Note: this baseline was built before low-range checks existed. "
              "Rebuild it with scripts/build_baseline.py for full results.")

    print("Explaining blocks (this scans every block once)...")
    report = summarize(X, y, block_ids, feature_names, profile, descriptions,
                       examples=args.examples)

    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2), encoding="utf-8")

    print(f"\nAnomalies explained: {report['anomalies_explained']:,} of "
          f"{report['anomalous_blocks']:,} ({report['anomaly_coverage']:.1%})")
    print(f"Normal blocks also flagged: {report['normal_blocks_flagged']:,} of "
          f"{report['normal_blocks']:,} ({report['normal_flag_rate']:.1%})")

    print("\nMost common top root cause:")
    for item in report["top_root_causes"][:5]:
        print(f"  {item['feature']:>11}: {item['anomalies']:,} anomalies "
              f"({item['share']:.1%})  {item['description']}")

    if report["examples"]:
        example = report["examples"][0]
        print(f"\nExample: {example['block_id']}")
        for item in example["findings"][:3]:
            print(f"  - {item['message']}")

    print(f"\nReport written to {output}")


if __name__ == "__main__":
    main()
