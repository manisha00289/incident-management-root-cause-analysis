"""
Create incidents from anomalous HDFS blocks and save them to SQLite.

Run from the project root (after building features and the baseline):
    python scripts/create_hdfs_incidents.py \
        --features data/processed/spark_block_features.csv \
        --labels data/raw/anomaly_label.csv \
        --baseline reports/normal_baseline.json \
        --templates data/raw/HDFS.log_templates.csv \
        --output reports/hdfs_incidents.json

Each anomalous block is explained against the normal baseline, and blocks
that share the same top root cause become one incident. Incidents are
written to a JSON report and saved to data/incidents.db, the same table
the application-log pipeline uses. Rerunning replaces earlier HDFS
incidents and keeps application-log incidents. Use --no-database to skip
SQLite.
"""

import argparse
import csv
import json
import sys
from pathlib import Path

import numpy as np

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from backend.database import delete_incidents_for_pipeline, save_incidents  # noqa: E402
from backend.dataset_preparation import load_hdfs_dataset  # noqa: E402
from backend.hdfs_incidents import PIPELINE_NAME, group_into_incidents  # noqa: E402
from backend.main import summarize_incidents  # noqa: E402
from backend.root_cause import (  # noqa: E402
    explain_block,
    load_baseline,
    load_event_descriptions,
)


def read_block_times(features_file, block_ids):
    """Read first_seen and last_seen for the given blocks."""

    wanted = set(block_ids)
    times = {}

    with Path(features_file).open("r", newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            block_id = row["block_id"]
            if block_id in wanted:
                times[block_id] = (
                    row.get("first_seen") or None,
                    row.get("last_seen") or None,
                )

    return times


def main():
    parser = argparse.ArgumentParser(
        description="Group anomalous HDFS blocks into incidents."
    )
    parser.add_argument("--features", default="data/processed/block_features.csv")
    parser.add_argument("--labels", default="data/raw/anomaly_label.csv")
    parser.add_argument("--baseline", default="reports/normal_baseline.json")
    parser.add_argument("--templates", default=None,
                        help="Optional LogHub template CSV for readable titles.")
    parser.add_argument("--output", default="reports/hdfs_incidents.json")
    parser.add_argument("--database", default=None,
                        help="SQLite file (default: data/incidents.db).")
    parser.add_argument("--no-database", action="store_true",
                        help="Write the JSON report only.")
    args = parser.parse_args()

    print("Loading dataset and baseline...")
    X, y, block_ids, feature_names = load_hdfs_dataset(args.features, args.labels)
    profile = load_baseline(args.baseline)
    descriptions = load_event_descriptions(args.templates) if args.templates else {}

    anomaly_rows = np.flatnonzero(y == 1)
    anomaly_ids = [block_ids[row] for row in anomaly_rows]
    times = read_block_times(args.features, anomaly_ids)

    print(f"Explaining {len(anomaly_rows):,} anomalous blocks...")
    explained = []
    for row, block_id in zip(anomaly_rows, anomaly_ids):
        first_seen, last_seen = times.get(block_id, (None, None))
        explained.append({
            "block_id": block_id,
            "first_seen": first_seen,
            "last_seen": last_seen,
            "findings": explain_block(
                X[row], feature_names, profile, descriptions, top_n=None
            ),
        })

    incidents = group_into_incidents(explained, descriptions)
    summary = summarize_incidents(incidents)

    report = {"summary": summary, "incidents": incidents}
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(report, indent=2), encoding="utf-8")

    if not args.no_database:
        # Replace earlier HDFS incidents; application-log incidents are kept.
        removed = delete_incidents_for_pipeline(PIPELINE_NAME, args.database)
        if removed:
            print(f"Replaced {removed} earlier HDFS incident(s).")
        save_incidents(incidents, args.database)

    print(f"\nCreated {summary['total_incidents']} incidents from "
          f"{summary['total_errors']:,} anomalous blocks "
          f"(HIGH {summary['high_severity']}, MEDIUM {summary['medium_severity']}, "
          f"LOW {summary['low_severity']}).")

    print("\nLargest incidents:")
    for incident in incidents[:5]:
        print(f"  {incident['incident_id']}  {incident['severity']:<6} "
              f"{incident['error_count']:>6,} blocks  {incident['title']}")

    print(f"\nReport written to {output}")


if __name__ == "__main__":
    main()
