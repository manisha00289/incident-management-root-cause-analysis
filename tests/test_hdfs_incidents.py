import json
import sqlite3

from backend.database import save_incidents
from backend.hdfs_incidents import (
    determine_hdfs_severity,
    group_into_incidents,
    incident_title,
)
from backend.root_cause import Finding


def finding(feature, kind, message=None):
    return Finding(
        feature=feature,
        kind=kind,
        observed=1.0,
        normal_median=0.0,
        normal_p99=0.0,
        normal_max=0.0,
        score=100.0,
        message=message or f"{feature} {kind}",
    )


def block(block_id, findings, first="2008-11-09 20:35:00", last="2008-11-09 21:00:00"):
    return {
        "block_id": block_id,
        "first_seen": first,
        "last_seen": last,
        "findings": findings,
    }


def sample_blocks():
    write_error = finding("E7", "UNSEEN_IN_NORMAL")
    missing_ack = finding("E11", "MISSING_EXPECTED")
    return [
        block("blk_3", [write_error, missing_ack], first="2008-11-10 08:00:00"),
        block("blk_1", [write_error], last="2008-11-11 10:00:00"),
        block("blk_2", [write_error, missing_ack]),
        block("blk_9", [missing_ack]),
        block("blk_5", []),  # no findings: skipped
    ]


def test_blocks_with_same_top_cause_become_one_incident():
    incidents = group_into_incidents(sample_blocks())

    assert len(incidents) == 2
    assert incidents[0]["error_code"] == "E7:UNSEEN_IN_NORMAL"
    assert incidents[0]["error_count"] == 3
    assert incidents[1]["error_code"] == "E11:MISSING_EXPECTED"


def test_incidents_are_numbered_largest_first():
    incidents = group_into_incidents(sample_blocks())

    assert [i["incident_id"] for i in incidents] == ["INC-HDFS-0001", "INC-HDFS-0002"]


def test_incident_uses_earliest_and_latest_times():
    incident = group_into_incidents(sample_blocks())[0]

    assert incident["first_seen"] == "2008-11-09 20:35:00"
    assert incident["last_seen"] == "2008-11-11 10:00:00"


def test_related_findings_are_counted():
    incident = group_into_incidents(sample_blocks())[0]
    related = incident["related_findings"][0]

    assert related["feature"] == "E11"
    assert related["blocks"] == 2
    assert related["share"] == round(2 / 3, 4)


def test_evidence_lists_example_blocks():
    incident = group_into_incidents(sample_blocks())[0]

    assert [e["block_id"] for e in incident["evidence"]] == ["blk_1", "blk_2", "blk_3"]
    assert incident["evidence"][0]["message"] == "E7 UNSEEN_IN_NORMAL"


def test_severity_rules():
    assert determine_hdfs_severity("UNSEEN_IN_NORMAL", 500) == "HIGH"
    assert determine_hdfs_severity("MISSING_EXPECTED", 5) == "MEDIUM"
    assert determine_hdfs_severity("ABOVE_NORMAL_RANGE", 500) == "MEDIUM"
    assert determine_hdfs_severity("BELOW_NORMAL_RANGE", 5) == "LOW"


def test_title_uses_event_description_when_available():
    title = incident_title("UNSEEN_IN_NORMAL", "E7", {"E7": "writeBlock received exception"})

    assert title == 'Event never seen in normal blocks: E7 "writeBlock received exception"'


def test_hdfs_incidents_save_to_the_shared_sqlite_table(tmp_path):
    database = tmp_path / "incidents.db"
    incidents = group_into_incidents(sample_blocks())

    save_incidents(incidents, database)

    connection = sqlite3.connect(database)
    rows = connection.execute(
        "SELECT incident_id, pipeline, error_count, status, evidence_json "
        "FROM incidents ORDER BY incident_id"
    ).fetchall()
    connection.close()

    assert [row[0] for row in rows] == ["INC-HDFS-0001", "INC-HDFS-0002"]
    assert rows[0][1] == "hdfs"
    assert rows[0][2] == 3
    assert rows[0][3] == "OPEN"
    assert json.loads(rows[0][4])[0]["block_id"] == "blk_1"


def test_rare_event_is_treated_as_strong_signal():
    assert determine_hdfs_severity("RARE_IN_NORMAL", 500) == "HIGH"


def test_rerun_replaces_hdfs_incidents_but_keeps_app_incidents(tmp_path):
    from backend.database import delete_incidents_for_pipeline

    database = tmp_path / "incidents.db"
    app_incident = {
        "incident_id": "INC-0001",
        "title": "Repeated error: DB_CONN_TIMEOUT",
        "severity": "HIGH",
        "pipeline": "claims_ingest",
        "error_count": 3,
        "error_code": "DB_CONN_TIMEOUT",
        "status": "OPEN",
        "first_seen": "2026-11-02 08:02:15",
        "last_seen": "2026-11-02 08:09:02",
        "evidence": [],
    }
    save_incidents([app_incident] + group_into_incidents(sample_blocks()), database)

    removed = delete_incidents_for_pipeline("hdfs", database)

    connection = sqlite3.connect(database)
    remaining = [row[0] for row in connection.execute("SELECT incident_id FROM incidents")]
    connection.close()

    assert removed == 2
    assert remaining == ["INC-0001"]
