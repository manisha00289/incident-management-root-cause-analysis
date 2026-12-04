"""
Root cause analysis, step 3: turn explained HDFS blocks into incidents.

Blocks that share the same top root cause (for example, "E7 never seen in
normal blocks") are grouped into one incident. Each incident uses the same
fields as the application-log incidents in backend/main.py, so both kinds
can be stored in the same SQLite table and read the same way.
"""

from collections import Counter, defaultdict

from backend.root_cause import Finding

PIPELINE_NAME = "hdfs"
MAX_EVIDENCE_BLOCKS = 5
MAX_RELATED_FINDINGS = 5

# How each kind of finding is described in an incident title.
KIND_TITLES = {
    "UNSEEN_IN_NORMAL": "Event never seen in normal blocks",
    "RARE_IN_NORMAL": "Event rarely seen in normal blocks",
    "MISSING_EXPECTED": "Expected event missing",
    "ABOVE_NORMAL_RANGE": "Event count above normal range",
    "BELOW_NORMAL_RANGE": "Event count below normal range",
}

# Findings that point to a clear failure, rather than an unusual count.
STRONG_KINDS = {"UNSEEN_IN_NORMAL", "RARE_IN_NORMAL", "MISSING_EXPECTED"}

# An incident affecting at least this many blocks is widespread.
WIDESPREAD_BLOCKS = 100


def determine_hdfs_severity(kind: str, block_count: int) -> str:
    """
    Severity rules:
    - HIGH:   a strong signal (unseen, rare or missing event) across many blocks.
    - MEDIUM: a strong signal in a few blocks, or an unusual count in many.
    - LOW:    an unusual count in a few blocks.
    """

    widespread = block_count >= WIDESPREAD_BLOCKS

    if kind in STRONG_KINDS:
        return "HIGH" if widespread else "MEDIUM"

    return "MEDIUM" if widespread else "LOW"


def incident_title(kind: str, feature: str, descriptions=None) -> str:
    prefix = KIND_TITLES.get(kind, kind)
    description = (descriptions or {}).get(feature)
    if description:
        return f'{prefix}: {feature} "{description}"'
    return f"{prefix}: {feature}"


def group_into_incidents(explained_blocks, descriptions=None):
    """
    Group explained blocks into incidents by their top root cause.

    explained_blocks: a list of dicts with
        block_id    (str)
        first_seen  (str or None)
        last_seen   (str or None)
        findings    (list of Finding, most unusual first)

    Blocks with no findings are skipped. Incidents are numbered from the
    one affecting the most blocks.
    """

    groups = defaultdict(list)

    for block in explained_blocks:
        findings = block["findings"]
        if not findings:
            continue

        top: Finding = findings[0]
        groups[(top.kind, top.feature)].append(block)

    ordered = sorted(
        groups.items(),
        key=lambda item: (-len(item[1]), item[0][1], item[0][0]),
    )

    incidents = []

    for number, ((kind, feature), blocks) in enumerate(ordered, start=1):
        first_times = [b["first_seen"] for b in blocks if b.get("first_seen")]
        last_times = [b["last_seen"] for b in blocks if b.get("last_seen")]

        # Other findings that often come with this root cause.
        related = Counter()
        for block in blocks:
            for item in block["findings"][1:]:
                related[(item.kind, item.feature)] += 1

        evidence = [
            {
                "timestamp": block.get("first_seen"),
                "block_id": block["block_id"],
                "message": block["findings"][0].message,
                "other_findings": [
                    item.message for item in block["findings"][1:3]
                ],
            }
            for block in sorted(blocks, key=lambda b: b["block_id"])[
                :MAX_EVIDENCE_BLOCKS
            ]
        ]

        incidents.append({
            "incident_id": f"INC-HDFS-{number:04d}",
            "title": incident_title(kind, feature, descriptions),
            "severity": determine_hdfs_severity(kind, len(blocks)),
            "pipeline": PIPELINE_NAME,
            "error_count": len(blocks),
            "error_code": f"{feature}:{kind}",
            "status": "OPEN",
            "first_seen": min(first_times) if first_times else None,
            "last_seen": max(last_times) if last_times else None,
            "root_cause": {
                "kind": kind,
                "feature": feature,
                "description": (descriptions or {}).get(feature),
            },
            "related_findings": [
                {
                    "kind": related_kind,
                    "feature": related_feature,
                    "blocks": count,
                    "share": round(count / len(blocks), 4),
                }
                for (related_kind, related_feature), count
                in related.most_common(MAX_RELATED_FINDINGS)
            ],
            "evidence": evidence,
        })

    return incidents
