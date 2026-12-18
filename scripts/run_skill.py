#!/usr/bin/env python3
"""Python runner and input validator for api-transactional-outbox-saga."""

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Dict, List

SKILL_SPEC: Dict[str, Any] = json.loads(r"""{
  "id": "035",
  "slug": "api-transactional-outbox-saga",
  "title": "Transactional Outbox Pattern and Distributed Saga Orchestration",
  "description": "Guarantees atomic consistency between database writes and event publishing using the Transactional Outbox pattern, alongside compensating Saga workflows for multi-service transactions.",
  "category": "Backend & API Architecture",
  "language": "en",
  "nd30Compliant": false,
  "inputsRequired": [
    {
      "field": "Domain Transaction",
      "detail": "The primary DB write and the exact domain events that must be emitted atomically."
    },
    {
      "field": "Event Broker",
      "detail": "Target message bus (Kafka, RabbitMQ, SQS/SNS, NATS) and partitioning key (for example, aggregate_id)."
    },
    {
      "field": "Relay Mechanism",
      "detail": "Polling publisher (SELECT FOR UPDATE SKIP LOCKED) or CDC log tailing (Debezium)."
    },
    {
      "field": "Saga Steps",
      "detail": "Ordered workflow steps, forward actions, timeouts, and compensating actions on failure."
    }
  ],
  "workflowSteps": [
    {
      "stepTitle": "Create the Outbox Table and Index",
      "actions": [
        "Add an outbox_events table: id (UUID/ULID), aggregate_type, aggregate_id, event_type, payload (JSONB), trace_context, created_at, published_at.",
        "Index (published_at) WHERE published_at IS NULL (partial index) for fast polling."
      ]
    },
    {
      "stepTitle": "Write Domain State and Outbox Atomically",
      "actions": [
        "Insert the outbox_events row inside the exact same DB transaction as the domain INSERT/UPDATE.",
        "Propagate the current OpenTelemetry traceparent into the outbox record so async consumers link back to the originating trace."
      ]
    },
    {
      "stepTitle": "Implement Outbox Relay (Polling or CDC)",
      "actions": [
        "For polling relays, fetch batches using SELECT ... FOR UPDATE SKIP LOCKED, publish to the broker keyed by aggregate_id, then mark published_at = NOW().",
        "For CDC (Debezium), stream WAL changes directly from outbox_events and configure retention/partitioning to prune old rows."
      ]
    },
    {
      "stepTitle": "Design Saga Orchestrator and Compensations",
      "actions": [
        "Model saga state explicitly (STARTED, STEP_1_DONE, COMPENSATING, FAILED, COMPLETED) in persistent storage.",
        "Execute compensating steps in reverse order on failure, ensuring every forward and compensating step is idempotent."
      ]
    },
    {
      "stepTitle": "Test Crash Recovery and Deduplication",
      "actions": [
        "Simulate a crash after broker publish but before published_at update to verify consumer deduplication handles the duplicate.",
        "Test saga failure at step 2 of 3 and verify step 1's compensation executes cleanly."
      ]
    }
  ],
  "rules": [
    "Dual-write prohibition: NEVER call broker.publish() inside or immediately after a DB transaction without an outbox.",
    "Preserve per-aggregate ordering by using aggregate_id as the broker partition/message-group key.",
    "Every consumer of outbox events must track processed event_id values (inbox table) to guarantee effectively-once processing."
  ],
  "pitfalls": [
    "Publishing to Kafka inside a DB transaction before COMMIT, causing consumers to read events for transactions that later roll back.",
    "Forgetting SKIP LOCKED on multi-instance polling relays, causing workers to contend and duplicate-publish every batch.",
    "Designing non-idempotent compensating actions (for example, refunding twice on retry)."
  ],
  "checklist": [
    "outbox_events table migration with partial index on unpublished rows.",
    "Transactional helper writing domain + outbox records together.",
    "Outbox relay (or Debezium config) with trace context propagation and pruning.",
    "Consumer inbox deduplication and saga compensation tests passing."
  ]
}""")


def build_template() -> Dict[str, str]:
    """Create starter JSON keyed by every required field."""
    return {item["field"]: "" for item in SKILL_SPEC["inputsRequired"]}


def validate_payload(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Validate input JSON against required fields."""
    missing: List[str] = []
    present: List[str] = []
    for item in SKILL_SPEC["inputsRequired"]:
        field = item["field"]
        val = payload.get(field)
        if val is None or (isinstance(val, str) and not val.strip()):
            missing.append(field)
        else:
            present.append(field)
    total = len(SKILL_SPEC["inputsRequired"])
    score = round((len(present) / total) * 100, 1) if total else 100.0
    return {
        "skill": SKILL_SPEC["slug"],
        "ready": len(missing) == 0,
        "readinessPercent": score,
        "presentFields": present,
        "missingFields": missing,
    }


def render_runbook(payload: Dict[str, Any]) -> str:
    """Render structured Markdown runbook from supplied inputs."""
    lines = [
        f"# Runbook: [{SKILL_SPEC['id']}] {SKILL_SPEC['title']}",
        f"- Category: {SKILL_SPEC['category']}",
        "",
        "## Provided Inputs",
    ]
    for item in SKILL_SPEC["inputsRequired"]:
        field = item["field"]
        lines.append(f"- **{field}**: {payload.get(field, '<missing>')}")
    lines.append("")
    lines.append("## Workflow Steps")
    for idx, step in enumerate(SKILL_SPEC["workflowSteps"], start=1):
        lines.append(f"{idx}. **{step['stepTitle']}**")
        for act in step["actions"]:
            lines.append(f"   - {act}")
    lines.append("")
    lines.append("## Checklist")
    for chk in SKILL_SPEC["checklist"]:
        lines.append(f"- [ ] {chk}")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=f"Runner for {SKILL_SPEC['slug']}")
    parser.add_argument("--info", action="store_true")
    parser.add_argument("--checklist", action="store_true")
    parser.add_argument("--template", metavar="FILE")
    parser.add_argument("--validate", metavar="FILE")
    parser.add_argument("--runbook", metavar="FILE")
    args = parser.parse_args()

    if args.template:
        out_path = Path(args.template)
        out_path.write_text(json.dumps(build_template(), indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"Wrote starter input template to {out_path}")
        return 0
    if args.validate:
        data = json.loads(Path(args.validate).read_text(encoding="utf-8"))
        report = validate_payload(data)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["ready"] else 2
    if args.runbook:
        data = json.loads(Path(args.runbook).read_text(encoding="utf-8"))
        print(render_runbook(data))
        return 0
    if args.checklist:
        for idx, chk in enumerate(SKILL_SPEC["checklist"], start=1):
            print(f"{idx}. [ ] {chk}")
        return 0

    print(json.dumps({
        "id": SKILL_SPEC["id"],
        "slug": SKILL_SPEC["slug"],
        "title": SKILL_SPEC["title"],
        "category": SKILL_SPEC["category"],
        "requiredInputCount": len(SKILL_SPEC["inputsRequired"]),
        "workflowStepCount": len(SKILL_SPEC["workflowSteps"]),
    }, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
