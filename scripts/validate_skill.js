#!/usr/bin/env node
"use strict";

const fs = require("fs");
const path = require("path");

const SKILL_SPEC = {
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
};

function buildTemplate() {
  const tpl = {};
  for (const item of SKILL_SPEC.inputsRequired) {
    tpl[item.field] = "";
  }
  return tpl;
}

function validateInput(payload) {
  const present = [];
  const missing = [];
  for (const item of SKILL_SPEC.inputsRequired) {
    const val = payload[item.field];
    if (val === undefined || val === null || String(val).trim() === "") missing.push(item.field);
    else present.push(item.field);
  }
  const total = SKILL_SPEC.inputsRequired.length;
  const score = total > 0 ? Math.round((present.length / total) * 1000) / 10 : 100;
  return { slug: SKILL_SPEC.slug, ready: missing.length === 0, readinessPercent: score, presentFields: present, missingFields: missing };
}

function main() {
  const args = process.argv.slice(2);
  const tplIdx = args.indexOf("--template");
  if (tplIdx !== -1 && args[tplIdx + 1]) {
    const target = path.resolve(args[tplIdx + 1]);
    fs.writeFileSync(target, JSON.stringify(buildTemplate(), null, 2) + "\n", "utf8");
    console.log("Created template:", target);
    return;
  }
  const valIdx = args.indexOf("--validate");
  if (valIdx !== -1 && args[valIdx + 1]) {
    const result = validateInput(JSON.parse(fs.readFileSync(path.resolve(args[valIdx + 1]), "utf8")));
    console.log(JSON.stringify(result, null, 2));
    if (!result.ready) process.exitCode = 2;
    return;
  }
  if (args.includes("--checklist")) {
    SKILL_SPEC.checklist.forEach((item, i) => console.log(`${i + 1}. [ ] ${item}`));
    return;
  }
  console.log(JSON.stringify({
    id: SKILL_SPEC.id,
    slug: SKILL_SPEC.slug,
    title: SKILL_SPEC.title,
    category: SKILL_SPEC.category,
    requiredFields: SKILL_SPEC.inputsRequired.map((x) => x.field),
  }, null, 2));
}

if (require.main === module) {
  main();
}

module.exports = { SKILL_SPEC, buildTemplate, validateInput };
