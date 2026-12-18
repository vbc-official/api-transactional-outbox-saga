#!/usr/bin/env bash
set -euo pipefail

SKILL_ID="035"
SKILL_SLUG="api-transactional-outbox-saga"
REPO_URL="https://github.com/vbc-official/api-transactional-outbox-saga.git"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

show_help() {
  cat <<EOF
Usage: bash scripts/quickstart.sh [--info | --inputs | --checklist | --template FILE | --validate FILE | --install DIR]
Skill: [${SKILL_ID}] ${SKILL_SLUG}
EOF
}

show_info() {
  printf 'Skill ID: %s\n' "${SKILL_ID}"
  printf 'Slug:     %s\n' "${SKILL_SLUG}"
  printf 'Repo:     %s\n' "${REPO_URL}"
}

show_inputs() {
  printf 'Required inputs for %s:\n' "${SKILL_SLUG}"
  printf '  - %s: %s\n' "Domain Transaction" "The primary DB write and the exact domain events that must be emitted atomically."
  printf '  - %s: %s\n' "Event Broker" "Target message bus (Kafka, RabbitMQ, SQS/SNS, NATS) and partitioning key (for example, aggregate_id)."
  printf '  - %s: %s\n' "Relay Mechanism" "Polling publisher (SELECT FOR UPDATE SKIP LOCKED) or CDC log tailing (Debezium)."
  printf '  - %s: %s\n' "Saga Steps" "Ordered workflow steps, forward actions, timeouts, and compensating actions on failure."
}

show_checklist() {
  printf 'Verification checklist for %s:\n' "${SKILL_SLUG}"
  printf '%s\n' "1. [ ] outbox_events table migration with partial index on unpublished rows."
  printf '%s\n' "2. [ ] Transactional helper writing domain + outbox records together."
  printf '%s\n' "3. [ ] Outbox relay (or Debezium config) with trace context propagation and pruning."
  printf '%s\n' "4. [ ] Consumer inbox deduplication and saga compensation tests passing."
}

MODE="${1:---info}"
case "${MODE}" in
  --help|-h) show_help ;;
  --info) show_info ;;
  --inputs) show_inputs ;;
  --checklist) show_checklist ;;
  --template)
    OUT_FILE="${2:-input-template.json}"
    if command -v python >/dev/null 2>&1; then python "${SCRIPT_DIR}/run_skill.py" --template "${OUT_FILE}"; else node "${SCRIPT_DIR}/validate_skill.js" --template "${OUT_FILE}"; fi
    ;;
  --validate)
    IN_FILE="${2:?Missing input JSON file path}"
    if command -v python >/dev/null 2>&1; then python "${SCRIPT_DIR}/run_skill.py" --validate "${IN_FILE}"; else node "${SCRIPT_DIR}/validate_skill.js" --validate "${IN_FILE}"; fi
    ;;
  --install)
    TARGET_DIR="${2:-.agents/skills/${SKILL_SLUG}}"
    git clone "${REPO_URL}" "${TARGET_DIR}"
    ;;
  *)
    show_help
    exit 1
    ;;
esac
