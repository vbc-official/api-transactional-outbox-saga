# Transactional Outbox Pattern and Distributed Saga Orchestration (Mẫu Transactional Outbox và Điều phối Saga Phân tán)

> **Category / Danh mục:** Backend & API Architecture | **Repository:** `vbc-official/api-transactional-outbox-saga` | **License:** MIT

- **EN:** Guarantees atomic consistency between database writes and event publishing using the Transactional Outbox pattern, alongside compensating Saga workflows for multi-service transactions.
- **VI:** **Mẫu Transactional Outbox và Điều phối Saga Phân tán** - Đảm bảo tính nhất quán nguyên tử giữa ghi cơ sở dữ liệu và phát sự kiện bằng mẫu Transactional Outbox kết hợp luồng Saga bù trừ cho giao dịch đa dịch vụ.

---

## 1. Overview & Core Capabilities / Tổng quan & Chức năng

This bilingual SEO skill equips AI agents and practitioners with a complete, repeatable execution workflow for **Transactional Outbox Pattern and Distributed Saga Orchestration** (**Mẫu Transactional Outbox và Điều phối Saga Phân tán**):
1. **Input Schema Enforcement / Kiểm tra đầu vào:** Validates 4 required input fields before execution begins.
2. **Structured 5-Step Workflow / Quy trình 5 bước chuẩn:** Guides execution from discovery and standards checks through final deliverable generation.
3. **Guardrails & Quality Gate / Kiểm soát chất lượng:** Enforces domain rules, highlights common failure modes, and provides a 4-item verification checklist.

## 2. When to Use & Sample Prompts / Khi nào sử dụng & Câu lệnh mẫu

- Eliminating dual-write bugs where a database commit succeeds but publishing to Kafka/RabbitMQ/SQS fails (or vice versa).
- Coordinating multi-step business processes across microservices (order -> inventory -> payment -> shipping) without 2-Phase Commit.
- Ensuring reliable event-driven state synchronization across bounded contexts.

**Sample Prompts (EN / VI):**
- *"Use `api-transactional-outbox-saga` to execute Transactional Outbox Pattern and Distributed Saga Orchestration for my current project."*
- *"Áp dụng skill `api-transactional-outbox-saga` (Mẫu Transactional Outbox và Điều phối Saga Phân tán) cho dự án hiện tại và xuất checklist nghiệm thu."*
- *"Generate the required input template and verification checklist for Transactional Outbox Pattern and Distributed Saga Orchestration."*

## 3. Core Principles & Standards / Nguyên tắc & Tiêu chuẩn

- Single-database atomicity: write domain state changes and the outbox event row in the exact same local ACID transaction.
- At-least-once relay + idempotent consumers: outbox relays may publish an event more than once; downstream consumers must deduplicate by event_id.
- Compensating actions over distributed locks: every forward saga step with external side effects needs a defined semantic undo (compensation).

## 4. Required Inputs / Dữ liệu đầu vào

| Input Field | Requirement & Format |
| :--- | :--- |
| **Domain Transaction** | The primary DB write and the exact domain events that must be emitted atomically. |
| **Event Broker** | Target message bus (Kafka, RabbitMQ, SQS/SNS, NATS) and partitioning key (for example, aggregate_id). |
| **Relay Mechanism** | Polling publisher (SELECT FOR UPDATE SKIP LOCKED) or CDC log tailing (Debezium). |
| **Saga Steps** | Ordered workflow steps, forward actions, timeouts, and compensating actions on failure. |

**Sample JSON Payload (`input.json`):**
```json
{
  "Domain Transaction": "<The primary DB write and the exact domain events>",
  "Event Broker": "<Target message bus (Kafka, RabbitMQ, SQS/SNS, NA>",
  "Relay Mechanism": "<Polling publisher (SELECT FOR UPDATE SKIP LOCKED>",
  "Saga Steps": "<Ordered workflow steps, forward actions, timeout>"
}
```

## 5. Step-by-Step Workflow / Quy trình thực hiện từng bước

### Step 1: Create the Outbox Table and Index
  - Add an outbox_events table: id (UUID/ULID), aggregate_type, aggregate_id, event_type, payload (JSONB), trace_context, created_at, published_at.
  - Index (published_at) WHERE published_at IS NULL (partial index) for fast polling.

### Step 2: Write Domain State and Outbox Atomically
  - Insert the outbox_events row inside the exact same DB transaction as the domain INSERT/UPDATE.
  - Propagate the current OpenTelemetry traceparent into the outbox record so async consumers link back to the originating trace.

### Step 3: Implement Outbox Relay (Polling or CDC)
  - For polling relays, fetch batches using SELECT ... FOR UPDATE SKIP LOCKED, publish to the broker keyed by aggregate_id, then mark published_at = NOW().
  - For CDC (Debezium), stream WAL changes directly from outbox_events and configure retention/partitioning to prune old rows.

### Step 4: Design Saga Orchestrator and Compensations
  - Model saga state explicitly (STARTED, STEP_1_DONE, COMPENSATING, FAILED, COMPLETED) in persistent storage.
  - Execute compensating steps in reverse order on failure, ensuring every forward and compensating step is idempotent.

### Step 5: Test Crash Recovery and Deduplication
  - Simulate a crash after broker publish but before published_at update to verify consumer deduplication handles the duplicate.
  - Test saga failure at step 2 of 3 and verify step 1's compensation executes cleanly.

## 6. Rules, Formulas & Guardrails / Quy tắc & Định mức kiểm soát

- Dual-write prohibition: NEVER call broker.publish() inside or immediately after a DB transaction without an outbox.
- Preserve per-aggregate ordering by using aggregate_id as the broker partition/message-group key.
- Every consumer of outbox events must track processed event_id values (inbox table) to guarantee effectively-once processing.

## 7. Common Pitfalls & Verification Checklist / Lỗi thường gặp & Checklist nghiệm thu

### Common Pitfalls to Avoid
- [!] Publishing to Kafka inside a DB transaction before COMMIT, causing consumers to read events for transactions that later roll back.
- [!] Forgetting SKIP LOCKED on multi-instance polling relays, causing workers to contend and duplicate-publish every batch.
- [!] Designing non-idempotent compensating actions (for example, refunding twice on retry).

### Verification Checklist
- [ ] outbox_events table migration with partial index on unpublished rows.
- [ ] Transactional helper writing domain + outbox records together.
- [ ] Outbox relay (or Debezium config) with trace context propagation and pruning.
- [ ] Consumer inbox deduplication and saga compensation tests passing.

## 8. Installation & Repository Layout / Hướng dẫn Cài đặt & Cấu trúc Kho

### Quick Install / Cài đặt nhanh
```bash
git clone https://github.com/vbc-official/api-transactional-outbox-saga.git
```

- **Antigravity Plugin:** Copy this repository into `%USERPROFILE%\.gemini\config\plugins\api-transactional-outbox-saga` (Windows) or `~/.gemini/config/plugins/api-transactional-outbox-saga` (macOS/Linux).
- **Standalone Skill (Antigravity / Claude Code / Codex / Cursor / Gemini CLI):** Copy `skills/api-transactional-outbox-saga/` into `.agents/skills/api-transactional-outbox-saga` or `.claude/skills/api-transactional-outbox-saga`.

### Repository Layout / Cấu trúc tệp
```text
api-transactional-outbox-saga/
├── SKILL.md                              # Bilingual EN/VI agent instruction specification
├── skills/api-transactional-outbox-saga/SKILL.md         # Plugin-compatible skill path
├── plugin.json                           # Antigravity plugin manifest
├── README.md                             # Bilingual EN/VI user & SEO guide
└── assets/icon.svg
```

## License / Giấy phép

MIT License - Copyright (c) 2026 Vietnam Enterprise Community Development Co., Ltd. (VBC).
