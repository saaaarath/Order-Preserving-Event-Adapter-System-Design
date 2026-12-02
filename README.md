# Order-Preserving Event Adapter

**System Design Question 2 | Integration Layer / AI Platform | Candidate submission**

A tenant-aware adapter that preserves the CRM's per-customer sequence at provider acceptance, isolates poisoned customer streams and records durable delivery outcomes. Kafka handles ingress and result publication; PostgreSQL is the single authority for pending work and customer order. Redis coordinates tenant pacing. Pending state and historical metadata have explicit capacity and retention budgets. The design is conditional on the stated source/provider contracts; it does not claim exactly-once recipient delivery.

**[Technical explanation (2 pages, PDF)](docs/technical-explanation.pdf)** — ordering, scaling, recovery, assumptions, security and observability.

> **Design scope:** One adapter service and its immediate dependencies. Illustrative contracts only; no deployable code.

## 1. Component diagram

```mermaid
flowchart TD
  CRM[CRM] -->|tenant/customer key| IN[(Kafka input)]
  subgraph A[Event adapter]
    I[Durable intake]
    DB[(PostgreSQL<br/>Bounded work, heads,<br/>attempts, outbox, audit)]
    S[Fair head scheduler / workers]
    V[Validate / consent / transform]
    L[Tenant pacing / circuit breaker]
    C[Provider client / tenant dispatch gate / reconcile]
    R[Outbox relay]
    O[Authorized repair / skip]
    B[Admission / backlog]
    I -->|transaction| DB
    DB -->|only due head| S --> V --> L --> C
    V -->|invalid head| DB
    L -->|defer| DB
    C -->|outcome / retry / unknown| DB
    DB -->|outbox intents| R
    R -.->|mark after ACK| DB
    O -->|audited head transition| DB
    DB -.-> B
    B -.->|pause intake at high water| I
    B -.->|reserve / stop claims| S
  end
  L <-->|permit / circuit| REDIS[(Redis<br/>Permits / cooldown / breaker)]
  V <-->|authorized lookup| CONSENT[Existing consent / recipient API]
  IN --> I
  I -.->|commit durable offsets| IN
  C <-->|HTTPS / stable operation ID| P[Messaging provider]
  R -->|publish, wait for ACK| OUT[(Kafka results)]
  R -->|publish, wait for ACK| DLQ[(Kafka dead-letter notices)]
  OPS[Authorized operator] --> O
  IN -.-> B
  B -.->|overload escalation| CRM
  C -.-> M[Metrics / traces / alerts]
  B -.-> M
  SEC[Identity / RBAC / secrets / KMS]
  SEC -.-> I
  SEC -.-> C
  SEC -.-> O
```

Solid arrows denote data or state changes; dotted arrows denote control signals, acknowledgments or telemetry. All adapter blocks are logical responsibilities of one service, not separate microservices. Workers cannot bypass the provider client: its tenant-scoped dispatch gate acquires pacing permission at request start, serializes starts for that tenant, and records the actual start time; unused permits are forfeited, not banked. Failover fences the old gate owner and waits out its dispatch lease/deadline before sending resumes. Provider 429/`Retry-After` remains a safety net because provider window semantics and network arrival timing must be confirmed. Telemetry covers intake, scheduling, delivery, storage and publication; identity, tenant RBAC, TLS, credentials and encryption apply across the adapter.

## 2. Normal-flow sequence

```mermaid
sequenceDiagram
  autonumber
  participant CRM as CRM
  participant K as Kafka input
  participant I as Intake
  participant D as PostgreSQL
  participant W as Head worker
  participant L as Consent and limiter
  participant G as Provider client / dispatch gate
  participant P as Provider
  participant R as Outbox relay
  participant B as Kafka results
  CRM->>K: E1, key T1:C123, seq 1
  K->>I: At-least-once delivery
  I->>D: Validate envelope, admit and persist or dedup
  D-->>I: Durable commit
  I->>K: Commit contiguous offsets
  W->>D: Atomically claim due head and epoch, reserve outcome space
  D-->>W: E1, epoch 1
  W->>L: Validate, transform, fetch current consent decision/version
  L-->>W: Eligible, authoritative decision version and short validity
  W->>D: Persist frozen operation, decision version and send intent
  W->>G: Dispatch only through tenant gate
  G->>L: Acquire pacing permit at request-start boundary
  L-->>G: Permit granted, unused permits are not banked
  G->>G: Recheck ownership and consent-decision validity, then serialize actual start
  G->>P: Send E1, stable operation ID
  P-->>G: 202 + provider reference
  G-->>W: Provider response
  W->>D: Fenced transaction: accept E1, advance head to 2, outbox
  D-->>W: Commit, next head eligible if present
  R->>D: Claim committed result outbox row
  R->>B: Publish tenant-scoped result ID/version
  B-->>R: Broker acknowledgment
  R->>D: Mark published
  Note over W,P: Timeout or crash: reconcile/safe same-ID retry, never advance on unknown
```

## 3. Mandatory poison-message sequence

C123's head stays at E2 until safe resolution; E3 cannot overtake it. The other 20,000 events remain eligible under their own ordering and tenant quotas within admitted storage capacity. Their drain time depends on tenant distribution and spare quota: 1,000 available sends/s implies about 20 seconds; if all 20,000 belong to one tenant, the 100 requests/s ceiling implies at least 200 seconds before reserving quota for retries or other calls. Neither estimate is an SLA.

```mermaid
sequenceDiagram
  autonumber
  participant K as Kafka input (shared partition)
  participant I as Intake
  participant D as PostgreSQL
  participant W as Head workers
  participant P as Provider
  participant R as Outbox relay
  participant B as Kafka results / DLQ
  participant O as Authorized operator
  participant G as Provider client / dispatch gate
  Note over D,P: E1 accepted, C123 next sequence = 2
  K->>I: E2 C123, missing eta_date
  I->>D: Persist E2
  D-->>I: Durable commit
  I->>K: Commit durable offset
  W->>D: Claim C123 head E2
  W->>W: Deterministic validation fails
  W->>D: Quarantine E2 + result/DLQ outbox, head stays 2
  R->>D: Read committed outbox
  R->>B: Publish quarantine result and DLQ notice
  B-->>R: Broker ACK
  R->>D: Mark published
  K->>I: Duplicate E2
  I->>D: Same ID/hash, no-op
  D-->>I: Durable decision
  I->>K: Commit durable offset
  K->>I: E3 C123 + unrelated event X1, same partition
  I->>D: Persist both independently
  D-->>I: Durable commit
  I->>K: Commit contiguous durable offsets
  par C123 held
    Note over D,W: E3 ineligible, no claim, no worker held
  and Other customers continue (20,000 waiting)
    loop Fair tenant-then-customer selection of eligible heads
      W->>D: Claim X1 or another eligible head
      W->>W: Validate and check consent
      W->>D: Persist send intent
      W->>G: Submit frozen send
      G->>P: Send at paced request start
      P-->>G: Accepted
      G-->>W: Provider response
      W->>D: Commit outcome, advance own head, outbox
      R->>B: Publish committed result
      B-->>R: Broker ACK
      R->>D: Mark published
    end
  end
  O->>D: Authorize head-only E2 repair, no prior effect, revision 2 + audit
  W->>D: Claim repaired E2 only
  W->>W: Revalidate E2 and check consent
  alt Corrected E2 still invalid
    W->>D: Quarantine again, head stays 2, new result/DLQ intent
    Note over D,W: No provider call, E3 remains held
  else Valid corrected E2
    W->>D: Persist frozen operation and send intent
    W->>G: Submit frozen E2 send
    G->>P: Send at paced request start
    alt Accepted
      P-->>G: 202
      G-->>W: Provider accepted
      W->>D: Accept E2, advance head to 3, result v2
      W->>D: Claim E3 now eligible
      W->>W: Validate E3 and check consent
      W->>D: Persist frozen operation and send intent
      W->>G: Submit frozen E3 send
      G->>P: Send at paced request start
      P-->>G: 202
      G-->>W: Provider accepted
      W->>D: Accept E3, advance head, outbox
      R->>B: Publish E2 v2 and E3 results
      B-->>R: Broker ACK
      R->>D: Mark published
    else Rejected or unresolved
      P-->>G: Failure or timeout
      G-->>W: Provider response
      W->>D: Retry/quarantine/unknown, head stays 2
      Note over D,W: E3 remains held, other customers continue
    end
  end
```

## 4. Event contracts

The following JSON examples define the proposed versioned event contracts and illustrate the mandatory failure scenario. Identifiers and template parameters are synthetic.

| Input event | Delivery outcome |
|---|---|
| [E1 — Valid contact event](contracts/input-e1.json) | [PROVIDER_ACCEPTED](contracts/result-e1-accepted.json) |
| [E2 — Invalid contact event](contracts/input-e2.json) | [QUARANTINED](contracts/result-e2-quarantined.json), [DLQ notice](contracts/dlq-notice-e2.json) |
| [E3 — Subsequent contact event](contracts/input-e3.json) | Pending — blocked by unresolved E2 |
| E2 — Authorized payload correction (revision 2) | [PROVIDER_ACCEPTED — result version 2](contracts/result-e2-repaired.json) |

Payload revision 1 denotes the original payload; an authorized correction increments the revision without changing event ID or sequence. Result versions identify successive recorded outcomes.

### Sample input — E1

```json
{
  "schema_version": "1.0",
  "event_type": "contact.requested",
  "tenant_id": "T1",
  "customer_id": "C123",
  "occurred_at": "2026-12-02T09:15:30Z",
  "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
  "event_id": "evt-C123-001",
  "customer_sequence": 1,
  "payload": {
    "template_id": "order_shipped_v3",
    "channel": "SMS",
    "consent_status": "OPTED_IN",
    "parameters": {
      "first_name": "Asha",
      "order_ref": "ORD-77812",
      "eta_date": "2026-12-05"
    }
  }
}
```

The event's `consent_status` is an input assertion, not authorization to send; the adapter uses the current decision from the authorized consent lookup at dispatch.

### Sample delivery result — E2 quarantine

```json
{
  "schema_version": "1.0",
  "event_type": "contact.delivery_result",
  "result_id": "res-C123-002",
  "result_version": 1,
  "event_id": "evt-C123-002",
  "tenant_id": "T1",
  "customer_id": "C123",
  "customer_sequence": 2,
  "payload_revision": 1,
  "operation_id": null,
  "attempt_id": null,
  "status": "QUARANTINED",
  "provider_attempts": 0,
  "provider_ref": null,
  "error": {
    "class": "VALIDATION",
    "code": "TEMPLATE_PARAM_MISSING",
    "detail": "Required parameter eta_date is missing",
    "retryable": false
  },
  "is_terminal": false,
  "blocking": true,
  "recorded_at": "2026-12-02T09:15:34Z",
  "trace_id": "8a3c60f2b7d94e1c9f05a2d6e41b7c30"
}
```

| Status | Cursor advances? | Meaning |
|---|---|---|
| `PROVIDER_ACCEPTED` | Yes | Provider confirms acceptance of the logical operation. |
| `QUARANTINED` | No | Invalid or definitively rejected/exhausted head; repair/authorized resolution required. |
| `OUTCOME_UNKNOWN` | No | External acceptance cannot be determined; reconcile before any progression. |
| `SKIPPED` | Yes | Audited terminal omission only if no prior effect occurred or can still occur; cannot replay later. |

Intermediate pending, claimed and retry-wait states are internal. Result identity is tenant-scoped: `(tenant_id, result_id, result_version)`. `result_id` is stable per source event; versions increment atomically for recorded result changes. Consumers ignore older versions. `attempt_id` identifies the latest possibly-dispatched HTTP attempt and is null when no send was initiated. Errors are sanitized; `retryable` indicates automatic retry eligibility, not whether an operator may repair the event. ID or sequence conflicts never overwrite the original; audit/DLQ the incoming conflict, and hold an unresolved affected head if its identity is uncertain. A conflict involving an already resolved sequence never rolls back its cursor. `provider_attempts` counts durable possibly-dispatched send intents (including interrupted dispatch), not confirmed provider receipts; known unsent deferrals are excluded.

The dead-letter topic carries a restricted notice/reference, never a second work queue or a copy of the contact payload. See the [sample DLQ notice](contracts/dlq-notice-e2.json). Authorized operators resolve the payload through the adapter's protected work record.

### Illustrative provider transformation

`POST /messages` with TLS, tenant-scoped authorization and `Idempotency-Key: T1:evt-C123-001:r1`.

```json
{
  "recipient_ref": "C123",
  "template": "order_shipped_v3",
  "channel": "SMS",
  "variables": {"first_name": "Asha", "order_ref": "ORD-77812", "eta_date": "2026-12-05"}
}
```

Assumes a trusted tenant-scoped mapping resolves `C123` to a provider recipient reference; the real provider contract must be confirmed. The operator corrects the missing `eta_date` on E2 at its original sequence, never by republishing a new position. The consent lookup is the dispatch decision point. If the provider cannot validate a consent version/token itself, a revocation after the final authoritative lookup may race with an in-flight call; that limitation must be accepted explicitly, and retries must re-check consent before resending.

### Core data model (PostgreSQL, illustrative)

```sql
-- Authoritative per-(tenant, customer) head cursor and lease fence
customer_cursors (
  tenant_id, customer_id,                    -- PK (tenant_id, customer_id)
  next_sequence,                             -- next eligible customer_sequence
  head_status,                               -- ELIGIBLE | IN_FLIGHT | QUARANTINED | OUTCOME_UNKNOWN
  lease_epoch, lease_expires_at, updated_at
)

-- Bounded pending work items; quarantined heads stay here without holding workers
work_items (
  work_item_id,                              -- PK, e.g. work-T1-evt-C123-002
  tenant_id, customer_id, customer_sequence, -- UNIQUE (tenant_id, customer_id, customer_sequence)
  event_id, payload_hash, payload_revision,  -- UNIQUE (tenant_id, event_id)
  status, due_at, attempt_count, first_attempt_at,
  frozen_operation_id, consent_version, payload_jsonb
)

-- Per-dispatch HTTP attempt history (permit/circuit deferrals excluded)
send_attempts (
  attempt_id, work_item_id, operation_id, consent_version,
  outcome, provider_ref, started_at, finished_at
)

-- Committed alongside state transitions; relay marks published_at only after broker ACK
outbox_events (
  outbox_id, topic, tenant_id, result_id, result_version,
  payload_jsonb, created_at, published_at
)

-- Append-only operator repair/skip audit trail
audit_log (
  audit_id, tenant_id, work_item_id, actor, action,
  old_hash, new_hash, reason, created_at
)
```

## 5. Technical explanation

Read the [two-page design explanation](docs/technical-explanation.pdf) for Q1–Q6 and the material assumptions. This repository contains design artifacts only; no deployable implementation.

Design references: [Kafka consumer offset semantics](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html), [PostgreSQL row locking and SKIP LOCKED](https://www.postgresql.org/docs/current/sql-select.html).
