# Kafka Scenarios - Architecture Diagrams

Mermaid diagrams illustrating each scenario's before/after flow.

---

## Scenario 1: Producer Acknowledgment Modes

### Before — `acks=1`, No Idempotence

```mermaid
sequenceDiagram
    participant P as Producer
    participant L as Leader Broker
    participant F as Follower Broker
    participant D as Downstream

    P->>L: Send(acks=1): Payment ORD-001
    L-->>P: ACK received
    Note over L,F: Follower replication pending...
    Note over L: 💥 Leader crashes!
    Note over F: Message NOT replicated
    P->>L: Retry same message (no idempotence)
    Note over L: ⚠️ New leader elected
    P->>L: Send ORD-001 (duplicate possible)
    Note right of P: ❌ Message lost OR duplicated
    Note right of D: Downstream never sees payment
```

### After — `acks=all` + Idempotent

```mermaid
sequenceDiagram
    participant P as Producer<br/>(idempotent)
    participant L as Leader Broker
    participant F1 as Follower 1
    participant F2 as Follower 2
    participant D as Downstream

    P->>L: Send(acks=all): Payment ORD-001
    L->>F1: Replicate
    L->>F2: Replicate
    F1-->>L: ACK
    F2-->>L: ACK
    L-->>P: ACK (all ISR confirmed)
    Note over P: ✅ Guaranteed durability
    Note over L: 💥 Leader crashes (safe)
    F1->>F1: New leader elected
    P->>F1: Retry ORD-001 (idempotent)
    Note over F1: PID + sequence check
    F1-->>P: ACK (duplicate rejected)
    Note right of D: Downstream receives exactly once
```

---

## Scenario 2: Offset Commit Modes

### Before — Auto-Commit

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant C as Consumer<br/>(auto-commit)
    participant DB as Database

    K->>C: Message: TX-002 ($5000 WireTransfer)
    C-->>K: Auto-commit offset (every 5s)
    Note over C: Offset committed at T=3s
    C->>DB: Write fraud record
    Note over DB: 💥 DB write fails!
    Note over K: ⚠️ Offset already committed
    Note over C: Message SKIPPED FOREVER
    Note right of DB: ❌ $5000 fraud alert LOST
```

### After — Manual Sync Commit

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant C as Consumer<br/>(enableAutoCommit=false)
    participant DB as Database

    K->>C: Message: TX-002 ($5000 WireTransfer)
    C->>DB: Write fraud record
    Note over DB: 💥 DB write fails
    C->>C: Retry (max 3 attempts)
    C->>DB: Write fraud record (attempt 2)
    Note over DB: 💥 DB write fails again
    C->>DB: Write fraud record (attempt 3)
    DB-->>C: Success
    C->>K: commitSync(offset)
    Note over K: ✅ Offset committed
    Note right of DB: No fraud alerts lost
```

---

## Scenario 3: Partitioning & Consumer Scaling

### Before — Consumers > Partitions

```mermaid
graph LR
    subgraph Kafka Topic [8 Partitions]
        P1[P0]
        P2[P1]
        P3[P2]
        P4[P3]
        P5[P4]
        P6[P5]
        P7[P6]
        P8[P7]
    end

    subgraph Consumer Group [12 Consumers]
        C1[C1 ✅]
        C2[C2 ✅]
        C3[C3 ✅]
        C4[C4 ✅]
        C5[C5 ✅]
        C6[C6 ✅]
        C7[C7 ✅]
        C8[C8 ✅]
        C9[C9 ❌ IDLE]
        C10[C10 ❌ IDLE]
        C11[C11 ❌ IDLE]
        C12[C12 ❌ IDLE]
    end

    P1 --> C1
    P2 --> C2
    P3 --> C3
    P4 --> C4
    P5 --> C5
    P6 --> C6
    P7 --> C7
    P8 --> C8
    P9 -.-> C9
    P10 -.-> C10
    P11 -.-> C11
    P12 -.-> C12

    style C9 fill:#f88
    style C10 fill:#f88
    style C11 fill:#f88
    style C12 fill:#f88
```

### After — Consumers = Partitions

```mermaid
graph LR
    subgraph Kafka Topic [8 Partitions]
        P1[P0]
        P2[P1]
        P3[P2]
        P4[P3]
        P5[P4]
        P6[P5]
        P7[P6]
        P8[P7]
    end

    subgraph Consumer Group [8 Consumers]
        C1[C1 ✅]
        C2[C2 ✅]
        C3[C3 ✅]
        C4[C4 ✅]
        C5[C5 ✅]
        C6[C6 ✅]
        C7[C7 ✅]
        C8[C8 ✅]
    end

    P1 --> C1
    P2 --> C2
    P3 --> C3
    P4 --> C4
    P5 --> C5
    P6 --> C6
    P7 --> C7
    P8 --> C8

    Note1[Partition Key = userId] -.-> P1
    Note1 -.-> P2
    Note1 -.-> P3

    style C1 fill:#8f8
    style C2 fill:#8f8
    style C3 fill:#8f8
    style C4 fill:#8f8
    style C5 fill:#8f8
    style C6 fill:#8f8
    style C7 fill:#8f8
    style C8 fill:#8f8
```

---

## Scenario 4: Rebalances

### Before — Crash + Auto-Commit → Duplicates

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant P1 as Pod-1
    participant P2 as Pod-2
    participant DB as Downstream DB

    Note over K: Initial: Pod-1 assigned partitions 0-5
    K->>P1: Messages EVT-001 through EVT-012
    P1->>DB: Process EVT-001
    P1->>DB: Process EVT-002
    Note over P1: 💥 Pod-1 CRASHES!
    Note over K: Auto-commit offset = 5 (in-flight lost)
    Note over K: Rebalance triggered
    K->>P2: Assign partitions 0-5
    K->>P2: Redeliver EVT-006 through EVT-012
    K->>P2: Redeliver EVT-003 through EVT-005
    P2->>DB: Process EVT-003 (already done)
    P2->>DB: Process EVT-004 (already done)
    P2->>DB: Process EVT-005 (already done)
    Note over DB: ⚠️ DUPLICATES created
    Note over DB: ❌ Data integrity corrupted
```

### After — Manual Commit + Idempotency

```mermaid
sequenceDiagram
    participant K as Kafka Broker
    participant P1 as Pod-1
    participant P2 as Pod-2
    participant DB as Downstream DB
    participant Dedup as Dedup Store

    Note over K: Initial: Pod-1 assigned partitions 0-5
    K->>P1: Messages EVT-001 through EVT-012
    P1->>DB: Process EVT-001
    P1->>Dedup: Mark EVT-001 processed
    P1->>K: commitSync(offset=1)
    P1->>DB: Process EVT-002
    P1->>Dedup: Mark EVT-002 processed
    P1->>K: commitSync(offset=2)
    Note over P1: 💥 Pod-1 CRASHES!
    Note over K: Offset = 2 (committed after each message)
    Note over K: Rebalance triggered
    K->>P2: Assign partitions 0-5
    K->>P2: Redeliver from offset 2 (EVT-003)
    P2->>DB: Process EVT-003
    P2->>Dedup: Mark EVT-003 processed
    P2->>K: commitSync(offset=3)
    Note over DB: ✅ No duplicates
    Note over Dedup: Idempotency protects against any overlap
```

---

## Scenario 5: Multiple Producers & Consumers

### Before — Two Consumer Groups → Same DB

```mermaid
graph LR
    subgraph Producers
        PE[Producer East]
        PW[Producer West]
    end

    T[Topic: user-events]

    subgraph Consumer Groups
        GE[Consumer Group: region-east<br/>(4 instances)]
        GW[Consumer Group: region-west<br/>(4 instances)]
    end

    DB[(Central DB)]

    PE --> T
    PW --> T
    T --> GE
    T --> GW
    GE --> DB
    GW --> DB

    style DB fill:#f88
    style GE fill:#ff9
    style GW fill:#ff9
```

### After — Shared Consumer Group

```mermaid
graph LR
    subgraph Producers
        PE[Producer East]
        PW[Producer West]
    end

    T[Topic: user-events]

    subgraph Shared Consumer Group
        CE[Consumer East<br/>(2 instances)]
        CW[Consumer West<br/>(2 instances)]
    end

    DB[(Central DB)]

    PE --> T
    PW --> T
    T --> CE
    T --> CW
    CE --> DB
    CW --> DB

    style DB fill:#8f8
    style CE fill:#8f8
    style CW fill:#8f8

    Note[Same groupId = each message<br/>consumed ONCE total] -.-> T
```

---

## Scenario 6: Exactly-Once Semantics (EOS)

### Before — No Transactions

```mermaid
sequenceDiagram
    participant I as Input Topic
    participant C as Consumer
    participant P as Producer
    participant O as Output Topic
    participant K as Offset Store

    I->>C: Read ORD-A1
    C->>P: Transform
    P->>O: Write output-A1 ✅
    I->>C: Read ORD-A2
    C->>P: Transform
    P->>O: Write output-A2 ✅
    I->>C: Read ORD-A3
    C->>P: Transform
    P->>O: Write output-A3 ✅
    Note over C: 💥 CRASH before commit!
    Note over K: Offset NOT committed
    Note over C: Restart → reprocess ALL
    I->>C: Read ORD-A1 (again)
    P->>O: Write output-A1 (DUPLICATE)
    Note over O: ⚠️ Inconsistent state
```

### After — Transactional Read-Process-Write

```mermaid
sequenceDiagram
    participant I as Input Topic<br/>(isolation=readCommitted)
    participant C as Consumer
    participant P as Transactional Producer
    participant O as Output Topic
    participant K as Offset Store

    P->>P: beginTransaction()
    I->>C: Read ORD-A1, A2, A3
    C->>P: Transform all
    P->>O: Write output-A1, A2, A3 (in tx)
    P->>K: Add offset commit to tx
    Note over P: 💥 CRASH before commit!
    P->>P: abortTransaction()
    Note over O: No output written
    Note over K: No offset committed
    Note over P: Restart
    P->>P: beginTransaction()
    I->>C: Read ORD-A1, A2, A3 (same messages)
    C->>P: Transform all
    P->>O: Write output-A1, A2, A3 (in tx)
    P->>K: Add offset commit to tx
    P->>P: commitTransaction()
    Note over P: ✅ Atomic: all or nothing
    Note over O: Consistent state guaranteed
```

---

## Summary — Architecture Decision Matrix

```mermaid
graph TD
    Start[Data Criticality Assessment]

    Start --> Critical{Is data critical?<br/>Payments, Orders, Fraud?}
    Critical -->|Yes| A1[Use acks=all + idempotent producer]
    Critical -->|No| A2[acks=1 acceptable<br/>Analytics, logs]

    Start --> B1{Processing failure<br/>tolerance?}
    B1 -->|Zero tolerance| B2[Disable auto-commit<br/>Manual commitSync after processing]
    B1 -->|Some tolerance| B3[Auto-commit OK<br/>with idempotent consumer]

    Start --> C1{Scaling needs?}
    C1 -->|High throughput| C2[Increase partitions<br/>Match consumers = partitions]
    C1 -->|Moderate| C3[Start with 3-6 partitions]

    Start --> D1{Multi-region?<br/>Multi-consumer groups?}
    D1 -->|Yes| D2[Shared consumer group ID<br/>or leader election]
    D1 -->|No| D3[Standard single group]

    Start --> E1{ETL / Read-Process-Write?}
    E1 -->|Yes| E2[Transactional producer<br/>Exactly-Once Semantics]
    E1 -->|No| E3[At-least-once with idempotency]

    style A1 fill:#8f8
    style B2 fill:#8f8
    style C2 fill:#8f8
    style D2 fill:#8f8
    style E2 fill:#8f8
    style A2 fill:#ff9
    style B3 fill:#ff9
```
