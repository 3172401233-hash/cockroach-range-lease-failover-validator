# Range Lease Failover Validator Design

## 1. Problem being modeled

The target failure chain combines four concurrent operations:

1. A range lease is transferred or a failed leaseholder is replaced.
2. The closed timestamp advances while the old leaseholder still has work in
   flight.
3. A range split changes the key partition and route metadata.
4. A network partition heals and delayed old-lease messages arrive.

A naive implementation can therefore have two effective lease generations,
accept a commit from a fenced old node, route a read through a retired parent
range, merge results from both split children at different timestamps, apply the
same transaction twice, or roll back a transaction the client already observed
as committed.

This project is a deterministic validator and safe protocol reference. It models
the decisions and durable identities that prevent those outcomes; it does not
simulate TCP, Raft elections, disk latency or real clock skew.

## 2. Deterministic execution model

Logical time is an integer millisecond value passed explicitly to every
operation. The cluster does not use threads, wall-clock timers or random
scheduling in the scripted narrative. Randomized campaigns use a seeded
`random.Random` and only choose deterministic action sequences.

There are two timestamp domains:

- `now_ms`: logical fault/convergence time used by lease expiry and the 3 second
  recovery budget.
- logical commit/closed timestamps: monotonic MVCC ordering values. Explicit
  scenario values make the old/new timestamp race reproducible.

The report records every state-changing event and successful read/scan
observation. The independent auditor rechecks the resulting state rather than
trusting the cluster's own success return values.

## 3. Core invariants

### 3.1 Unique range partition

The active `RangeDescriptor` set is a contiguous partition of the unbounded key
space using half-open ranges `[start, end)`. A split at key `k` produces
`[start, k)` and `[k, end)`, so `k` belongs to the right child. A merge replaces
two adjacent ranges with their union.

Every probe key, every stored key and every split boundary must match exactly
one active descriptor. The metadata authority asserts this after every split
and merge.

### 3.2 One current lease per range generation

`LeaseAuthority.current[range_id]` contains exactly one lease. Each lease has a
monotonic `term`; installing a transfer increments that term. The lease is a
fence token `(range_id, term, node_id)`.

All lease-sensitive operations validate the offered token before mutating state:

- key reads served by an explicit token;
- transaction commit;
- closed timestamp advancement;
- lease renewal;
- heartbeat delivery.

A token with a smaller term is rejected as `FENCED_LEASE`. A token for a retired
range is also rejected. The authority never replaces the current lease with an
older delayed message.

Lease expiry is checked for normal operations when a logical time is supplied,
but the safety boundary does not depend on expiry alone: a superseded term is
invalid forever even if its local expiry time is still in the future.

### 3.3 One closed timestamp per current generation

Each active range has one `ClosedTimestamp` value bound to the current lease
term. Advancement must be monotonic and must present the current lease token.

During lease transfer, the closed timestamp is rebound to the new term without
moving backwards. During split, both children inherit the parent's closed
timestamp. During merge, the new range uses the maximum of the two child closed
timestamps. This preserves the visibility frontier across lineage changes.

### 3.4 Transaction identity and commit durability

A transaction is identified by a stable `txn_id`. The transaction registry acts
as the durable commit record in the model. A commit proceeds only after:

1. the lease token is valid for the target range;
2. every mutation key is inside the active range;
3. the transaction ID is not already committed.

The commit record is marked `COMMITTED` and the MVCC mutations are applied with
the chosen commit timestamp. A retry carrying the same transaction ID receives
the existing result and applies no mutations. The MVCC store additionally keys
applied mutations by `(txn_id, key)` and keeps one version per transaction/key.

Only `PENDING` transactions can be rolled back. A committed transaction raises
`TransactionAlreadyCommitted`; stale lease rollback attempts are fenced first.

### 3.5 Snapshot read isolation across split

A single-key read resolves the current authoritative route unless a versioned
cache is supplied. A stale cache with an older metadata version is rejected and
the client refreshes once.

A scan over a span that crosses split boundaries is coordinated by the cluster:

1. resolve all active ranges overlapping the requested span;
2. validate each current lease;
3. query each intersection at the same `read_ts`;
4. merge disjoint key sets.

Thus a scan cannot return rows from a retired parent as one range result, and all
segments use the same logical read timestamp.

## 4. Scripted incident timeline and why it fails safely

The end-to-end narrative (`scenario.run_narrative`) uses these deterministic
times:

1. `t=100`: node-a holds range 1 term 1 and has an in-flight `txn-race` request.
2. `t=200`: node-a is partitioned. Ranges 2 and 3 on nodes c and b continue
   commits and reads.
3. `t=800`: range 1 is transferred to node-b and term 2 is installed. Recovery
   is recorded as `800 - 200 = 600 ms`.
4. `t=850`: node-b commits `txn-race` at timestamp 1000 and the client
   acknowledges it.
5. `t=950`: the new generation advances range 1 closed timestamp to 1000.
6. `t=1000`: the old node attempts the same transaction with term 1 and old
   timestamp 900. The commit gate raises `FENCED_LEASE`; no write is applied.
7. `t=1050/1100`: old closed advancement and old-token rollback are fenced. A
   later untokenized rollback is rejected because the transaction is committed.
8. `t=1200`: range 1 splits at `key-002000` into ranges 4 and 5 with metadata
   version 2. Both inherit closed timestamp 1000 and leases on node-b.
9. `t=1400`: a cache holding metadata version 1 routes `key-001000` to retired
   range 1 and is rejected as `STALE_ROUTE`; refresh routes it to range 4.
10. `t=1500`: a scan of the old parent span uses ranges 4 and 5 at timestamp
    1100 and returns one consistent segment set.
11. `t=2000`: node-a heals. Two queued old-generation heartbeat/renewal
    messages are rejected. The partition-to-heal recovery record is
    `2000 - 200 = 1800 ms`, below the 3000 ms budget.
12. `t=2050`: direct old-lease renewal is fenced.
13. `t=2100/2150`: a full-keyspace scan and split-boundary probes verify the
    final partition and committed values.

The final auditor reports zero mapping, lease, closed-timestamp, read
isolation, loss, duplicate-application, recovery and bound violations.

## 5. Bounded resources

`ResourceLimits` defines fixed caps for every structure that can grow with
failover history:

- active ranges and lease/closed slots;
- retained lease generations per range;
- retained closed timestamp records per range;
- retained split/merge metadata records;
- active/waiting requests;
- transaction records;
- events.

`RequestLedger` rejects a new active request when capacity is reached and tracks
high-water mark and full-queue rejections. `ResourceAccountant` records high
water marks for the report. Bounded `deque` histories prevent per-range generation
or timestamp history from growing without limit.

The default campaign stays far below these limits. Small-limit unit tests verify
that cap violations are explicit `LimitExceeded` errors rather than unbounded
memory growth.

## 6. Verification strategy

The test suite has three layers:

1. **Unit tests** for `KeyRange`, metadata split/merge, lease fencing, closed
   timestamp monotonicity, route caches, MVCC idempotency, request queues and
   limit enforcement.
2. **Scripted end-to-end narrative** mapping each sentence of the incident to
   an explicit attempt/assertion and independent audit.
3. **Seeded chaos campaigns** with 25–100 interleaved actions per seed covering
   reads, writes, transfers, closed advances, splits, merges, stale routes,
   stale leases, duplicate commits and partition/heal races.

The naive baseline (`legacy.py`) is run with the same incident shape and is
expected to reproduce dual leases, duplicate application, acknowledged
rollback, stale route acceptance and a cross-split mixed read. This prevents
the validator from being vacuous: the unsafe behavior is demonstrably reachable
in the modeled failure chain, while the safe protocol rejects or deduplicates
it.

## 7. Correctness argument sketch

Assume every cluster operation in the safe engine is atomic in the deterministic
single-threaded model and every public mutation passes its gate.

- **Unique routing:** split/merge replace the active partition with a checked
  contiguous half-open partition and increment the metadata version. Stale
  caches cannot dispatch without a version check. Therefore a key has one current
  route and a stale request is refreshed or rejected.
- **Single lease generation:** lease installation is the only operation that
  changes the current term, and terms are monotonic. Every lease-sensitive
  mutation compares the offered token with the current token. Older messages
  cannot mutate state or renew authority.
- **Closed timestamp safety:** closed state is created with and rebound to the
  current lease term, advanced only monotonically by a valid token, and inherited
  across split/merge. Thus each active range has one generation-bound frontier.
- **Transaction safety:** a committed ID is retained and returned idempotently;
  storage applies each `(txn_id,key)` once. Commit requires a valid current lease
  and active range. Rollback cannot change a committed record. Hence acknowledged
  transactions remain present and are not applied twice.
- **Read consistency:** scans use the current partition and one read timestamp
  across disjoint segments; single reads check their route bounds. The auditor
  independently checks observations and final state.

The seeded campaigns exercise many interleavings but are not a formal proof of
all possible distributed schedules. The module is intended as an executable
protocol specification and regression validator.

## 8. Mapping to a production CockroachDB-like system

| Model guard | Production mechanism |
| --- | --- |
| Monotonic lease `term`/fence token | Durable range lease record, lease epoch/sequence and Raft/proposal fencing; stale lease proposals rejected by range metadata or storage |
| `LeaseAuthority` current term | Replicated range descriptor/lease state and leader-backed metadata; network-delayed old heartbeats cannot overwrite newer state |
| Closed timestamp bound to lease term | Closed timestamp propagation, range closed timestamps and closedtimestamp storage checks |
| Atomic metadata version + half-open split/merge | Atomic split/merge transactions, range descriptor versions, meta ranges and barrier/cutover |
| `RouteCache` version refresh | SQL gateway/range cache with descriptor invalidation, range lookup and retry on `RangeNotFound`/stale descriptor errors |
| Shared-timestamp multi-range scan | Distributed SQL planner splits spans by current ranges, uses a consistent snapshot timestamp and merges ordered streams |
| Transaction ID registry and `(txn_id,key)` identity | MVCC transaction records, intent resolution, commit records and idempotent retry/replay |
| No rollback after commit | Transaction commit is durable and linearizable; recovery replays committed records rather than letting stale leaseholders delete them |
| 3 second logical budget | Production SLA must be validated with real heartbeat intervals, Raft election/lease transfer time, network RTT and process restart measurements |
| Fixed validator caps | Production admission control, queue limits, descriptor GC/retention, transaction record GC and memory budgets |

## 9. Non-goals

- No real network packets, processes, Raft consensus, disk I/O or clock
  synchronization.
- No benchmark of actual CockroachDB throughput or latency; timings are
  deterministic logical budgets.
- No full SQL parser/optimizer or cross-range distributed transaction protocol.
  The modeled transaction is scoped to one resolved range; multi-range SQL
  transactions would additionally require distributed commit coordination.
- The chaos campaign is a deterministic regression suite, not exhaustive model
  checking of every possible message schedule.
