# Cockroach Range Lease Failover Validator

A pure-Python, deterministic validator and safe protocol reference for a
CockroachDB-style distributed SQL cluster. It models range lease generations,
closed timestamps, split/merge metadata, versioned route caches, MVCC
transactions, delayed network messages, bounded waiting queues and fault
convergence.

The validator does not connect to a real database or open sockets. It turns the
failure chain in the task into repeatable in-process timelines and asserts the
required safety gates. A deliberately naive baseline reproduces the original
symptoms; the safe cluster and deterministic chaos campaigns remain at zero
violations.

## Required guarantees mapped to implementation

| Requirement | Enforcement | Verification |
| --- | --- | --- |
| One valid leaseholder and closed timestamp per range generation | `LeaseAuthority` keeps one current lease per range; each lease has a monotonic `term`/fence token; `ClosedTimestampManager` binds state to that term | `audit_leases_and_closed` |
| Old lease cannot read, write, commit, advance closed timestamp or renew | Every commit/read/closed/renew/heartbeat path validates the offered token against the current term; older terms raise `FENCED_LEASE` | Narrative attempts and lease tests |
| Network recovery cannot resurrect an old lease | Delayed heartbeats/renewals are delivered after heal and rejected; authority never downgrades a term | Narrative `network-heal-stale-lease` and transaction tests |
| Split/merge routes to exactly one interval | `MetadataAuthority` publishes a monotonic metadata version and atomically replaces a contiguous half-open partition `[start,end)` | Topology probes, split/merge tests and auditor |
| Stale route after split cannot return cross-split mixed data | Old cache version raises `STALE_ROUTE`; client refreshes and retries; scans use one shared timestamp and one segment per active child | Split routing tests and scan audit |
| Confirmed transaction is not lost or rolled back | Committed transaction records and MVCC versions are durable in the model; retries use transaction ID idempotency; rollback only applies to `PENDING` | `audit_transactions` and end-to-end narrative |
| Zero duplicate applications | `(txn_id,key)` application identity and one MVCC version per transaction key; duplicate commit returns the existing record | Transaction tests and campaign counts |
| Fault convergence at most 3 seconds | Every recovery record stores deterministic `elapsed_ms`; `ResourceLimits.recovery_deadline_ms=3000` rejects over-budget runs | Recovery tests and report gate |
| Fixed upper bounds | Counts/capacities for ranges, lease slots/generations, closed slots/history, metadata records, waiting requests, transactions and events | `ResourceLimits`, `RequestLedger`, resource report |
| Unaffected ranges keep serving | The narrative keeps ranges 2 and 3 on separate nodes and performs commits/reads while node-a is partitioned | Narrative assertions and gate counter |

## One-minute run

```bash
# Compile all modules, run 30 unittest cases, and run the quick gate.
./run_checks.sh

# Quick deterministic campaign (one seed, 35 chaos steps).
python3 run_validator.py --quick --fail-on-failure

# Full campaign (four seeds, 100 chaos steps per seed).
python3 run_validator.py --full --fail-on-failure

# Standard-library tests only.
python3 -m unittest discover -s tests -v

# pytest is also supported when installed.
python3 -m pytest -q

# Custom deterministic run and JSON output.
python3 run_validator.py --seeds 82299,82300 --steps 100 --output /tmp/range-report.json

# Print the complete scripted failure narrative as JSON.
python3 -m range_lease_failover narrative --seeds 82299
```

`run_checks.sh` uses only the Python standard library and exits non-zero if any
test or gate fails. The default report files are:

- `artifacts/range-lease-failover-report.json` — full narratives, chaos
  campaigns, audit violations, metrics, recovery timings and resource highs.
- `artifacts/result.json` — CI-friendly gate summary.

## Current deterministic result

The repository was checked with Python 3.14.4. `./run_checks.sh` runs 30
`unittest` cases successfully; the same suite also passes under pytest 9.2.0.

For the full command `python3 run_validator.py --full --fail-on-failure`, the
gate reports:

| Gate | Threshold | Observed |
| --- | ---: | ---: |
| Audited narratives + chaos runs | 8 runs | all `ok` |
| Lost acknowledged transactions | 0 | 0 |
| Duplicate application effects | 0 | 0 |
| Unique range mapping violations | 0 | 0 |
| Lease generation violations | 0 | 0 |
| Closed timestamp generation violations | 0 | 0 |
| Cross-generation read isolation violations | 0 | 0 |
| Recovery deadline violations | 0 | 0 |
| Maximum deterministic convergence time | `<= 3000 ms` | `1800 ms` |
| Rejected dangerous interleavings across four narratives | at least 6/run | 24 total |
| Unaffected-range successful operations | at least 3/run | 12 total |
| Bounds violations | 0 | 0 |

The resource high-water marks in the full four-seed campaign were below every
fixed limit: 7 active ranges / 24, 7 current lease slots / 24, 6 retained lease
generations per range / 32, 7 closed slots / 24, 9 closed-history records per
range / 32, 21 metadata records / 256, 1 active waiting request / 64, 24
transaction records / 2048 and 131 events / 20000.

## The naive baseline reproduces the described incident

`range_lease_failover.legacy.run_legacy_narrative()` deliberately omits term
fencing, metadata-version validation, transaction idempotency and committed
rollback protection. Under the same scripted timeline it records:

- 1 dual active lease generation after network healing;
- 1 duplicate application of the same acknowledged transaction;
- 1 acknowledged transaction rolled back after old-lease recovery;
- 1 cross-split mixed read through a stale parent route;
- 1 accepted stale route.

The safe narrative performs the same interleavings, but every dangerous attempt
is rejected or deduplicated and the final audit is clean.

## API example

```python
from range_lease_failover import (
    Mutation,
    RangeLeaseCluster,
    ResourceLimits,
    Transaction,
)

cluster = RangeLeaseCluster(ResourceLimits())
old_lease = cluster.current_lease(1)
new_lease = cluster.transfer_lease(1, "node-b", now_ms=800)

cluster.commit_transaction(
    Transaction("txn-1", 1, [Mutation("key-001000", "value")]),
    lease=new_lease,
    commit_ts=1000,
    now_ms=850,
    acknowledge=True,
)

cluster.split_range(1, "key-002000", now_ms=1200)
cluster.client_read_with_refresh("key-001000", read_ts=1000, now_ms=1300)

from range_lease_failover.verifier import assert_healthy
report = assert_healthy(cluster)
assert report["ok"]
```

## Layout

```text
range_lease_failover/
  model.py        # KeyRange, Lease, ClosedTimestamp, descriptors, limits, errors
  bounded.py      # bounded request ledger and resource high-water accounting
  topology.py     # monotonic metadata authority, split/merge, route cache
  leases.py       # lease term fencing and closed-timestamp ownership
  storage.py      # MVCC versions and idempotent transaction registry
  cluster.py      # safe cluster orchestration and deterministic observations
  verifier.py     # independent invariant audit and gate counts
  legacy.py       # naive buggy baseline that reproduces the incident
  scenario.py     # exact lease-transfer/split/closed/heal narrative
  campaign.py     # seeded randomized interleaving campaigns
  acceptance.py   # multi-seed gates and JSON/result reports
  cli.py          # command-line interface
tests/            # 30 unittest cases, also pytest-compatible
docs/DESIGN.md    # state machine, proof sketch and production mapping
run_validator.py  # root CLI entry point
run_checks.sh     # compile + unittest + quick acceptance gate
```

## Scope and production mapping

This is a protocol-logic validator, not a replacement for CockroachDB's Raft,
replica replication, real clock synchronization, disk WAL or network stack.
`docs/DESIGN.md` maps each in-process guard to the corresponding production
mechanism: durable range metadata/Raft lease records, monotonic lease epochs or
fencing tokens, closed-timestamp propagation, range descriptor versions,
split/merge atomic cutover, transaction records and idempotent replay.
