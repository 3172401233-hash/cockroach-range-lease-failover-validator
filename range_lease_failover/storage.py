"""In-memory MVCC storage and idempotent transaction records."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Optional

from .model import KeyRange, LimitExceeded, Transaction


@dataclass(frozen=True)
class Version:
    key: str
    timestamp: int
    sequence: int
    value: Any
    txn_id: str
    range_id: int

    def as_dict(self) -> dict[str, Any]:
        return {
            "key": self.key,
            "timestamp": self.timestamp,
            "sequence": self.sequence,
            "value": self.value,
            "txn_id": self.txn_id,
            "range_id": self.range_id,
        }


class MVCCStore:
    """Append-only multi-version key store.

    A transaction/key pair is applied at most once.  Repeated delivery is
    counted as a duplicate attempt, never as a second mutation effect.
    """

    def __init__(self):
        self.versions: dict[str, list[Version]] = {}
        self.applied_txn_keys: set[tuple[str, str]] = set()
        self.applied_mutation_count = 0
        self.duplicate_apply_attempts = 0
        self.duplicate_application_effects = 0
        self._sequence = 0

    def apply_transaction(self, transaction: Transaction, commit_ts: int, range_id: int) -> int:
        applied = 0
        for mutation in transaction.mutations:
            identity = (transaction.txn_id, mutation.key)
            if identity in self.applied_txn_keys:
                self.duplicate_apply_attempts += 1
                continue
            self.applied_txn_keys.add(identity)
            self._sequence += 1
            version = Version(
                key=mutation.key,
                timestamp=commit_ts,
                sequence=self._sequence,
                value=mutation.value,
                txn_id=transaction.txn_id,
                range_id=range_id,
            )
            self.versions.setdefault(mutation.key, []).append(version)
            self.versions[mutation.key].sort(key=lambda item: (item.timestamp, item.sequence))
            self.applied_mutation_count += 1
            applied += 1
        return applied

    def read(self, key: str, at_timestamp: int) -> Optional[Version]:
        candidates = [version for version in self.versions.get(key, []) if version.timestamp <= at_timestamp]
        if not candidates:
            return None
        return max(candidates, key=lambda version: (version.timestamp, version.sequence))

    def read_value(self, key: str, at_timestamp: int) -> Any:
        version = self.read(key, at_timestamp)
        return version.value if version is not None else None

    def scan(self, key_range: KeyRange, at_timestamp: int) -> dict[str, Version]:
        result: dict[str, Version] = {}
        for key, versions in self.versions.items():
            if not key_range.contains(key):
                continue
            visible = [version for version in versions if version.timestamp <= at_timestamp]
            if visible:
                result[key] = max(visible, key=lambda version: (version.timestamp, version.sequence))
        return result

    def version_count(self) -> int:
        return sum(len(versions) for versions in self.versions.values())

    def report(self) -> dict[str, int]:
        return {
            "keys_with_versions": len(self.versions),
            "version_records": self.version_count(),
            "applied_mutations": self.applied_mutation_count,
            "duplicate_apply_attempts": self.duplicate_apply_attempts,
            "duplicate_application_effects": self.duplicate_application_effects,
        }


class TransactionRegistry:
    """Durable-looking transaction records used for commit idempotency."""

    def __init__(self, limit: int):
        self.limit = limit
        self.records: dict[str, Transaction] = {}

    def register(self, transaction: Transaction) -> Transaction:
        existing = self.records.get(transaction.txn_id)
        if existing is not None:
            return existing
        if len(self.records) >= self.limit:
            raise LimitExceeded(
                "transaction registry limit reached",
                code="TRANSACTION_LIMIT_EXCEEDED",
                details={"limit": self.limit, "current": len(self.records), "txn_id": transaction.txn_id},
            )
        self.records[transaction.txn_id] = transaction
        return transaction

    def get(self, txn_id: str) -> Transaction | None:
        return self.records.get(txn_id)

    def committed(self) -> list[Transaction]:
        return [txn for txn in self.records.values() if txn.status == "COMMITTED"]

    def acknowledged(self) -> list[Transaction]:
        return [txn for txn in self.records.values() if txn.acknowledged and txn.status == "COMMITTED"]
