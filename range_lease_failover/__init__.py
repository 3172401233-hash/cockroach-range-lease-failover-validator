"""Deterministic validator for CockroachDB-style range lease failover."""

from .bounded import RequestLedger, ResourceAccountant
from .cluster import (
    CommitResult,
    MergeResult,
    RangeLeaseCluster,
    ReadResult,
    ScanResult,
    SplitResult,
)
from .leases import ClosedTimestampManager, LeaseAuthority
from .model import (
    RECOVERY_DEADLINE_MS,
    ClientRequest,
    ClosedTimestamp,
    FencedLeaseError,
    KeyRange,
    Lease,
    LimitExceeded,
    Mutation,
    RangeDescriptor,
    RangeLeaseError,
    ResourceLimits,
    StaleRouteError,
    StaleClosedTimestampError,
    Transaction,
    TransactionAlreadyCommitted,
)
from .storage import MVCCStore, TransactionRegistry
from .topology import MetadataAuthority, RouteCache

__version__ = "1.0.0"

__all__ = [
    "RECOVERY_DEADLINE_MS",
    "ClientRequest",
    "ClosedTimestamp",
    "ClosedTimestampManager",
    "CommitResult",
    "FencedLeaseError",
    "KeyRange",
    "Lease",
    "LeaseAuthority",
    "LimitExceeded",
    "MergeResult",
    "MetadataAuthority",
    "MVCCStore",
    "Mutation",
    "RangeDescriptor",
    "RangeLeaseCluster",
    "RangeLeaseError",
    "RequestLedger",
    "ReadResult",
    "ResourceAccountant",
    "ResourceLimits",
    "RouteCache",
    "ScanResult",
    "SplitResult",
    "StaleRouteError",
    "StaleClosedTimestampError",
    "Transaction",
    "TransactionAlreadyCommitted",
    "TransactionRegistry",
    "__version__",
]
