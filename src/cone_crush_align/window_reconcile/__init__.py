"""Windowed batch continuation, out-of-order reconciliation, and overload alarm publication.

Public entry points:

- :class:`WindowReconcileService` — persistent window/segment assembly and settlement.
- :func:`decide_alarm_publication` — system-owned early/final publication policy.
- :func:`run_window_replay` — deterministic reconnect/backfill/rollback scenario.
- :func:`run_window_benchmark` — 1000-reading time/memory budget benchmark.
"""

from .contracts import (
    AlarmPublishPolicy,
    PublicationDecision,
    ReconciliationReport,
    SegmentIntakeResult,
    WindowBenchmarkMetrics,
    WindowServiceError,
    WindowSettlement,
)
from .replay import build_stall_replay_segments, run_window_benchmark, run_window_replay
from .service import WindowReconcileService, decide_alarm_publication
from .store import WindowLedgerStore

WindowBatchCoordinator = WindowReconcileService
WindowSettlementService = WindowReconcileService

__all__ = [
    "AlarmPublishPolicy",
    "PublicationDecision",
    "ReconciliationReport",
    "SegmentIntakeResult",
    "WindowBenchmarkMetrics",
    "WindowBatchCoordinator",
    "WindowLedgerStore",
    "WindowReconcileService",
    "WindowSettlementService",
    "WindowServiceError",
    "WindowSettlement",
    "build_stall_replay_segments",
    "decide_alarm_publication",
    "run_window_benchmark",
    "run_window_replay",
]
