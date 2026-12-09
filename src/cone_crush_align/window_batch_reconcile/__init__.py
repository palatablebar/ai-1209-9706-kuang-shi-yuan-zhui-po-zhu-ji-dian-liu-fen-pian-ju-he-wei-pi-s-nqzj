"""Compatibility alias for window batch reconciliation (canonical: window_reconcile)."""

from cone_crush_align.window_reconcile.contracts import (
    AlarmPublishPolicy,
    PublicationDecision,
    ReconciliationReport,
    SegmentIntakeResult,
    WindowBenchmarkMetrics,
    WindowServiceError,
    WindowSettlement,
)
from cone_crush_align.window_reconcile.replay import run_window_benchmark, run_window_replay
from cone_crush_align.window_reconcile.service import WindowReconcileService, decide_alarm_publication

WindowBatchCoordinator = WindowReconcileService
WindowSettlementService = WindowReconcileService

__all__ = [
    "AlarmPublishPolicy",
    "PublicationDecision",
    "ReconciliationReport",
    "SegmentIntakeResult",
    "WindowBenchmarkMetrics",
    "WindowBatchCoordinator",
    "WindowReconcileService",
    "WindowSettlementService",
    "WindowServiceError",
    "WindowSettlement",
    "decide_alarm_publication",
    "run_window_benchmark",
    "run_window_replay",
]
