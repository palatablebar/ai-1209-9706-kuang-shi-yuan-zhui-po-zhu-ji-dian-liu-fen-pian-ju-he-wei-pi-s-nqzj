"""Compatibility alias for the window continuation / batch settlement layer.

The canonical implementation lives in :mod:`cone_crush_align.window_reconcile`;
this package exposes the same contracts and service under the
``window_continuation`` name used by the batch-entry continuation protocol.
"""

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

__all__ = [
    "AlarmPublishPolicy",
    "PublicationDecision",
    "ReconciliationReport",
    "SegmentIntakeResult",
    "WindowBenchmarkMetrics",
    "WindowReconcileService",
    "WindowServiceError",
    "WindowSettlement",
    "decide_alarm_publication",
    "run_window_benchmark",
    "run_window_replay",
]
