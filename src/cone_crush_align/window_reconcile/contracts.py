"""Contracts for windowed batch continuation, out-of-order reconciliation, and alarm publication."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Mapping


@dataclass(frozen=True)
class AlarmPublishPolicy:
    """System-owned rules deciding *when* an overload warning is published.

    The system never waits blindly for every segment (that could delay stall
    handling) and never fires on a sparse partial window (that could cause a
    false stop).  Early publication requires a severe partial signal plus a
    minimum coverage and active-sample floor; the authoritative final
    publication is emitted only after segmented-vs-whole reconciliation passes.
    """

    final_alarm_threshold: float = 0.72
    early_immediate_threshold: float = 0.80
    early_min_coverage: float = 0.25
    early_min_active_samples: int = 6
    reconcile_tol: float = 1e-9
    reconcile_quarantine_tol: float = 1e-5
    auto_publish_early: bool = True
    settle_batch_prefix: str = "window:"

    @classmethod
    def from_mapping(cls, cfg: Any) -> "AlarmPublishPolicy":
        if not isinstance(cfg, dict):
            return cls()
        return cls(
            final_alarm_threshold=float(cfg.get("final_alarm_threshold", cfg.get("overload_alarm_threshold", 0.72))),
            early_immediate_threshold=float(cfg.get("early_immediate_threshold", 0.80)),
            early_min_coverage=float(cfg.get("early_min_coverage", 0.25)),
            early_min_active_samples=int(cfg.get("early_min_active_samples", 6)),
            reconcile_tol=float(cfg.get("reconcile_tol", 1e-9)),
            reconcile_quarantine_tol=float(cfg.get("reconcile_quarantine_tol", 1e-5)),
            auto_publish_early=bool(cfg.get("auto_publish_early", True)),
            settle_batch_prefix=str(cfg.get("settle_batch_prefix", "window:")),
        )


@dataclass(frozen=True)
class PublicationDecision:
    """Result of the system's alarm publication timing decision."""

    phase: str  # EARLY | FINAL
    action: str  # PUBLISH_EARLY | PUBLISH_FINAL_ALARM | PUBLISH_FINAL_CLEAR | HOLD_PENDING | SUPPRESS
    alarm: bool
    provisional: bool
    risk: float
    model_score: float
    threshold: float
    coverage: float
    active_count: int
    reconciled: bool = True
    reason: str = ""
    severity: str = ""
    publication_id: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "phase": self.phase,
            "action": self.action,
            "alarm": self.alarm,
            "provisional": self.provisional,
            "risk": round(self.risk, 9),
            "model_score": round(self.model_score, 9),
            "threshold": self.threshold,
            "coverage": round(self.coverage, 6),
            "active_count": self.active_count,
            "reconciled": self.reconciled,
            "severity": self.severity,
            "reason": self.reason,
            "publication_id": self.publication_id,
        }


@dataclass(frozen=True)
class ReconciliationReport:
    """Segmented-merge settlement versus the single-pass whole-window reference."""

    window_id: str
    reconciled: bool
    quarantined: bool
    tolerance: float
    max_weight_delta: float
    max_bias_delta: float
    max_mean_delta: float
    max_variance_delta: float
    max_delta: float
    window_digest: str
    unique_reading_count: int
    segment_count: int
    segmented_parameters: dict[str, Any] = field(default_factory=dict)
    whole_parameters: dict[str, Any] = field(default_factory=dict)
    reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "reconciled": self.reconciled,
            "quarantined": self.quarantined,
            "tolerance": self.tolerance,
            "max_weight_delta": self.max_weight_delta,
            "max_bias_delta": self.max_bias_delta,
            "max_mean_delta": self.max_mean_delta,
            "max_variance_delta": self.max_variance_delta,
            "max_delta": self.max_delta,
            "window_digest": self.window_digest,
            "unique_reading_count": self.unique_reading_count,
            "segment_count": self.segment_count,
            "segmented_parameters": self.segmented_parameters,
            "whole_parameters": self.whole_parameters,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class SegmentIntakeResult:
    window_id: str
    segment_id: str
    deduplicated: bool
    digest: str
    raw_count: int
    segment_accepted: int
    segment_padded: int
    segment_rejected_future: int
    segment_rejected_expired: int
    segment_rejected_duplicate: int
    window_accepted_count: int
    window_segment_count: int
    window_padded_slots: int
    window_rejected_future: int
    window_rejected_expired: int
    window_rejected_duplicate: int
    window_status: str
    publication: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "segment_id": self.segment_id,
            "deduplicated": self.deduplicated,
            "digest": self.digest,
            "raw_count": self.raw_count,
            "segment": {
                "accepted": self.segment_accepted,
                "padded_slots": self.segment_padded,
                "rejected_future": self.segment_rejected_future,
                "rejected_expired": self.segment_rejected_expired,
                "rejected_duplicate": self.segment_rejected_duplicate,
            },
            "window": {
                "status": self.window_status,
                "accepted_count": self.window_accepted_count,
                "segment_count": self.window_segment_count,
                "padded_slots": self.window_padded_slots,
                "rejected_future": self.window_rejected_future,
                "rejected_expired": self.window_rejected_expired,
                "rejected_duplicate": self.window_rejected_duplicate,
            },
            "publication": self.publication,
        }


@dataclass(frozen=True)
class WindowSettlement:
    window_id: str
    http_status: int
    status: str
    deduplicated: bool
    reconciled: bool
    active_count: int
    padded_slots: int
    window_digest: str
    reconciliation: dict[str, Any]
    publication: dict[str, Any]
    assessment: dict[str, Any]
    gate: dict[str, Any]
    ledger: dict[str, Any]
    counts: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "window_id": self.window_id,
            "http_status": self.http_status,
            "status": self.status,
            "deduplicated": self.deduplicated,
            "reconciled": self.reconciled,
            "active_count": self.active_count,
            "padded_slots": self.padded_slots,
            "window_digest": self.window_digest,
            "reconciliation": self.reconciliation,
            "publication": self.publication,
            "assessment": self.assessment,
            "gate": self.gate,
            "ledger": self.ledger,
            "counts": self.counts,
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> "WindowSettlement":  # type: ignore[name-defined]
        return cls(
            window_id=str(data["window_id"]),
            http_status=int(data.get("http_status", 200)),
            status=str(data.get("status", "SETTLED")),
            deduplicated=bool(data.get("deduplicated", False)),
            reconciled=bool(data.get("reconciled", False)),
            active_count=int(data.get("active_count", 0)),
            padded_slots=int(data.get("padded_slots", 0)),
            window_digest=str(data.get("window_digest", "")),
            reconciliation=dict(data.get("reconciliation", {})),
            publication=dict(data.get("publication", {})),
            assessment=dict(data.get("assessment", {})),
            gate=dict(data.get("gate", {})),
            ledger=dict(data.get("ledger", {})),
            counts=dict(data.get("counts", {})),
        )


@dataclass(frozen=True)
class WindowBenchmarkMetrics:
    items: int
    segment_size: int
    elapsed_ms: float
    throughput_items_per_sec: float
    peak_memory_kb: float
    baseline_elapsed_ms: float
    baseline_peak_memory_kb: float
    time_ratio_vs_baseline: float
    memory_ratio_vs_baseline: float
    budget_ok: bool
    linear_budget_ok: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "items": self.items,
            "segment_size": self.segment_size,
            "elapsed_ms": round(self.elapsed_ms, 3),
            "throughput_items_per_sec": round(self.throughput_items_per_sec, 2),
            "peak_memory_kb": round(self.peak_memory_kb, 2),
            "baseline_elapsed_ms": round(self.baseline_elapsed_ms, 3),
            "baseline_peak_memory_kb": round(self.baseline_peak_memory_kb, 2),
            "time_ratio_vs_baseline": round(self.time_ratio_vs_baseline, 3),
            "memory_ratio_vs_baseline": round(self.memory_ratio_vs_baseline, 3),
            "budget_ok": self.budget_ok,
            "linear_budget_ok": self.linear_budget_ok,
        }


class WindowServiceError(Exception):
    """Domain error carrying the HTTP status the coordinator/API should return."""

    def __init__(self, http_status: int, error: str, message: str, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        self.http_status = http_status
        self.error = error
        self.message = message
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"error": self.error, "message": self.message, **self.details}
