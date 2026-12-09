"""Windowed batch continuation service.

A *report window* is the authoritative whole-window analysis epoch.  Telemetry
arrives as multiple continuation segments (possibly out of order, retried, or
backfilled after a reconnect).  The service:

1. accepts segments at the same batch entry and persists them;
2. deduplicates readings at the ``(shard_id, sample_key)`` grain across the
   whole window and rejects padded/empty slots and out-of-window readings;
3. merges per-segment double-double epoch accumulators in canonical order and
   reconciles the segmented settlement against a single-pass whole-window
   reference (the overload parameters must match to the configured tolerance);
4. lets the system decide when to publish an overload warning (early provisional
   vs authoritative final) and records every publication and the对账 result;
5. invalidates windows/segments whose settlement batch was frozen by rollback.

The numerical core reuses the existing locked-scale, double-double accumulation
so segmented and whole-window parameters are bit-for-bit identical in the
common case.
"""

from __future__ import annotations

import dataclasses
import functools
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Mapping, Sequence

from cone_crush_align.crusher_canonical_red.service import (
    DoubleDoubleAccumulator,
    DoubleDoubleVectorAccumulator,
    reduce_canonical_readings,
)
from cone_crush_align.crusher_wal_repo.contracts import BatchCommitRequest, CommitOutcome, PolicyState
from cone_crush_align.liner_wear_accum.service import (
    accumulate_micro_batch,
    create_epoch_accumulator,
    finalize_epoch_update,
    merge_epoch_accumulators,
    predict_overload_score,
)
from cone_crush_align.ore_pad_filter.contracts import ProbeFilterConfig
from cone_crush_align.ore_pad_filter.service import build_scale_lock, filter_and_scale_readings
from cone_crush_align.quarry_batch_split.contracts import CrusherReading
from cone_crush_align.quarry_batch_split.service import compute_batch_digest, parse_readings
from cone_crush_align.tramp_iron_gate.contracts import GateThresholds
from cone_crush_align.tramp_iron_gate.service import evaluate_commit_gate, evaluate_shard_health, verify_cross_batch_parity

from .contracts import (
    AlarmPublishPolicy,
    PublicationDecision,
    ReconciliationReport,
    SegmentIntakeResult,
    WindowServiceError,
    WindowSettlement,
)
from .store import WindowLedgerStore, now_ms

DEFAULT_WINDOW_CONFIG: dict[str, Any] = {
    "late_grace_ms": 5000,
    "default_batch_size": 32,
    "pad_to_multiple": False,
}


def decide_alarm_publication(
    policy: AlarmPublishPolicy,
    *,
    phase: str,
    risk: float,
    model_score: float,
    coverage: float,
    active_count: int,
    reconciled: bool = True,
    frozen: bool = False,
    blocked_reason: str = "",
    reason_hint: str = "",
) -> PublicationDecision:
    """System-owned publish timing decision.

    Early publication is allowed only for a severe partial signal that already
    clears the stricter early threshold *and* the coverage/sample floors, so a
    sparse or drifting partial window cannot trigger a false stop.  The final
    decision is authoritative and requires reconciliation to pass.  A hard
    gate block (all shards quarantined) suppresses publication.
    """
    risk = max(0.0, min(1.0, float(risk)))
    coverage = max(0.0, min(1.0, float(coverage)))
    severity = "CRITICAL" if risk >= 0.9 else ("WARNING" if risk >= policy.final_alarm_threshold else "")

    if frozen:
        return PublicationDecision(
            phase=phase, action="SUPPRESS", alarm=False, provisional=False, risk=risk,
            model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
            active_count=active_count, reconciled=reconciled, reason="window frozen by rollback/retraction; old segments invalid",
        )
    if blocked_reason:
        return PublicationDecision(
            phase=phase, action="SUPPRESS", alarm=False, provisional=False, risk=risk,
            model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
            active_count=active_count, reconciled=reconciled, reason=blocked_reason, severity=severity,
        )
    if active_count <= 0:
        return PublicationDecision(
            phase=phase, action="SUPPRESS", alarm=False, provisional=False, risk=risk,
            model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
            active_count=active_count, reconciled=reconciled, reason="no active readings after padding/window/probe isolation",
        )

    if phase == "FINAL":
        if not reconciled:
            return PublicationDecision(
                phase="FINAL", action="SUPPRESS", alarm=False, provisional=False, risk=risk,
                model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
                active_count=active_count, reconciled=False,
                reason=reason_hint or "segmented settlement failed whole-window reconciliation; alarm withheld pending review",
                severity=severity,
            )
        if risk >= policy.final_alarm_threshold:
            return PublicationDecision(
                phase="FINAL", action="PUBLISH_FINAL_ALARM", alarm=True, provisional=False, risk=risk,
                model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
                active_count=active_count, reconciled=True, severity=severity,
                reason=f"final window risk {risk:.3f} >= threshold {policy.final_alarm_threshold:.2f} and reconciliation matched",
            )
        return PublicationDecision(
            phase="FINAL", action="PUBLISH_FINAL_CLEAR", alarm=False, provisional=False, risk=risk,
            model_score=model_score, threshold=policy.final_alarm_threshold, coverage=coverage,
            active_count=active_count, reconciled=True, severity="",
            reason=f"final window risk {risk:.3f} below threshold {policy.final_alarm_threshold:.2f}; reconciliation matched",
        )

    # EARLY phase: provisional warning for stall (憋车) handling.
    if not policy.auto_publish_early:
        return PublicationDecision(
            phase="EARLY", action="HOLD_PENDING", alarm=False, provisional=True, risk=risk,
            model_score=model_score, threshold=policy.early_immediate_threshold, coverage=coverage,
            active_count=active_count, reconciled=reconciled, reason="early publication disabled by policy; waiting for final settlement",
        )
    if risk >= policy.early_immediate_threshold and coverage >= policy.early_min_coverage and active_count >= policy.early_min_active_samples:
        return PublicationDecision(
            phase="EARLY", action="PUBLISH_EARLY", alarm=True, provisional=True, risk=risk,
            model_score=model_score, threshold=policy.early_immediate_threshold, coverage=coverage,
            active_count=active_count, reconciled=reconciled, severity=severity or "WARNING",
            reason=(
                f"severe partial risk {risk:.3f} >= early bar {policy.early_immediate_threshold:.2f}, "
                f"coverage {coverage:.2f} >= {policy.early_min_coverage:.2f}, samples {active_count} >= {policy.early_min_active_samples}; "
                "publishing provisional alarm for immediate stall response"
            ),
        )
    blockers: list[str] = []
    if risk < policy.early_immediate_threshold:
        blockers.append(f"risk {risk:.3f} below early bar {policy.early_immediate_threshold:.2f}")
    if coverage < policy.early_min_coverage:
        blockers.append(f"coverage {coverage:.2f} < {policy.early_min_coverage:.2f}")
    if active_count < policy.early_min_active_samples:
        blockers.append(f"active samples {active_count} < {policy.early_min_active_samples}")
    return PublicationDecision(
        phase="EARLY", action="HOLD_PENDING", alarm=False, provisional=True, risk=risk,
        model_score=model_score, threshold=policy.early_immediate_threshold, coverage=coverage,
        active_count=active_count, reconciled=reconciled,
        reason="waiting for more backfill: " + "; ".join(blockers),
    )


@dataclass
class _WindowAssessment:
    rows: list[CrusherReading]
    active_count: int
    isolated_count: int
    health: dict[str, Any]
    multipliers: dict[str, float]
    whole_prop: Any
    segmented_prop: Any
    parity: Any
    report: ReconciliationReport
    risk: float
    model_score: float


@dataclass
class _LiveAlarmStats:
    """Incremental O(1)-per-row provisional alarm aggregate for intake-time decisions."""

    weight_acc: DoubleDoubleAccumulator = field(default_factory=DoubleDoubleAccumulator)
    label_acc: DoubleDoubleAccumulator = field(default_factory=DoubleDoubleAccumulator)
    scaled_acc: DoubleDoubleVectorAccumulator = field(default_factory=lambda: DoubleDoubleVectorAccumulator(4))
    active_count: int = 0

    def add_scaled(self, scaled_features: Sequence[float], weight: float, label: float) -> None:
        if weight <= 0.0:
            return
        self.weight_acc.add(weight)
        self.label_acc.add_product(weight, label)
        self.scaled_acc.add_vector(scaled_features, weight=weight)
        self.active_count += 1

    def risk_and_score(self, weights: Sequence[float], bias: float) -> tuple[float, float]:
        w = self.weight_acc.to_float()
        if w <= 0.0:
            return 0.0, 0.0
        risk = self.label_acc.to_float() / w
        mean_scaled = [dd.to_float() / w for dd in self.scaled_acc.as_tuple()]
        score = predict_overload_score(mean_scaled, weights, bias)
        return risk, score


def _serialized(fn: Callable[..., Any]) -> Callable[..., Any]:
    """Serialize mutating window operations so threaded batch entries cannot race."""

    @functools.wraps(fn)
    def wrapper(self: "WindowReconcileService", *args: Any, **kwargs: Any) -> Any:
        with self._op_lock:
            return fn(self, *args, **kwargs)

    return wrapper


class WindowReconcileService:
    """Persistent window assembly, reconciliation, and publication orchestration."""

    def __init__(
        self,
        db_path: str = ":memory:",
        config: Mapping[str, Any] | None = None,
        *,
        policy_provider: Callable[[], PolicyState] | None = None,
        commit_batch_fn: Callable[[BatchCommitRequest], CommitOutcome] | None = None,
        is_frozen_fn: Callable[[str], bool] | None = None,
    ) -> None:
        cfg = dict(config or {})
        self._window_cfg = dict(cfg.get("window", {}) if isinstance(cfg.get("window"), Mapping) else DEFAULT_WINDOW_CONFIG)
        pub_cfg = cfg.get("window_publish", {})
        self.publish_policy = AlarmPublishPolicy.from_mapping(pub_cfg if isinstance(pub_cfg, Mapping) else {})
        gate_cfg = cfg.get("gate", {})
        self._gate_thresholds = GateThresholds(
            spike_z_threshold=float(gate_cfg.get("spike_z_threshold", 3.5)) if isinstance(gate_cfg, Mapping) else 3.5,
            min_downweight=float(gate_cfg.get("min_downweight", 0.2)) if isinstance(gate_cfg, Mapping) else 0.2,
            max_corrupt_ratio=float(gate_cfg.get("max_corrupt_ratio", 0.35)) if isinstance(gate_cfg, Mapping) else 0.35,
            parity_tol=self.publish_policy.reconcile_tol,
            quarantine_parity_tol=self.publish_policy.reconcile_quarantine_tol,
        )
        filt_cfg = cfg.get("filtering", {})
        sentinels = tuple(float(x) for x in filt_cfg.get("missing_sentinels", (-999.0, -9999.0, -32768.0))) if isinstance(filt_cfg, Mapping) else (-999.0, -9999.0, -32768.0)
        floor = float(filt_cfg.get("min_scale_floor", 1e-6)) if isinstance(filt_cfg, Mapping) else 1e-6
        self._filter_cfg = ProbeFilterConfig(missing_sentinels=sentinels, min_scale_floor=floor)

        self._store = WindowLedgerStore(db_path)
        self._op_lock = threading.RLock()
        self._live: dict[str, _LiveAlarmStats] = {}
        self._policy_provider = policy_provider or (lambda: PolicyState(
            policy_version="css-overload-v1", scale_version=1, revision=1,
            ewma_alpha=0.25, learning_rate=0.08, lr_decay=0.985, l2_penalty=0.005,
            max_grad_norm=2.5, min_scale_floor=1e-6,
            weights=(0.35, 0.45, 0.15, 0.05), bias=-0.2,
            feature_means=(24.0, 420.0, 8.5, 950.0),
            feature_variances=(16.0, 6400.0, 4.0, 22500.0),
        ))
        self._commit_batch_fn = commit_batch_fn
        self._is_frozen_fn = is_frozen_fn

    def close(self) -> None:
        self._live.clear()
        self._store.close()

    @property
    def store(self) -> WindowLedgerStore:
        return self._store

    # ------------------------------------------------------------- window open
    @_serialized
    def open_window(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        wid = str(payload.get("window_id") or "").strip()
        if not wid:
            raise WindowServiceError(400, "validation_error", "window_id is required")
        if self._store.get_window(wid) is not None:
            raise WindowServiceError(409, "WINDOW_EXISTS", f"window {wid} already exists; use segment entry to continue reporting", {"window_id": wid})

        active = self._policy_provider()
        ws = int(payload["window_start_ms"]) if payload.get("window_start_ms") is not None else 0
        we = int(payload["window_end_ms"]) if payload.get("window_end_ms") is not None else ws
        grace = int(payload.get("late_grace_ms", self._window_cfg.get("late_grace_ms", 5000)))
        batch_size = int(payload.get("micro_batch_size") or payload.get("batch_size") or self._window_cfg.get("default_batch_size", 32))
        pad = bool(payload.get("pad_to_multiple", self._window_cfg.get("pad_to_multiple", False)))
        expected_segments = int(payload.get("expected_segment_count", 0) or 0)
        expected_samples = int(payload.get("expected_sample_count", 0) or 0)
        crusher_id = str(payload.get("crusher_id", "") or "")
        if we < ws:
            raise WindowServiceError(400, "validation_error", "window_end_ms must be >= window_start_ms")
        if grace < 0 or batch_size <= 0:
            raise WindowServiceError(400, "validation_error", "late_grace_ms must be >= 0 and micro_batch_size must be positive")

        self._store.insert_window({
            "window_id": wid, "crusher_id": crusher_id,
            "window_start_ms": ws, "window_end_ms": we, "late_grace_ms": grace,
            "micro_batch_size": batch_size, "pad_to_multiple": pad,
            "expected_segment_count": expected_segments, "expected_sample_count": expected_samples,
            "policy_version": active.policy_version, "scale_version": active.scale_version,
            "base_revision": active.revision, "pin_state": active.to_dict(),
            "status": "OPEN",
        })
        return self.get_window(wid)  # type: ignore[return-value]

    # ------------------------------------------------------------ segment entry
    @_serialized
    def submit_segment(self, payload: Mapping[str, Any]) -> SegmentIntakeResult:
        if not isinstance(payload, Mapping):
            raise WindowServiceError(400, "validation_error", "payload must be a JSON object")
        wid = str(payload.get("window_id") or "").strip()
        if not wid:
            raise WindowServiceError(400, "validation_error", "window_id is required")
        raw = payload.get("readings")
        if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
            raise WindowServiceError(400, "validation_error", "readings must be a list")
        seg_id = str(payload.get("segment_id") or payload.get("batch_id") or "").strip()
        if not seg_id:
            raise WindowServiceError(400, "validation_error", "segment_id (or batch_id) is required")
        idem = str(payload.get("idempotency_key") or f"window-seg:{wid}:{seg_id}")
        seq = int(payload.get("segment_seq", 0) or 0)
        try:
            parsed = parse_readings(raw)
        except ValueError as exc:
            raise WindowServiceError(400, "validation_error", str(exc)) from exc

        window = self._store.get_window(wid)
        if window is None:
            window = self._auto_open(wid, payload, parsed)
        if window["status"] == "FROZEN":
            raise WindowServiceError(
                409, "WINDOW_FROZEN", f"window {wid} is frozen: {window.get('frozen_reason') or 'rollback'}",
                {"window_id": wid, "frozen_reason": window.get("frozen_reason", "")},
            )
        if window["status"] == "SETTLED":
            raise WindowServiceError(
                409, "WINDOW_SETTLED", f"window {wid} already settled; open a new window for subsequent segments",
                {"window_id": wid},
            )

        ws, we = int(window["window_start_ms"]), int(window["window_end_ms"])
        digest = compute_batch_digest(seg_id, ws, we, parsed)
        existing = self._store.get_segment(wid, seg_id) or self._store.get_segment_by_idempotency(idem)
        if existing is not None:
            if str(existing["payload_digest"]) != digest:
                raise WindowServiceError(
                    409, "IDEMPOTENCY_DIGEST_MISMATCH",
                    f"segment {seg_id} replay carries a different payload digest; retries must repeat the identical batch",
                    {"window_id": wid, "segment_id": seg_id, "expected_digest": existing["payload_digest"], "got_digest": digest},
                )
            return self._deduplicated_intake(wid, seg_id, existing, digest)

        pin = self._pin_policy(window)
        live = self._live_stats_for(window, pin)
        min_allowed = ws - int(window["late_grace_ms"])
        existing_keys = self._store.existing_dedup_keys(wid)
        counts = {"raw": len(parsed), "accepted": 0, "padded": 0, "future": 0, "expired": 0, "duplicate": 0}
        seen_in_batch: set[tuple[str, str]] = set()
        booked_rows: list[CrusherReading] = []
        batch_entries: list[tuple[str, str, str, int, Mapping[str, Any]]] = []
        for r in parsed:
            if r.is_padded:
                counts["padded"] += 1
                continue
            if r.event_ts_ms > we:
                counts["future"] += 1
                continue
            if r.event_ts_ms < min_allowed:
                counts["expired"] += 1
                continue
            dedup_key = (r.shard_id, r.sample_key)
            if dedup_key in seen_in_batch or dedup_key in existing_keys:
                counts["duplicate"] += 1
                continue
            seen_in_batch.add(dedup_key)
            booked_rows.append(r)
            batch_entries.append((r.shard_id, r.sample_key, seg_id, r.event_ts_ms, r.to_dict()))
            counts["accepted"] += 1

        self._store.insert_readings_batch(wid, batch_entries)
        self._store.insert_segment({
            "window_id": wid, "segment_id": seg_id, "segment_seq": seq, "idempotency_key": idem,
            "payload_digest": digest, "raw_count": counts["raw"], "accepted_count": counts["accepted"],
            "padded_slots": counts["padded"], "rejected_future": counts["future"],
            "rejected_expired": counts["expired"], "rejected_duplicate": counts["duplicate"],
        })
        self._store.update_window_counters(
            wid, accepted=counts["accepted"], padded=counts["padded"], rejected_future=counts["future"],
            rejected_expired=counts["expired"], rejected_duplicate=counts["duplicate"],
        )
        window = self._store.get_window(wid)

        self._fold_live_rows(live, booked_rows, pin)
        decision = self._live_decision(window, live, pin, phase="EARLY")
        publication_dict: dict[str, Any] | None = decision.to_dict()
        if decision.action == "PUBLISH_EARLY":
            pid = self._store.record_publication(wid, decision.to_dict(), detail={"segment_id": seg_id, "trigger": "segment_intake"})
            publication_dict = dataclasses.replace(decision, publication_id=pid).to_dict()

        return SegmentIntakeResult(
            window_id=wid, segment_id=seg_id, deduplicated=False, digest=digest, raw_count=counts["raw"],
            segment_accepted=counts["accepted"], segment_padded=counts["padded"],
            segment_rejected_future=counts["future"], segment_rejected_expired=counts["expired"],
            segment_rejected_duplicate=counts["duplicate"],
            window_accepted_count=int(window["accepted_count"]), window_segment_count=int(window["segment_count"]),
            window_padded_slots=int(window["padded_slots"]), window_rejected_future=int(window["rejected_future"]),
            window_rejected_expired=int(window["rejected_expired"]), window_rejected_duplicate=int(window["rejected_duplicate"]),
            window_status=str(window["status"]), publication=publication_dict,
        )

    def _auto_open(self, wid: str, payload: Mapping[str, Any], parsed: Sequence[CrusherReading]) -> dict[str, Any]:
        active = self._policy_provider()
        ts_vals = [r.event_ts_ms for r in parsed if not r.is_padded]
        ws = int(payload["window_start_ms"]) if payload.get("window_start_ms") is not None else min(ts_vals, default=0)
        we = int(payload["window_end_ms"]) if payload.get("window_end_ms") is not None else max(ts_vals, default=ws)
        grace = int(payload.get("late_grace_ms", self._window_cfg.get("late_grace_ms", 5000)))
        batch_size = int(payload.get("micro_batch_size") or payload.get("batch_size") or self._window_cfg.get("default_batch_size", 32))
        pad = bool(payload.get("pad_to_multiple", self._window_cfg.get("pad_to_multiple", False)))
        if we < ws or grace < 0 or batch_size <= 0:
            raise WindowServiceError(400, "validation_error", "invalid auto-open window boundaries or sizing")
        self._store.insert_window({
            "window_id": wid, "crusher_id": str(payload.get("crusher_id", "") or ""),
            "window_start_ms": ws, "window_end_ms": we, "late_grace_ms": grace,
            "micro_batch_size": batch_size, "pad_to_multiple": pad,
            "expected_segment_count": int(payload.get("expected_segment_count", 0) or 0),
            "expected_sample_count": int(payload.get("expected_sample_count", 0) or 0),
            "policy_version": active.policy_version, "scale_version": active.scale_version,
            "base_revision": active.revision, "pin_state": active.to_dict(), "status": "OPEN",
        })
        created = self._store.get_window(wid)
        assert created is not None
        return created

    def _deduplicated_intake(self, wid: str, seg_id: str, existing: Mapping[str, Any], digest: str) -> SegmentIntakeResult:
        window = self._store.get_window(wid)
        assert window is not None
        pin = self._pin_policy(window)
        live = self._live_stats_for(window, pin)
        decision = self._live_decision(window, live, pin, phase="EARLY")
        return SegmentIntakeResult(
            window_id=wid, segment_id=seg_id, deduplicated=True, digest=digest,
            raw_count=int(existing["raw_count"]), segment_accepted=int(existing["accepted_count"]),
            segment_padded=int(existing["padded_slots"]), segment_rejected_future=int(existing["rejected_future"]),
            segment_rejected_expired=int(existing["rejected_expired"]),
            segment_rejected_duplicate=int(existing["rejected_duplicate"]),
            window_accepted_count=int(window["accepted_count"]), window_segment_count=int(window["segment_count"]),
            window_padded_slots=int(window["padded_slots"]), window_rejected_future=int(window["rejected_future"]),
            window_rejected_expired=int(window["rejected_expired"]), window_rejected_duplicate=int(window["rejected_duplicate"]),
            window_status=str(window["status"]), publication=decision.to_dict(),
        )

    # ------------------------------------------------------------- evaluation
    def evaluate_window(self, window_id: str) -> PublicationDecision:
        window = self._store.get_window(window_id)
        if window is None:
            raise WindowServiceError(404, "window_not_found", f"window {window_id} does not exist")
        rows = self._load_ordered_readings(window_id)
        pin = self._pin_policy(window)
        coverage = self._coverage(window, len(rows))
        if not rows:
            return decide_alarm_publication(
                self.publish_policy, phase="EARLY", risk=0.0, model_score=0.0, coverage=coverage,
                active_count=0, frozen=window["status"] == "FROZEN",
            )
        assessment = self._assess(window, rows, pin)
        blocked_reason = ""
        if assessment.health and all(item.disposition == "QUARANTINED" for item in assessment.health.values()):
            blocked_reason = "all contributing shards quarantined by probe-health gate; alarm withheld"
        return decide_alarm_publication(
            self.publish_policy, phase="EARLY", risk=assessment.risk, model_score=assessment.model_score,
            coverage=coverage, active_count=assessment.active_count,
            reconciled=assessment.report.reconciled, frozen=window["status"] == "FROZEN",
            blocked_reason=blocked_reason,
        )

    # -------------------------------------------------------------- settlement
    @_serialized
    def settle_window(self, window_id: str, payload: Mapping[str, Any] | None = None) -> WindowSettlement:
        payload = payload or {}
        window = self._store.get_window(window_id)
        if window is None:
            raise WindowServiceError(404, "window_not_found", f"window {window_id} does not exist")
        if window["status"] == "FROZEN":
            raise WindowServiceError(
                409, "WINDOW_FROZEN", f"window {window_id} is frozen: {window.get('frozen_reason') or 'rollback'}",
                {"window_id": window_id, "frozen_reason": window.get("frozen_reason", "")},
            )
        if window["status"] == "SETTLED":
            stored = window.get("settlement") or {}
            settlement = WindowSettlement.from_dict(stored)
            return dataclasses.replace(settlement, deduplicated=True, status="SETTLED_DEDUPLICATED", http_status=200)

        rows = self._load_ordered_readings(window_id)
        pin = self._pin_policy(window)
        counts = {
            "raw_unique_readings": self._store.count_readings(window_id),
            "segments": int(window["segment_count"]),
            "padded_slots": int(window["padded_slots"]),
            "rejected_future": int(window["rejected_future"]),
            "rejected_expired": int(window["rejected_expired"]),
            "rejected_duplicate": int(window["rejected_duplicate"]),
        }

        if not rows:
            decision = decide_alarm_publication(
                self.publish_policy, phase="FINAL", risk=0.0, model_score=0.0, coverage=1.0,
                active_count=0, reconciled=True,
            )
            pid = self._store.record_publication(window_id, decision.to_dict(), detail={"reason": "empty_window"})
            decision = dataclasses.replace(decision, publication_id=pid)
            settlement = WindowSettlement(
                window_id=window_id, http_status=200, status="SETTLED_NO_DATA", deduplicated=False,
                reconciled=True, active_count=0, padded_slots=int(window["padded_slots"]),
                window_digest="", reconciliation=ReconciliationReport(
                    window_id, True, False, self.publish_policy.reconcile_tol, 0.0, 0.0, 0.0, 0.0, 0.0,
                    "", 0, int(window["segment_count"]), reason="no booked readings",
                ).to_dict(),
                publication=decision.to_dict(), assessment={"risk": 0.0, "model_score": 0.0, "active_count": 0},
                gate={"status": "ACCEPTED", "allow_commit": True},
                ledger={"attempted": False, "status": "SKIPPED_NO_DATA"}, counts=counts,
            )
            self._store.mark_settled(window_id, settlement.to_dict(), "", ts_ms=now_ms())
            return settlement

        assessment = self._assess(window, rows, pin)
        report = assessment.report

        settle_batch_id = self.publish_policy.settle_batch_prefix + window_id
        gate = evaluate_commit_gate(
            settle_batch_id, assessment.whole_prop, assessment.health, assessment.parity,
            pin, is_batch_frozen=(self._is_frozen_fn(settle_batch_id) if self._is_frozen_fn else False),
            expected_revision=pin.revision,
        )
        blocked_reason = ""
        if gate.status == "QUARANTINED":
            blocked_reason = f"commit gate quarantined the window: {gate.reason}"
        elif gate.status == "FROZEN_STALE":
            blocked_reason = f"commit gate rejected stale/frozen settlement: {gate.reason}"

        decision = decide_alarm_publication(
            self.publish_policy, phase="FINAL", risk=assessment.risk, model_score=assessment.model_score,
            coverage=1.0, active_count=assessment.active_count, reconciled=report.reconciled,
            blocked_reason=blocked_reason,
        )
        pid = self._store.record_publication(window_id, decision.to_dict(), detail={"reconciliation": report.to_dict()})
        decision = dataclasses.replace(decision, publication_id=pid)

        ledger_info: dict[str, Any] = {"attempted": False}
        http_status = 200
        status = "SETTLED"
        should_commit = bool(payload.get("commit", True)) and self._commit_batch_fn is not None
        if should_commit:
            req = BatchCommitRequest(
                batch_id=settle_batch_id, idempotency_key=f"idem-{settle_batch_id}",
                payload_digest=report.window_digest, policy_version=pin.policy_version,
                scale_version=pin.scale_version, expected_revision=pin.revision,
                new_weights=assessment.whole_prop.new_weights, new_bias=assessment.whole_prop.new_bias,
                new_means=assessment.whole_prop.new_means, new_variances=assessment.whole_prop.new_variances,
                next_lr=assessment.whole_prop.next_lr, gate_status=gate.status,
                active_samples=assessment.whole_prop.active_count, padded_slots=int(window["padded_slots"]),
                quarantined_shards=gate.quarantined_shards,
                diagnostics={
                    "window_id": window_id, "reconciliation_max_delta": report.max_delta,
                    "reconciled": report.reconciled,
                    "publication_count": len(self._store.list_publications(window_id, limit=500)),
                    "isolated_probes": assessment.isolated_count, "risk": assessment.risk, "model_score": assessment.model_score,
                },
            )
            outcome = self._commit_batch_fn(req)
            ledger_info = {
                "attempted": True, "status": outcome.status, "committed": outcome.committed,
                "deduplicated": outcome.deduplicated, "conflict": outcome.conflict, "frozen": outcome.frozen,
                "revision": outcome.revision, "reason": outcome.reason or gate.reason,
                "settle_batch_id": settle_batch_id,
            }
            if outcome.frozen:
                self._store.freeze_window(window_id, f"settlement batch frozen: {outcome.reason}")
                http_status = 409
                status = "FROZEN_STALE"
            elif outcome.conflict:
                http_status = 409
                status = outcome.status
            else:
                status = outcome.status  # COMMITTED / DEDUPLICATED / QUARANTINED / DOWNWEIGHTED

        assessment_dict = {
            "risk": assessment.risk, "model_score": assessment.model_score,
            "active_count": assessment.active_count, "isolated_probes": assessment.isolated_count,
            "shard_dispositions": {sid: item.disposition for sid, item in sorted(assessment.health.items())},
            "shard_multipliers": dict(assessment.multipliers),
            "pinned_policy": {"policy_version": pin.policy_version, "scale_version": pin.scale_version, "base_revision": pin.revision},
            "parameters": report.whole_parameters,
        }
        settlement = WindowSettlement(
            window_id=window_id, http_status=http_status, status=status, deduplicated=False,
            reconciled=report.reconciled, active_count=assessment.active_count,
            padded_slots=int(window["padded_slots"]), window_digest=report.window_digest,
            reconciliation=report.to_dict(), publication=decision.to_dict(),
            assessment=assessment_dict,
            gate={"status": gate.status, "allow_commit": gate.allow_commit, "reason": gate.reason,
                  "parity_max_delta": gate.parity_max_delta,
                  "quarantined_shards": list(gate.quarantined_shards),
                  "downweighted_shards": list(gate.downweighted_shards)},
            ledger=ledger_info, counts=counts,
        )
        if http_status == 200:
            self._store.mark_settled(window_id, settlement.to_dict(), report.window_digest)
        return settlement

    # ------------------------------------------------------------- rollback hook
    @_serialized
    def handle_rollback(
        self,
        frozen_batch_ids: Sequence[str] = (),
        retract_window_ids: Sequence[str] = (),
        reason: str = "operator_rollback",
    ) -> list[str]:
        """Invalidate windows whose settlement batch was frozen or explicitly retracted."""
        prefix = self.publish_policy.settle_batch_prefix
        affected: list[str] = list(retract_window_ids)
        for batch_id in frozen_batch_ids:
            bid = str(batch_id)
            if bid.startswith(prefix):
                affected.append(bid[len(prefix):])
        return self._store.freeze_windows(affected, reason)

    # ----------------------------------------------------------------- queries
    def get_window(self, window_id: str) -> dict[str, Any] | None:
        window = self._store.get_window(window_id)
        if window is None:
            return None
        return {
            "window": {
                "window_id": window["window_id"], "crusher_id": window.get("crusher_id", ""),
                "window_start_ms": window["window_start_ms"], "window_end_ms": window["window_end_ms"],
                "late_grace_ms": window["late_grace_ms"], "micro_batch_size": window["micro_batch_size"],
                "pad_to_multiple": window["pad_to_multiple"],
                "expected_segment_count": window["expected_segment_count"],
                "expected_sample_count": window["expected_sample_count"],
                "policy_version": window["policy_version"], "scale_version": window["scale_version"],
                "base_revision": window["base_revision"], "status": window["status"],
                "window_digest": window["window_digest"], "accepted_count": window["accepted_count"],
                "padded_slots": window["padded_slots"], "rejected_future": window["rejected_future"],
                "rejected_expired": window["rejected_expired"], "rejected_duplicate": window["rejected_duplicate"],
                "segment_count": window["segment_count"], "frozen_reason": window.get("frozen_reason", ""),
                "created_at_ms": window["created_at_ms"], "updated_at_ms": window["updated_at_ms"],
                "settled_at_ms": window["settled_at_ms"],
                "pinned_policy": window.get("pin_state", {}),
                "settlement": window.get("settlement") or None,
            },
            "segments": self._store.list_segments(window_id),
            "publications": self._store.list_publications(window_id),
            "events": self._store.list_events(window_id, limit=20),
            "reading_count": self._store.count_readings(window_id),
        }

    def list_windows(self, limit: int = 50) -> list[dict[str, Any]]:
        return [
            {
                "window_id": w["window_id"], "status": w["status"], "crusher_id": w.get("crusher_id", ""),
                "accepted_count": w["accepted_count"], "segment_count": w["segment_count"],
                "padded_slots": w["padded_slots"], "rejected_duplicate": w["rejected_duplicate"],
                "window_start_ms": w["window_start_ms"], "window_end_ms": w["window_end_ms"],
                "base_revision": w["base_revision"], "frozen_reason": w.get("frozen_reason", ""),
                "settled_at_ms": w["settled_at_ms"], "updated_at_ms": w["updated_at_ms"],
            }
            for w in self._store.list_windows(limit=max(1, min(500, int(limit))))
        ]

    def stats(self) -> dict[str, int]:
        return self._store.stats()

    # ------------------------------------------------------------- internals
    def _pin_policy(self, window: Mapping[str, Any]) -> PolicyState:
        pin = window.get("pin_state") or {}
        if pin:
            return PolicyState(**{k: pin[k] for k in PolicyState.__dataclass_fields__ if k in pin})
        return self._policy_provider()

    def _fold_live_rows(self, live: _LiveAlarmStats, rows: Sequence[CrusherReading], pin: PolicyState) -> None:
        """Fold one segment's booked rows into the incremental provisional alarm aggregate."""
        if not rows:
            return
        lock = build_scale_lock(pin)
        filtered = filter_and_scale_readings(list(rows), lock, self._filter_cfg)
        for scaled in filtered.scaled_readings:
            if scaled.is_active and scaled.effective_weight > 0.0:
                live.add_scaled(scaled.scaled_features, scaled.effective_weight, scaled.overload_label)

    def _live_stats_for(self, window: Mapping[str, Any], pin: PolicyState) -> _LiveAlarmStats:
        wid = str(window["window_id"])
        live = self._live.get(wid)
        if live is None:
            # A service instance that did not observe the earlier segments (e.g.
            # restarted after a disconnect) rebuilds the provisional aggregate
            # once from the durable ledger; settlement always recomputes fully.
            live = _LiveAlarmStats()
            prior_rows = self._load_ordered_readings(wid)
            self._fold_live_rows(live, prior_rows, pin)
            self._live[wid] = live
        return live

    def _live_decision(
        self, window: Mapping[str, Any], live: _LiveAlarmStats, pin: PolicyState, *, phase: str
    ) -> PublicationDecision:
        risk, model_score = live.risk_and_score(pin.weights, pin.bias)
        coverage = self._coverage(window, live.active_count)
        blocked = ""
        if window.get("status") == "FROZEN":
            return decide_alarm_publication(
                self.publish_policy, phase=phase, risk=risk, model_score=model_score, coverage=coverage,
                active_count=live.active_count, frozen=True,
            )
        return decide_alarm_publication(
            self.publish_policy, phase=phase, risk=risk, model_score=model_score, coverage=coverage,
            active_count=live.active_count, reconciled=True, blocked_reason=blocked,
        )

    def _load_ordered_readings(self, window_id: str) -> list[CrusherReading]:
        items = self._store.fetch_readings(window_id)
        rows = parse_readings(items)
        rows.sort(key=lambda r: r.canonical_order_key())
        return rows

    def _coverage(self, window: Mapping[str, Any], active_count: int) -> float:
        expected_samples = int(window.get("expected_sample_count", 0) or 0)
        expected_segments = int(window.get("expected_segment_count", 0) or 0)
        if expected_samples > 0:
            return min(1.0, active_count / expected_samples)
        if expected_segments > 0:
            return min(1.0, int(window.get("segment_count", 0)) / expected_segments)
        # Fallback: event-time span covered inside the declared window.
        rows = self._store.fetch_readings(str(window["window_id"])) if "window_id" in window else []
        ts = [int(r["event_ts_ms"]) for r in rows]
        span = int(window["window_end_ms"]) - int(window["window_start_ms"])
        if not ts or span <= 0:
            return 0.0
        return min(1.0, max(0.0, (max(ts) - min(ts)) / span))

    def _assess(self, window: Mapping[str, Any], rows: Sequence[CrusherReading], pin: PolicyState) -> _WindowAssessment:
        window_id = str(window["window_id"])
        lock = build_scale_lock(pin)
        filtered = filter_and_scale_readings(rows, lock, self._filter_cfg)
        health = evaluate_shard_health(filtered.scaled_readings, self._gate_thresholds)
        multipliers = {sid: item.weight_multiplier for sid, item in health.items()}

        whole_state = accumulate_micro_batch(
            create_epoch_accumulator(pin), filtered.scaled_readings, pin, 0, multipliers
        ).state
        whole_prop = finalize_epoch_update(whole_state, pin)

        origin_by_key = {(item["shard_id"], item["sample_key"]): item.get("_origin_segment_id", "") for item in self._store.fetch_readings(window_id)}
        seq_by_id = {s["segment_id"]: int(s["segment_seq"]) for s in self._store.list_segments(window_id)}
        groups: dict[str, list[CrusherReading]] = {}
        for r in rows:
            origin = str(origin_by_key.get((r.shard_id, r.sample_key), "")) or "__unknown__"
            groups.setdefault(origin, []).append(r)

        seg_states: list[Any] = []
        for seg_id in sorted(groups, key=lambda sid: (seq_by_id.get(sid, 1 << 30), sid)):
            group_rows = sorted(groups[seg_id], key=lambda r: r.canonical_order_key())
            group_filtered = filter_and_scale_readings(group_rows, lock, self._filter_cfg)
            seg_result = accumulate_micro_batch(
                create_epoch_accumulator(pin), group_filtered.scaled_readings, pin,
                seq_by_id.get(seg_id, 0), multipliers,
            )
            seg_states.append(seg_result.state)
        if seg_states:
            merged_state = merge_epoch_accumulators(seg_states, pin)
            segmented_prop = finalize_epoch_update(merged_state, pin)
        else:
            segmented_prop = whole_prop

        parity = verify_cross_batch_parity(segmented_prop, whole_prop, self._gate_thresholds)
        d_w = max((abs(a - b) for a, b in zip(segmented_prop.new_weights, whole_prop.new_weights)), default=0.0)
        d_b = abs(segmented_prop.new_bias - whole_prop.new_bias)
        d_m = max((abs(a - b) for a, b in zip(segmented_prop.new_means, whole_prop.new_means)), default=0.0)
        d_v = max((abs(a - b) for a, b in zip(segmented_prop.new_variances, whole_prop.new_variances)), default=0.0)
        max_delta = max(d_w, d_b, d_m, d_v)
        reconciled = max_delta <= self.publish_policy.reconcile_tol
        quarantined = max_delta > self.publish_policy.reconcile_quarantine_tol

        digest = compute_batch_digest(window_id, int(window["window_start_ms"]), int(window["window_end_ms"]), list(rows))
        report = ReconciliationReport(
            window_id=window_id, reconciled=reconciled, quarantined=quarantined,
            tolerance=self.publish_policy.reconcile_tol,
            max_weight_delta=d_w, max_bias_delta=d_b, max_mean_delta=d_m, max_variance_delta=d_v,
            max_delta=max_delta, window_digest=digest, unique_reading_count=len(rows),
            segment_count=int(window.get("segment_count", len(groups))),
            segmented_parameters={
                "weights": list(segmented_prop.new_weights), "bias": segmented_prop.new_bias,
                "means": list(segmented_prop.new_means), "variances": list(segmented_prop.new_variances),
                "next_lr": segmented_prop.next_lr, "active_count": segmented_prop.active_count,
            },
            whole_parameters={
                "weights": list(whole_prop.new_weights), "bias": whole_prop.new_bias,
                "means": list(whole_prop.new_means), "variances": list(whole_prop.new_variances),
                "next_lr": whole_prop.next_lr, "active_count": whole_prop.active_count,
            },
            reason="segmented merge matches whole-window single pass" if reconciled else f"parameter drift {max_delta:.3e} exceeds tolerance",
        )

        # Alarm signal: raw telemetry risk (sample weights only).  Tramp-iron
        # shard downweighting protects the learned settlement parameters, but
        # a sustained high-current/CSS stall is exactly what the warning must
        # see, so the publish decision is not filtered by those multipliers.
        alarm_summary = reduce_canonical_readings(
            filtered.scaled_readings, pin.policy_version, pin.scale_version, "__window_alarm__", None
        )
        alarm_w = alarm_summary.weight_dd.to_float()
        if alarm_w > 0.0:
            alarm_mean_scaled = tuple(dd.to_float() / alarm_w for dd in alarm_summary.scaled_sum_dds)
            risk = alarm_summary.label_sum_dd.to_float() / alarm_w
            model_score = predict_overload_score(alarm_mean_scaled, pin.weights, pin.bias)
        else:
            risk, model_score = 0.0, 0.0

        isolated = filtered.isolated_sentinel_count + filtered.isolated_non_finite_count + filtered.isolated_bounds_count
        return _WindowAssessment(
            rows=list(rows), active_count=filtered.active_count, isolated_count=isolated,
            health=health, multipliers=multipliers, whole_prop=whole_prop, segmented_prop=segmented_prop,
            parity=parity, report=report, risk=risk, model_score=model_score,
        )
