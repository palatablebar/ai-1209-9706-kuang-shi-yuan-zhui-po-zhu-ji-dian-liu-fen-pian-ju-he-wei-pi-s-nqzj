"""Deterministic continuation replay and O(N) budget benchmark for window reconciliation."""

from __future__ import annotations

import math
import random
import time
import tracemalloc
from typing import Any

from cone_crush_align.crush_parity_cli.service import generate_synthetic_crusher_readings, run_linear_benchmark
from cone_crush_align.crusher_wal_repo.service import CrusherWalRepository
from cone_crush_align.quarry_batch_split.contracts import CrusherReading
from cone_crush_align.window_reconcile.service import WindowReconcileService
from cone_crush_align.window_reconcile.contracts import WindowBenchmarkMetrics

WINDOW_START_MS = 1_700_000_000_000
WINDOW_END_MS = WINDOW_START_MS + 60_000


def build_stall_replay_segments() -> list[list[CrusherReading]]:
    """Build six arrival segments covering a cone-crusher stall (憋车) window.

    Segments 0-2 are the severe high-current/tight-CSS core; segments 3-5 are
    the recovery tail.  Segment 0 alone clears the early severity bar but not
    the coverage floor; after segment 1 the system may publish an early alarm.
    """
    segments: list[list[CrusherReading]] = [[] for _ in range(6)]
    for i in range(48):
        seg = i // 8
        k = i % 8
        ts = WINDOW_START_MS + 2_000 + i * 1_100
        shard = f"PIT-SHARD-{i % 4:02d}"
        weight = 1.0 + (i % 2) * 0.25
        if seg <= 2:
            css = 10.5 + 0.7 * k + 0.3 * (seg % 2)
            amps = 760.0 + 22.0 * k + 14.0 * (seg % 2) + (k % 3) * 10.0
            hydro = 18.5 + 0.9 * k + 0.6 * seg
            feed = 780.0 - 9.0 * k + 12.0 * seg
            label = 0.80 + 0.022 * k + 0.01 * seg
        else:
            css = 17.5 + 1.1 * math.sin(i * 0.5) + 0.5 * (k % 2)
            amps = 585.0 + 26.0 * math.cos(i * 0.21) + (k % 3) * 7.0
            hydro = 9.6 + 0.10 * (amps - 560.0)
            feed = 905.0 + 28.0 * math.sin(i * 0.11)
            label = 0.60 + 0.035 * math.sin(i * 0.7) + 0.01 * (k % 3)
        segments[seg].append(
            CrusherReading(
                crusher_id="CRUSHER-01", shard_id=shard, sample_key=f"W1-K{i:04d}", event_ts_ms=ts,
                css_mm=round(css, 4), motor_amps=round(amps, 4), hydro_mpa=round(hydro, 4),
                feed_tph=round(feed, 4), overload_label=round(min(1.0, max(0.0, label)), 5),
                sample_weight=round(weight, 3),
            )
        )
    return segments


def _extra_backfill_rows() -> list[dict[str, Any]]:
    """Rows smuggled into the missing segment-2 backfill: duplicates, pads, window leaks, probes."""
    return [
        # Cross-segment duplicate of W1-K0003 (owned by segment 0) with changed values -> must not re-book.
        {
            "crusher_id": "CRUSHER-01", "shard_id": "PIT-SHARD-03", "sample_key": "W1-K0003",
            "event_ts_ms": WINDOW_START_MS + 5_300, "css_mm": 99.0, "motor_amps": 999.0,
            "hydro_mpa": 30.0, "feed_tph": 10.0, "overload_label": 0.99, "sample_weight": 1.0,
        },
        # Empty/padded slot -> never booked.
        {
            "crusher_id": "__pad__", "shard_id": "__pad__", "sample_key": "W1-PAD-001",
            "event_ts_ms": WINDOW_START_MS, "css_mm": -999.0, "motor_amps": -999.0,
            "hydro_mpa": -999.0, "feed_tph": -999.0, "overload_label": -999.0,
            "sample_weight": 0.0, "is_padded": True,
        },
        # Future leakage beyond window_end -> rejected.
        {
            "crusher_id": "CRUSHER-01", "shard_id": "PIT-SHARD-01", "sample_key": "W1-FUTURE",
            "event_ts_ms": WINDOW_END_MS + 5_000, "css_mm": 12.0, "motor_amps": 880.0,
            "hydro_mpa": 22.0, "feed_tph": 800.0, "overload_label": 0.9,
        },
        # Expired late sample beyond late_grace -> rejected.
        {
            "crusher_id": "CRUSHER-01", "shard_id": "PIT-SHARD-02", "sample_key": "W1-EXPIRED",
            "event_ts_ms": WINDOW_START_MS - 6_000, "css_mm": 12.0, "motor_amps": 880.0,
            "hydro_mpa": 22.0, "feed_tph": 800.0, "overload_label": 0.9,
        },
        # Non-finite probe -> booked but isolated with zero contribution.
        {
            "crusher_id": "CRUSHER-01", "shard_id": "PIT-SHARD-09", "sample_key": "W1-NAN",
            "event_ts_ms": WINDOW_START_MS + 40_000, "css_mm": 13.0, "motor_amps": float("nan"),
            "hydro_mpa": 20.0, "feed_tph": 820.0, "overload_label": 0.9,
        },
        # Missing sentinel probe -> booked but isolated.
        {
            "crusher_id": "CRUSHER-01", "shard_id": "PIT-SHARD-00", "sample_key": "W1-SENT",
            "event_ts_ms": WINDOW_START_MS + 41_000, "css_mm": 13.0, "motor_amps": -9999.0,
            "hydro_mpa": 20.0, "feed_tph": 820.0, "overload_label": 0.9,
        },
    ]


def _nominal_rows(prefix: str, count: int, seed: int = 3) -> list[CrusherReading]:
    rng = random.Random(seed)
    rows: list[CrusherReading] = []
    for i in range(count):
        rows.append(CrusherReading(
            crusher_id="CRUSHER-02", shard_id=f"PIT-SHARD-{i % 3:02d}", sample_key=f"{prefix}-K{i:04d}",
            event_ts_ms=WINDOW_START_MS + 1_000 + i * 1_400,
            css_mm=round(23.0 + rng.uniform(-1.0, 1.0), 4), motor_amps=round(415.0 + rng.uniform(-10.0, 10.0), 4),
            hydro_mpa=round(8.5 + rng.uniform(-0.3, 0.3), 4), feed_tph=round(950.0 + rng.uniform(-20.0, 20.0), 4),
            overload_label=round(0.35 + rng.uniform(0.0, 0.12), 5), sample_weight=1.0,
        ))
    return rows


def run_window_replay(include_perf: bool = True) -> dict[str, Any]:
    """Exercise continuation, out-of-order reconciliation, retry, exclusion, publish, and rollback."""
    # Imported lazily to keep the window package free of a coordinator import cycle.
    from cone_crush_align.coordinator import CrusherPipelineCoordinator

    coord = CrusherPipelineCoordinator(":memory:")
    scenarios: dict[str, dict[str, Any]] = {}
    try:
        segments = build_stall_replay_segments()
        wid = "WIN-REPLAY-STALL"

        opened = coord.open_report_window({
            "window_id": wid, "crusher_id": "CRUSHER-01",
            "window_start_ms": WINDOW_START_MS, "window_end_ms": WINDOW_END_MS,
            "late_grace_ms": 5000, "micro_batch_size": 8,
            "expected_segment_count": 6,
        })
        scenarios["window_open"] = {"passed": opened[0] == 200 and opened[1]["window"]["status"] == "OPEN"}

        def send(seg_index: int, extra: list[dict[str, Any]] | None = None, *, segment_id: str | None = None) -> tuple[int, dict[str, Any]]:
            rows = [r.to_dict() for r in segments[seg_index]]
            if extra:
                rows = rows + extra
            payload = {
                "window_id": wid, "segment_id": segment_id or f"seg-{seg_index:02d}", "segment_seq": seg_index,
                "idempotency_key": f"idem-{wid}-seg-{seg_index:02d}",
                "readings": rows,
            }
            return coord.submit_window_segment(payload)

        c0, r0 = send(0)
        scenarios["early_coverage_gate_holds"] = {
            "passed": c0 == 200 and r0["publication"]["action"] == "HOLD_PENDING" and r0["publication"]["coverage"] < 0.25,
            "action": r0["publication"]["action"], "coverage": r0["publication"]["coverage"], "risk": r0["publication"]["risk"],
        }

        c1, r1 = send(1)  # second severe core segment: coverage crosses the floor -> early publish
        early_published = r1["publication"]["action"] == "PUBLISH_EARLY" and r1["publication"]["alarm"] is True
        scenarios["early_publish_for_severe_partial"] = {
            "passed": c1 == 200 and early_published and r1["publication"].get("publication_id") is not None,
            "action": r1["publication"]["action"], "risk": r1["publication"]["risk"],
            "coverage": r1["publication"]["coverage"], "publication_id": r1["publication"].get("publication_id"),
            "reason": r1["publication"]["reason"],
        }
        send(3)  # recovery tail arrives out of order
        send(5)

        c_retry, r_retry = send(0)  # verbatim retry of segment 0
        scenarios["segment_retry_deduplicated"] = {
            "passed": c_retry == 200 and r_retry["deduplicated"] is True
            and r_retry["window"]["accepted_count"] == 32 and r_retry["segment"]["accepted"] == 8,
            "deduplicated": r_retry["deduplicated"], "accepted": r_retry["window"]["accepted_count"],
        }

        c2, r2 = send(2, extra=_extra_backfill_rows())  # reconnect backfill with all the traps
        excl_ok = (
            c2 == 200
            and r2["window"]["padded_slots"] == 1
            and r2["window"]["rejected_future"] == 1
            and r2["window"]["rejected_expired"] == 1
            and r2["window"]["rejected_duplicate"] == 1
            and r2["window"]["accepted_count"] == 42
            and r2["segment"]["accepted"] == 10
        )
        scenarios["empty_slot_and_window_exclusions"] = {
            "passed": excl_ok, "window": r2["window"], "segment2": r2["segment"],
        }

        send(4)  # final missing segment

        w1_pin = coord.repo.get_policy_state()  # pin before W1 settlement advances the ledger
        c_settle, settled = coord.settle_report_window(wid)
        recon = settled["reconciliation"]
        final_alarm = settled["publication"]["action"] == "PUBLISH_FINAL_ALARM" and settled["publication"]["alarm"] is True
        scenarios["out_of_order_settlement_matches_whole_window"] = {
            "passed": (
                c_settle == 200 and settled["reconciled"] is True and recon["max_delta"] <= 1e-9
                and recon["unique_reading_count"] == 50 and final_alarm
                and settled["ledger"]["committed"] is True and settled["ledger"].get("revision") == 2
            ),
            "http_status": c_settle, "status": settled["status"], "max_delta": recon["max_delta"],
            "unique_reading_count": recon["unique_reading_count"],
            "risk": settled["publication"]["risk"], "action": settled["publication"]["action"],
            "window_digest": recon["window_digest"], "revision": settled["ledger"].get("revision"),
        }

        # Independent whole-window reference over the intended 48 canonical rows with same locked pipeline.
        pin = w1_pin
        from cone_crush_align.ore_pad_filter import build_scale_lock, filter_and_scale_readings
        from cone_crush_align.liner_wear_accum import create_epoch_accumulator, accumulate_micro_batch, finalize_epoch_update
        from cone_crush_align.tramp_iron_gate.service import evaluate_shard_health
        from cone_crush_align.tramp_iron_gate.contracts import GateThresholds

        intended = [r for seg in segments for r in seg]
        lock = build_scale_lock(pin)
        ff = filter_and_scale_readings(intended, lock)
        health = evaluate_shard_health(ff.scaled_readings, GateThresholds())
        mult = {sid: a.weight_multiplier for sid, a in health.items()}
        ref_prop = finalize_epoch_update(
            accumulate_micro_batch(create_epoch_accumulator(pin), ff.scaled_readings, pin, 0, mult).state, pin
        )
        wp = recon["whole_parameters"]
        ref_delta = max(
            max(abs(a - b) for a, b in zip(ref_prop.new_weights, wp["weights"])),
            abs(ref_prop.new_bias - wp["bias"]),
            max(abs(a - b) for a, b in zip(ref_prop.new_means, wp["means"])),
            max(abs(a - b) for a, b in zip(ref_prop.new_variances, wp["variances"])),
        )
        scenarios["settled_parameters_equal_independent_whole_window"] = {
            "passed": ref_delta <= 1e-12, "reference_max_delta": ref_delta,
        }

        c_settle2, settled2 = coord.settle_report_window(wid)
        rev_before_retry = settled["ledger"].get("revision")
        rev_after_retry = settled2["ledger"].get("revision") if settled2.get("ledger") else None
        state_rev = coord.repo.get_policy_state().revision
        scenarios["settle_retry_is_idempotent"] = {
            "passed": c_settle2 == 200 and settled2["deduplicated"] is True and state_rev == rev_before_retry,
            "deduplicated": settled2["deduplicated"], "revision": state_rev,
        }

        # Clear window -> authoritative clear, no false stop.
        wid_clear = "WIN-REPLAY-CLEAR"
        coord.open_report_window({"window_id": wid_clear, "window_start_ms": WINDOW_START_MS, "window_end_ms": WINDOW_END_MS, "expected_segment_count": 2})
        clear_rows = _nominal_rows("WC", 24, seed=11)
        coord.submit_window_segment({"window_id": wid_clear, "segment_id": "c0", "readings": [r.to_dict() for r in clear_rows[:12]]})
        coord.submit_window_segment({"window_id": wid_clear, "segment_id": "c1", "segment_seq": 1, "readings": [r.to_dict() for r in clear_rows[12:]]})
        c_clear, clear_settled = coord.settle_report_window(wid_clear)
        scenarios["nominal_window_publishes_clear"] = {
            "passed": c_clear == 200 and clear_settled["publication"]["action"] == "PUBLISH_FINAL_CLEAR" and clear_settled["publication"]["alarm"] is False,
            "action": clear_settled["publication"]["action"], "risk": clear_settled["publication"]["risk"],
        }

        # Rollback invalidates the old segments of WIN-RB; a fresh window under the new revision still settles.
        wid_rb = "WIN-REPLAY-ROLLBACK"
        coord.open_report_window({"window_id": wid_rb, "window_start_ms": WINDOW_START_MS, "window_end_ms": WINDOW_END_MS})
        rb_rows = _nominal_rows("WR", 12, seed=21)
        coord.submit_window_segment({"window_id": wid_rb, "segment_id": "r0", "readings": [r.to_dict() for r in rb_rows[:6]]})
        coord.submit_window_segment({"window_id": wid_rb, "segment_id": "r1", "segment_seq": 1, "readings": [r.to_dict() for r in rb_rows[6:]]})
        c_rb_settle, rb_settled = coord.settle_report_window(wid_rb)
        rev_at_rb = coord.repo.get_policy_state().revision
        c_rb, rb_res = coord.rollback_policy({
            "target_checkpoint_revision": 1, "expected_revision": rev_at_rb, "reason": "solo2611_window_rollback",
        })
        frozen_wids = set(rb_res.get("frozen_window_ids", []))
        c_old_seg, old_seg_res = coord.submit_window_segment({
            "window_id": wid_rb, "segment_id": "r2", "readings": [r.to_dict() for r in _nominal_rows("WR2", 4, seed=5)],
        })
        c_old_settle, old_settle_res = coord.settle_report_window(wid_rb)
        wid_new = "WIN-REPLAY-AFTER-RB"
        c_open_new, _ = coord.open_report_window({"window_id": wid_new, "window_start_ms": WINDOW_START_MS, "window_end_ms": WINDOW_END_MS})
        new_rows = _nominal_rows("WN", 10, seed=31)
        coord.submit_window_segment({"window_id": wid_new, "segment_id": "n0", "readings": [r.to_dict() for r in new_rows]})
        c_new_settle, new_settled = coord.settle_report_window(wid_new)
        scenarios["rollback_freezes_old_segments_and_new_window_continues"] = {
            "passed": (
                c_rb == 200 and rb_res["status"] == "ROLLED_BACK"
                and wid_rb in frozen_wids and wid in frozen_wids
                and c_old_seg == 409 and old_seg_res.get("error") == "WINDOW_FROZEN"
                and c_old_settle == 409 and old_settle_res.get("error") == "WINDOW_FROZEN"
                and c_open_new == 200 and c_new_settle == 200 and new_settled["ledger"]["committed"] is True
            ),
            "rollback_status": rb_res.get("status"), "frozen_window_ids": sorted(frozen_wids),
            "old_segment_http": c_old_seg, "old_settle_http": c_old_settle,
            "new_window_status": new_settled["status"], "new_revision": new_settled["ledger"].get("revision"),
        }

        benchmark = None
        if include_perf:
            benchmark = run_window_benchmark(items=1000, segment_size=50, seed=42).to_dict()
            scenarios["window_flow_1000_budget"] = {"passed": bool(benchmark["budget_ok"] and benchmark["linear_budget_ok"]), **benchmark}

        all_passed = all(bool(item.get("passed")) for item in scenarios.values())
        return {"all_passed": all_passed, "scenarios": scenarios, "benchmark": benchmark}
    finally:
        coord.close()


def _measure_window_flow(items: int, segment_size: int, seed: int) -> tuple[float, float, bool]:
    from cone_crush_align.coordinator import load_defaults_config

    readings = generate_synthetic_crusher_readings(items, seed=seed)
    repo = CrusherWalRepository(":memory:")
    service = WindowReconcileService(
        ":memory:", config=load_defaults_config(),
        policy_provider=repo.get_policy_state, commit_batch_fn=repo.commit_batch,
        is_frozen_fn=repo.is_batch_frozen,
    )
    wid = f"BENCH-WINDOW-{items}-{seed}"
    chunk_size = max(1, segment_size)
    chunks = [readings[i:i + chunk_size] for i in range(0, len(readings), chunk_size)]
    order = list(range(len(chunks)))
    random.Random(seed + 7).shuffle(order)
    service.open_window({
        "window_id": wid, "window_start_ms": WINDOW_START_MS, "window_end_ms": WINDOW_END_MS,
        "late_grace_ms": 5000, "micro_batch_size": chunk_size, "expected_segment_count": len(chunks),
    })
    import tracemalloc

    tracemalloc.start()
    t0 = time.perf_counter()
    for si in order:
        chunk = chunks[si]
        service.submit_segment({
            "window_id": wid, "segment_id": f"seg-{si:04d}", "segment_seq": si,
            "idempotency_key": f"idem-{wid}-{si:04d}", "readings": [r.to_dict() for r in chunk],
        })
    # One verbatim retry of the first ordered segment exercises the idempotent entry on the hot path.
    first = order[0]
    service.submit_segment({
        "window_id": wid, "segment_id": f"seg-{first:04d}", "segment_seq": first,
        "idempotency_key": f"idem-{wid}-{first:04d}", "readings": [r.to_dict() for r in chunks[first]],
    })
    settlement = service.settle_window(wid)
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    _, peak_bytes = tracemalloc.get_traced_memory()
    tracemalloc.stop()
    reconciled = bool(settlement.reconciled)
    service.close()
    repo.close()
    return elapsed_ms, peak_bytes / 1024.0, reconciled


def run_window_benchmark(items: int = 1000, segment_size: int = 50, seed: int = 42) -> WindowBenchmarkMetrics:
    """Measure O(N) window continuation time/peak memory against the existing baseline budget."""
    small_items = max(50, items // 4)
    small_ms, small_mem_kb, small_ok = _measure_window_flow(small_items, segment_size, seed)
    full_ms, full_mem_kb, full_ok = _measure_window_flow(items, segment_size, seed)
    baseline = run_linear_benchmark(items=items, batch_size=segment_size, seed=seed)

    scale_factor = items / max(1, small_items)
    time_ratio = full_ms / max(small_ms, 1e-6)
    mem_ratio = full_mem_kb / max(small_mem_kb, 1e-6)
    linear_budget_ok = (
        time_ratio <= (scale_factor * 2.5 + 1.5)
        and mem_ratio <= (scale_factor * 2.0 + 1.5)
        and full_ok and small_ok
    )
    # The new continuation path may pay SQLite/JSON bookkeeping on top of the
    # pure compute baseline; stay within a bounded multiple of that baseline.
    budget_ok = (
        full_ms <= max(baseline.elapsed_ms * 3.0 + 300.0, 1500.0)
        and full_mem_kb <= max(baseline.peak_memory_kb * 4.0 + 4096.0, 16384.0)
    )
    return WindowBenchmarkMetrics(
        items=items, segment_size=segment_size, elapsed_ms=full_ms,
        throughput_items_per_sec=(items / (full_ms / 1000.0)) if full_ms > 0 else 0.0,
        peak_memory_kb=full_mem_kb, baseline_elapsed_ms=baseline.elapsed_ms,
        baseline_peak_memory_kb=baseline.peak_memory_kb,
        time_ratio_vs_baseline=full_ms / max(baseline.elapsed_ms, 1e-6),
        memory_ratio_vs_baseline=full_mem_kb / max(baseline.peak_memory_kb, 1e-6),
        budget_ok=budget_ok, linear_budget_ok=linear_budget_ok,
    )
