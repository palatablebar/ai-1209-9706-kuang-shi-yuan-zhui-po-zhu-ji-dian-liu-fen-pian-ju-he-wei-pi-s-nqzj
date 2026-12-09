from __future__ import annotations

import contextlib
import io
import json
import random
import tempfile
import unittest
from pathlib import Path

from cone_crush_align.cli import main as cli_main
from cone_crush_align.coordinator import CrusherPipelineCoordinator
from cone_crush_align.http_api import CrusherApiRouter
from cone_crush_align.window_reconcile import (
    AlarmPublishPolicy,
    WindowReconcileService,
    decide_alarm_publication,
    run_window_benchmark,
    run_window_replay,
)
from cone_crush_align.window_reconcile.replay import build_stall_replay_segments
from cone_crush_align.crusher_wal_repo.service import CrusherWalRepository
from cone_crush_align.liner_wear_accum import (
    accumulate_micro_batch,
    create_epoch_accumulator,
    finalize_epoch_update,
)
from cone_crush_align.ore_pad_filter import build_scale_lock, filter_and_scale_readings
from cone_crush_align.quarry_batch_split import CrusherReading
from cone_crush_align.tramp_iron_gate.contracts import GateThresholds
from cone_crush_align.tramp_iron_gate.service import evaluate_shard_health

WS = 1_700_000_000_000
WE = WS + 60_000


def make_rows(n: int, seed: int = 1, *, high_risk: bool = False) -> list[CrusherReading]:
    rng = random.Random(seed)
    rows: list[CrusherReading] = []
    for i in range(n):
        jitter = rng.uniform(-1.0, 1.0)
        if high_risk:
            css = 12.0 + (i % 5) + 0.2 * jitter
            amps = 820.0 + (i % 7) * 18.0 + 4.0 * jitter
            hydro = 20.0 + (i % 4) + 0.2 * jitter
            feed = 800.0
            label = 0.82 + 0.01 * (i % 15)
        else:
            css = 22.0 + 0.8 * (i % 6) + 0.3 * jitter
            amps = 415.0 + 6.0 * (i % 5) + 3.0 * jitter
            hydro = 8.4 + 0.05 * (i % 4) + 0.05 * jitter
            feed = 950.0 + 8.0 * (i % 3) + 4.0 * jitter
            label = 0.35 + 0.03 * (i % 8) + 0.01 * jitter
        rows.append(
            CrusherReading(
                crusher_id="CR-01", shard_id=f"PIT-SHARD-{i % 4:02d}", sample_key=f"K{i:04d}",
                event_ts_ms=WS + 1_000 + i * 1_200, css_mm=round(css, 4), motor_amps=round(amps, 4),
                hydro_mpa=round(hydro, 4), feed_tph=round(feed, 4), overload_label=round(min(1.0, max(0.0, label)), 5),
                sample_weight=1.0 + 0.1 * (i % 3),
            )
        )
    return rows


def whole_window_reference(rows: list[CrusherReading], policy) -> dict[str, list[float] | float]:
    lock = build_scale_lock(policy)
    filtered = filter_and_scale_readings(rows, lock)
    health = evaluate_shard_health(filtered.scaled_readings, GateThresholds())
    multipliers = {sid: item.weight_multiplier for sid, item in health.items()}
    prop = finalize_epoch_update(
        accumulate_micro_batch(create_epoch_accumulator(policy), filtered.scaled_readings, policy, 0, multipliers).state,
        policy,
    )
    return {
        "weights": list(prop.new_weights), "bias": prop.new_bias,
        "means": list(prop.new_means), "variances": list(prop.new_variances),
    }


class TestWindowReconciliation(unittest.TestCase):
    def setUp(self) -> None:
        self.coord = CrusherPipelineCoordinator(":memory:")

    def tearDown(self) -> None:
        self.coord.close()

    def _open(self, wid: str = "W-TEST", **extra) -> None:
        payload = {"window_id": wid, "window_start_ms": WS, "window_end_ms": WE, "late_grace_ms": 5000}
        payload.update(extra)
        code, body = self.coord.open_report_window(payload)
        self.assertEqual(code, 200, body)

    def test_out_of_order_segments_settle_matches_whole_window(self) -> None:
        rows = make_rows(30, seed=7)
        self._open("W-PARITY", expected_segment_count=5)
        chunks = [rows[i * 6 : (i + 1) * 6] for i in range(5)]
        order = [2, 0, 4, 1, 3]  # deliberate乱序
        for idx in order:
            code, res = self.coord.submit_window_segment({
                "window_id": "W-PARITY", "segment_id": f"s{idx}", "segment_seq": idx,
                "readings": [r.to_dict() for r in chunks[idx]],
            })
            self.assertEqual(code, 200, res)

        pin = self.coord.repo.get_policy_state()
        code, settled = self.coord.settle_report_window("W-PARITY")
        self.assertEqual(code, 200, settled)
        self.assertTrue(settled["reconciled"])
        self.assertLessEqual(settled["reconciliation"]["max_delta"], 1e-9)
        self.assertEqual(settled["reconciliation"]["unique_reading_count"], 30)
        self.assertEqual(settled["ledger"]["status"], "COMMITTED")

        ref = whole_window_reference(rows, pin)
        wp = settled["reconciliation"]["whole_parameters"]
        self.assertLess(max(abs(a - b) for a, b in zip(ref["weights"], wp["weights"])), 1e-12)
        self.assertLess(abs(ref["bias"] - wp["bias"]), 1e-12)
        self.assertLess(max(abs(a - b) for a, b in zip(ref["means"], wp["means"])), 1e-12)
        self.assertLess(max(abs(a - b) for a, b in zip(ref["variances"], wp["variances"])), 1e-12)

        # Segmented merge parameters are the ones published in the reconciliation report too.
        sp = settled["reconciliation"]["segmented_parameters"]
        self.assertLess(max(abs(a - b) for a, b in zip(sp["weights"], wp["weights"])), 1e-12)

    def test_retry_and_cross_segment_duplicates_never_double_book(self) -> None:
        rows = make_rows(12, seed=2)
        self._open("W-IDEM")
        code, r1 = self.coord.submit_window_segment({
            "window_id": "W-IDEM", "segment_id": "s0", "idempotency_key": "idem-s0",
            "readings": [r.to_dict() for r in rows[:6]],
        })
        self.assertEqual(code, 200)
        self.assertFalse(r1["deduplicated"])

        # Verbatim retry of the same segment (e.g. HTTP timeout replay).
        code, r_retry = self.coord.submit_window_segment({
            "window_id": "W-IDEM", "segment_id": "s0", "idempotency_key": "idem-s0",
            "readings": [r.to_dict() for r in rows[:6]],
        })
        self.assertEqual(code, 200)
        self.assertTrue(r_retry["deduplicated"])
        self.assertEqual(r_retry["window"]["accepted_count"], 6)

        # A new segment that re-reports one already-booked sample key plus new rows.
        overlap = rows[0].to_dict()
        overlap["motor_amps"] = 999.0  # conflicting payload must not overwrite / re-book
        second = [overlap] + [r.to_dict() for r in rows[6:]]
        code, r2 = self.coord.submit_window_segment({
            "window_id": "W-IDEM", "segment_id": "s1", "readings": second,
        })
        self.assertEqual(code, 200, r2)
        self.assertEqual(r2["segment"]["rejected_duplicate"], 1)
        self.assertEqual(r2["window"]["accepted_count"], 12)
        self.assertEqual(r2["window"]["rejected_duplicate"], 1)

        code, settled = self.coord.settle_report_window("W-IDEM")
        self.assertEqual(code, 200)
        self.assertEqual(settled["reconciliation"]["unique_reading_count"], 12)

        # Only one settlement ledger batch exists for the window.
        audit = self.coord.get_audit(limit=50)
        settle_commits = [c for c in audit["commits"] if c["batch_id"] == "window:W-IDEM"]
        self.assertEqual(len(settle_commits), 1)

        # Settling again is an idempotent replay and does not advance revision.
        rev = self.coord.repo.get_policy_state().revision
        code, settled2 = self.coord.settle_report_window("W-IDEM")
        self.assertEqual(code, 200)
        self.assertTrue(settled2["deduplicated"])
        self.assertEqual(self.coord.repo.get_policy_state().revision, rev)

    def test_digest_mismatch_retry_is_conflict(self) -> None:
        rows = make_rows(4, seed=4)
        self._open("W-DIG")
        payload = {"window_id": "W-DIG", "segment_id": "s0", "readings": [r.to_dict() for r in rows]}
        self.assertEqual(self.coord.submit_window_segment(payload)[0], 200)
        changed = dict(payload)
        changed["readings"] = [r.to_dict() for r in make_rows(4, seed=5)]
        code, body = self.coord.submit_window_segment(changed)
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "IDEMPOTENCY_DIGEST_MISMATCH")

    def test_padded_empty_and_out_of_window_readings_are_excluded(self) -> None:
        self._open("W-GUARD", late_grace_ms=500)
        valid = make_rows(3, seed=9)
        payload_rows = [r.to_dict() for r in valid]
        payload_rows += [
            {  # padded/empty slot
                "crusher_id": "__pad__", "shard_id": "__pad__", "sample_key": "PAD-1",
                "event_ts_ms": WS, "css_mm": -999.0, "motor_amps": -999.0, "hydro_mpa": -999.0,
                "feed_tph": -999.0, "overload_label": -999.0, "sample_weight": 0.0, "is_padded": True,
            },
            {  # future leakage
                "crusher_id": "CR-01", "shard_id": "S1", "sample_key": "FUT", "event_ts_ms": WE + 1,
                "css_mm": 20.0, "motor_amps": 420.0, "hydro_mpa": 8.5, "feed_tph": 950.0,
            },
            {  # expired beyond grace (WS - 501 < WS - 500)
                "crusher_id": "CR-01", "shard_id": "S1", "sample_key": "EXP", "event_ts_ms": WS - 501,
                "css_mm": 20.0, "motor_amps": 420.0, "hydro_mpa": 8.5, "feed_tph": 950.0,
            },
            {  # inside grace boundary (WS - 500) is accepted
                "crusher_id": "CR-01", "shard_id": "S1", "sample_key": "GRACE", "event_ts_ms": WS - 500,
                "css_mm": 20.0, "motor_amps": 420.0, "hydro_mpa": 8.5, "feed_tph": 950.0,
            },
        ]
        code, res = self.coord.submit_window_segment({"window_id": "W-GUARD", "segment_id": "s0", "readings": payload_rows})
        self.assertEqual(code, 200, res)
        self.assertEqual(res["window"]["padded_slots"], 1)
        self.assertEqual(res["window"]["rejected_future"], 1)
        self.assertEqual(res["window"]["rejected_expired"], 1)
        self.assertEqual(res["window"]["accepted_count"], 4)  # 3 valid + grace-boundary row

        code, settled = self.coord.settle_report_window("W-GUARD")
        self.assertEqual(code, 200)
        self.assertEqual(settled["reconciliation"]["unique_reading_count"], 4)
        self.assertEqual(settled["padded_slots"], 1)

    def test_publication_policy_branches(self) -> None:
        pol = AlarmPublishPolicy()
        early = decide_alarm_publication(pol, phase="EARLY", risk=0.92, model_score=1.0, coverage=0.6, active_count=20)
        self.assertEqual(early.action, "PUBLISH_EARLY")
        self.assertTrue(early.alarm and early.provisional)

        sparse = decide_alarm_publication(pol, phase="EARLY", risk=0.95, model_score=1.0, coverage=0.1, active_count=3)
        self.assertEqual(sparse.action, "HOLD_PENDING")
        self.assertFalse(sparse.alarm)

        severe_but_coverage_gate = decide_alarm_publication(
            AlarmPublishPolicy(early_min_coverage=0.5), phase="EARLY", risk=0.95, model_score=1.0, coverage=0.2, active_count=20
        )
        self.assertEqual(severe_but_coverage_gate.action, "HOLD_PENDING")

        final_alarm = decide_alarm_publication(pol, phase="FINAL", risk=0.78, model_score=0.5, coverage=1.0, active_count=40, reconciled=True)
        self.assertEqual(final_alarm.action, "PUBLISH_FINAL_ALARM")
        self.assertTrue(final_alarm.alarm and not final_alarm.provisional)

        clear = decide_alarm_publication(pol, phase="FINAL", risk=0.4, model_score=-0.2, coverage=1.0, active_count=40)
        self.assertEqual(clear.action, "PUBLISH_FINAL_CLEAR")
        self.assertFalse(clear.alarm)

        drift = decide_alarm_publication(pol, phase="FINAL", risk=0.99, model_score=1.0, coverage=1.0, active_count=40, reconciled=False)
        self.assertEqual(drift.action, "SUPPRESS")
        self.assertFalse(drift.alarm)

        frozen = decide_alarm_publication(pol, phase="FINAL", risk=0.99, model_score=1.0, coverage=1.0, active_count=40, frozen=True)
        self.assertEqual(frozen.action, "SUPPRESS")

        blocked = decide_alarm_publication(pol, phase="FINAL", risk=0.99, model_score=1.0, coverage=1.0, active_count=40, blocked_reason="all shards quarantined")
        self.assertEqual(blocked.action, "SUPPRESS")

    def test_early_then_final_alarm_publication_and_reconciliation_recorded(self) -> None:
        segments = build_stall_replay_segments()
        self._open("W-ALARM", expected_segment_count=6)
        code, r0 = self.coord.submit_window_segment({
            "window_id": "W-ALARM", "segment_id": "seg-00", "segment_seq": 0,
            "readings": [r.to_dict() for r in segments[0]],
        })
        self.assertEqual(code, 200)
        self.assertEqual(r0["publication"]["action"], "HOLD_PENDING")

        code, r1 = self.coord.submit_window_segment({
            "window_id": "W-ALARM", "segment_id": "seg-01", "segment_seq": 1,
            "readings": [r.to_dict() for r in segments[1]],
        })
        self.assertEqual(code, 200)
        self.assertEqual(r1["publication"]["action"], "PUBLISH_EARLY")
        self.assertTrue(r1["publication"]["alarm"])
        self.assertIsNotNone(r1["publication"]["publication_id"])

        for idx in (3, 5, 2, 4):
            code, _ = self.coord.submit_window_segment({
                "window_id": "W-ALARM", "segment_id": f"seg-{idx:02d}", "segment_seq": idx,
                "readings": [r.to_dict() for r in segments[idx]],
            })
            self.assertEqual(code, 200)

        code, settled = self.coord.settle_report_window("W-ALARM")
        self.assertEqual(code, 200, settled)
        self.assertTrue(settled["reconciled"])
        self.assertEqual(settled["publication"]["action"], "PUBLISH_FINAL_ALARM")
        self.assertGreaterEqual(settled["publication"]["risk"], 0.72)

        code, snapshot = self.coord.get_report_window("W-ALARM")
        self.assertEqual(code, 200)
        actions = [(p["phase"], p["action"]) for p in snapshot["publications"]]
        self.assertIn(("EARLY", "PUBLISH_EARLY"), actions)
        self.assertIn(("FINAL", "PUBLISH_FINAL_ALARM"), actions)
        self.assertTrue(snapshot["window"]["settlement"]["reconciliation"]["reconciled"])

    def test_rollback_invalidates_old_segments_and_new_window_continues(self) -> None:
        rows = make_rows(12, seed=12)
        self._open("W-RB")
        self.coord.submit_window_segment({"window_id": "W-RB", "segment_id": "s0", "readings": [r.to_dict() for r in rows[:6]]})
        self.coord.submit_window_segment({"window_id": "W-RB", "segment_id": "s1", "segment_seq": 1, "readings": [r.to_dict() for r in rows[6:]]})
        code, settled = self.coord.settle_report_window("W-RB")
        self.assertEqual(code, 200)
        rev = self.coord.repo.get_policy_state().revision
        self.assertEqual(rev, 2)

        code, rb = self.coord.rollback_policy({"target_checkpoint_revision": 1, "expected_revision": rev, "reason": "test_rollback"})
        self.assertEqual(code, 200, rb)
        self.assertEqual(rb["status"], "ROLLED_BACK")
        self.assertIn("W-RB", rb["frozen_window_ids"])
        self.assertIn("window:W-RB", rb["frozen_batch_ids"])

        code, snap = self.coord.get_report_window("W-RB")
        self.assertEqual(code, 200)
        self.assertEqual(snap["window"]["status"], "FROZEN")

        code, seg_body = self.coord.submit_window_segment({
            "window_id": "W-RB", "segment_id": "late", "readings": [r.to_dict() for r in make_rows(4, seed=3)],
        })
        self.assertEqual(code, 409)
        self.assertEqual(seg_body["error"], "WINDOW_FROZEN")

        code, settle_body = self.coord.settle_report_window("W-RB")
        self.assertEqual(code, 409)
        self.assertEqual(settle_body["error"], "WINDOW_FROZEN")

        # A fresh window bound to the restored revision settles normally.
        self._open("W-NEW")
        new_rows = make_rows(8, seed=13)
        code, _ = self.coord.submit_window_segment({"window_id": "W-NEW", "segment_id": "n0", "readings": [r.to_dict() for r in new_rows]})
        self.assertEqual(code, 200)
        code, new_settled = self.coord.settle_report_window("W-NEW")
        self.assertEqual(code, 200, new_settled)
        self.assertTrue(new_settled["ledger"]["committed"])

    def test_file_database_reconnect_backfill_enters_settlement(self) -> None:
        segments = build_stall_replay_segments()
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = str(Path(tmpdir) / "window_ledger.sqlite3")

            coord1 = CrusherPipelineCoordinator(db_path=db_path)
            code, _ = coord1.open_report_window({
                "window_id": "W-RECONNECT", "window_start_ms": WS, "window_end_ms": WE,
                "expected_segment_count": 6,
            })
            self.assertEqual(code, 200)
            code, _ = coord1.submit_window_segment({
                "window_id": "W-RECONNECT", "segment_id": "seg-00", "readings": [r.to_dict() for r in segments[0]],
            })
            self.assertEqual(code, 200)
            coord1.close()  # process/session ends (disconnect)

            coord2 = CrusherPipelineCoordinator(db_path=db_path)
            try:
                code, snap = coord2.get_report_window("W-RECONNECT")
                self.assertEqual(code, 200)
                self.assertEqual(snap["reading_count"], 8)
                self.assertEqual(len(snap["segments"]), 1)

                for idx in (2, 4, 1, 3, 5):  # backfill乱序 after reconnect
                    code, res = coord2.submit_window_segment({
                        "window_id": "W-RECONNECT", "segment_id": f"seg-{idx:02d}", "segment_seq": idx,
                        "readings": [r.to_dict() for r in segments[idx]],
                    })
                    self.assertEqual(code, 200, res)

                # Retry of the pre-disconnect segment through the legacy batch entry.
                code, retry = coord2.submit_batch({
                    "window_id": "W-RECONNECT", "batch_id": "seg-00",
                    "readings": [r.to_dict() for r in segments[0]],
                })
                self.assertEqual(code, 200)
                self.assertTrue(retry["deduplicated"])
                self.assertEqual(retry["window"]["accepted_count"], 48)

                code, settled = coord2.settle_report_window("W-RECONNECT")
                self.assertEqual(code, 200, settled)
                self.assertTrue(settled["reconciled"])
                self.assertEqual(settled["reconciliation"]["max_delta"], 0.0)
                self.assertEqual(settled["reconciliation"]["unique_reading_count"], 48)
                self.assertTrue(settled["ledger"]["committed"])
            finally:
                coord2.close()

    def test_http_window_routes_and_legacy_batch_entry_routing(self) -> None:
        router = CrusherApiRouter(self.coord)
        rows = make_rows(10, seed=21)

        code, body = router.dispatch("POST", "/api/v1/crusher/windows", json.dumps({
            "window_id": "W-HTTP", "window_start_ms": WS, "window_end_ms": WE,
        }).encode())
        self.assertEqual(code, 200)
        self.assertEqual(body["window"]["status"], "OPEN")

        code, body = router.dispatch(
            "POST", "/api/v1/crusher/windows/W-HTTP/segments",
            json.dumps({"segment_id": "h0", "readings": [r.to_dict() for r in rows[:5]]}).encode(),
        )
        self.assertEqual(code, 200, body)
        self.assertEqual(body["window"]["accepted_count"], 5)

        # Path parameter supplies window_id; body omits it.
        code, body = router.dispatch(
            "POST", "/api/v1/crusher/windows/W-HTTP/segments",
            json.dumps({"segment_id": "h1", "segment_seq": 1, "readings": [r.to_dict() for r in rows[5:]]}).encode(),
        )
        self.assertEqual(code, 200)
        self.assertEqual(body["window"]["accepted_count"], 10)

        # Legacy batch entry carrying window_id is the same continuation entry;
        # a verbatim retry of h0 before settlement is deduplicated.
        code, body = router.dispatch(
            "POST", "/api/v1/crusher/batches",
            json.dumps({"window_id": "W-HTTP", "batch_id": "h0", "readings": [r.to_dict() for r in rows[:5]]}).encode(),
        )
        self.assertEqual(code, 200, body)
        self.assertTrue(body["deduplicated"])
        self.assertEqual(body["window"]["accepted_count"], 10)

        code, body = router.dispatch("GET", "/api/v1/crusher/windows/W-HTTP")
        self.assertEqual(code, 200)
        self.assertEqual(body["window"]["window_id"], "W-HTTP")

        code, body = router.dispatch("POST", "/api/v1/crusher/windows/W-HTTP/evaluate", b"{}")
        self.assertEqual(code, 200)
        self.assertIn(body["publication"]["action"], {"HOLD_PENDING", "PUBLISH_FINAL_CLEAR", "PUBLISH_FINAL_ALARM"})

        code, body = router.dispatch("POST", "/api/v1/crusher/windows/W-HTTP/settle", b"{}")
        self.assertEqual(code, 200, body)
        self.assertTrue(body["reconciled"])

        # Segments arriving after settlement are rejected (open a new window).
        code, body = router.dispatch(
            "POST", "/api/v1/crusher/windows/W-HTTP/segments",
            json.dumps({"segment_id": "late", "readings": [r.to_dict() for r in rows[:2]]}).encode(),
        )
        self.assertEqual(code, 409)
        self.assertEqual(body["error"], "WINDOW_SETTLED")

        # Unknown window -> 404; unknown route -> 404.
        self.assertEqual(router.dispatch("GET", "/api/v1/crusher/windows/NOPE")[0], 404)
        self.assertEqual(router.dispatch("GET", "/api/v1/crusher/windows/NOPE/segments")[0], 404)

        code, listing = router.dispatch("GET", "/api/v1/crusher/windows?limit=10")
        self.assertEqual(code, 200)
        self.assertIn("W-HTTP", [w["window_id"] for w in listing["windows"]])
        self.assertGreaterEqual(listing["stats"]["total"], 1)

    def test_service_standalone_without_ledger_committer(self) -> None:
        repo = CrusherWalRepository(":memory:")
        svc = WindowReconcileService(":memory:", policy_provider=repo.get_policy_state)
        try:
            rows = make_rows(6, seed=31)
            svc.open_window({"window_id": "W-STANDALONE", "window_start_ms": WS, "window_end_ms": WE})
            res = svc.submit_segment({"window_id": "W-STANDALONE", "segment_id": "s0", "readings": [r.to_dict() for r in rows]})
            self.assertEqual(res.window_status, "OPEN")
            settlement = svc.settle_window("W-STANDALONE")
            self.assertEqual(settlement.http_status, 200)
            self.assertEqual(settlement.status, "SETTLED")
            self.assertTrue(settlement.reconciled)
            self.assertFalse(settlement.ledger["attempted"])
        finally:
            svc.close()
            repo.close()

    def test_window_benchmark_small_items_keeps_budget(self) -> None:
        metrics = run_window_benchmark(items=120, segment_size=20, seed=5)
        self.assertEqual(metrics.items, 120)
        self.assertGreater(metrics.throughput_items_per_sec, 0.0)
        self.assertGreater(metrics.peak_memory_kb, 0.0)
        self.assertTrue(metrics.budget_ok, f"budget failed: {metrics.to_dict()}")
        self.assertTrue(metrics.linear_budget_ok, f"linear budget failed: {metrics.to_dict()}")

    def test_window_benchmark_1000_items_within_existing_baseline_budget(self) -> None:
        metrics = run_window_benchmark(items=1000, segment_size=50, seed=42)
        data = metrics.to_dict()
        self.assertTrue(metrics.budget_ok, data)
        self.assertTrue(metrics.linear_budget_ok, data)
        # The continuation path must stay in the same O(N) class as the baseline.
        self.assertLess(metrics.time_ratio_vs_baseline, 6.0, data)
        self.assertLess(metrics.memory_ratio_vs_baseline, 4.0, data)

    def test_window_replay_function_and_cli_command(self) -> None:
        outcome = run_window_replay(include_perf=False)
        self.assertTrue(outcome["all_passed"], json.dumps(outcome, ensure_ascii=False)[:2000])
        for key in (
            "out_of_order_settlement_matches_whole_window",
            "segment_retry_deduplicated",
            "empty_slot_and_window_exclusions",
            "early_publish_for_severe_partial",
            "rollback_freezes_old_segments_and_new_window_continues",
        ):
            self.assertTrue(outcome["scenarios"][key]["passed"], key)

        buf = io.StringIO()
        with contextlib.redirect_stdout(buf):
            rc = cli_main(["window-replay", "--no-perf"])
        self.assertEqual(rc, 0)
        parsed = json.loads(buf.getvalue())
        self.assertTrue(parsed["all_passed"])

        buf_bench = io.StringIO()
        with contextlib.redirect_stdout(buf_bench):
            rc_bench = cli_main(["window-bench", "--items", "120", "--segment-size", "20"])
        self.assertEqual(rc_bench, 0)
        self.assertTrue(json.loads(buf_bench.getvalue())["budget_ok"])

    def test_alias_packages_resolve_to_canonical_service(self) -> None:
        from cone_crush_align.window_continuation.service import WindowReconcileService as AliasA
        from cone_crush_align.batch_window_reconcile.service import WindowReconcileService as AliasB
        self.assertIs(AliasA, WindowReconcileService)
        self.assertIs(AliasB, WindowReconcileService)


if __name__ == "__main__":
    unittest.main()
