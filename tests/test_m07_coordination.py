"""Check M07 selection, deadlines and immutable recovery fallback."""
from datetime import datetime, timedelta, timezone
import unittest
from unittest.mock import mock_open, patch

from M07 import analytics, recovery
from M09.common import digest, encoded, slot


class CoordinationTests(unittest.TestCase):
    def setUp(self):
        self.start = slot("2024-07-08 21:00:00")
        self.end = slot("2024-07-08 23:00:00")
        self.cutoff = slot("2024-07-09 00:00:00")
        self.as_of = datetime(2026, 12, 8, tzinfo=timezone.utc)
        self.run = "fixture-run"
        self.work = f"{recovery.ROOT}/runs/{self.run}"
        self.request = dict(target_start=str(self.start), target_end=str(self.end), cutoff=str(self.cutoff),
                            as_of=self.as_of.isoformat(), model_version="1" * 64,
                            sources=[dict(marker="/gomo/example/_CLEAN_READY", clean_version="2" * 64)])
        self.plan = dict(run_id=self.run, request=self.request, expected_sources=self.request["sources"],
                         sensor_snapshot_id="test-snapshot", sensor_metadata={"version": "3" * 64},
                         deadline=(self.as_of + timedelta(seconds=120)).isoformat())

    def report(self):
        identity = dict(self.request, sensor_snapshot_id=self.plan["sensor_snapshot_id"],
                        sensor_metadata=self.plan["sensor_metadata"], rule_version=2)
        rid = digest(encoded(identity))
        marker = f"{self.work}/recovered/recovery_id={rid}/_RECOVERED_READY"
        return dict(identity, recovery_id=rid, ready=marker, parent_run_id=self.run,
                    finished_at=self.as_of.isoformat(), status="published", rows=8, rows_sha256="4" * 64)

    def test_full_day_scope_includes_prior_hours_but_recovery_uses_cutoff(self):
        times = [slot(f"2024-07-08 {hour:02}:00:00") for hour in (1, 18, 20, 21, 22, 23)]
        entries = {at: dict(marker=f"/gomo/clean/h{at.hour}/_CLEAN_READY", clean_version="2" * 64) for at in times}
        analytics_refs, _, context = recovery.choices(entries, self.start, self.end, self.cutoff, True)
        self.assertEqual(sorted(hour for ref in analytics_refs for hour in ref["hours"]), ["01", "18", "20", "21", "22", "23"])
        self.assertIn(times[-1], context)
        self.assertNotIn(times[0], context)
        self.assertIsNone(recovery.skip_reason(context, self.start, self.end, self.cutoff, self.as_of))
        self.assertEqual(recovery.skip_reason({self.start: {}}, self.start, self.start+timedelta(hours=1),
                                              self.cutoff, self.as_of), "insufficient_context")

    def test_receipt_key_changes_with_model_scope_and_availability_policy(self):
        base = dict(raw_fingerprint=["CRC", "bytes"], recovery={"model_version": "1"}, receipt="/gomo/receipts/hour")
        first = recovery.receipt_path(base, [], [], self.cutoff, "insufficient_context")
        self.assertNotEqual(first, recovery.receipt_path(base, [], [], self.cutoff, None))
        self.assertNotEqual(first, recovery.receipt_path(dict(base, recovery={"model_version": "2"}), [],
                                                         [], self.cutoff, "insufficient_context"))
        self.assertNotEqual(first, recovery.receipt_path(base, self.request["sources"], [],
                                                         self.cutoff, "insufficient_context"))

    def test_child_requires_matching_model_sources_and_own_ready_marker(self):
        report = self.report()
        with patch.object(recovery, "read_ready", return_value=report):
            self.assertEqual(recovery.checked_outcome(self.plan, report)["status"], "published")
            for change in (dict(model_version="0" * 64), dict(sources=[]),
                           dict(ready="/gomo/different/_RECOVERED_READY")):
                with self.subTest(change=change), self.assertRaises(ValueError):
                    recovery.checked_outcome(self.plan, dict(report, **change))
        with patch.object(recovery, "read_ready", return_value=dict(report, model_version="0" * 64)):
            with self.assertRaises(ValueError):
                recovery.checked_outcome(self.plan, report)
        self.assertEqual(recovery.checked_outcome(self.plan, dict(report, status="no_candidates", rows=0)),
                         recovery.clean_only("no_candidates"))

    def test_late_child_produces_clean_only_outcome(self):
        report = dict(self.report(), finished_at=(self.as_of+timedelta(seconds=121)).isoformat())
        with patch.object(recovery, "read_json", side_effect=[self.plan, report]), \
                patch.object(recovery, "exists", return_value=False), patch.object(recovery, "put_once") as put:
            recovery.accept(self.work, "ok")
        put.assert_called_once_with(f"{self.work}/recovery_outcome.json", recovery.clean_only("recovery_late"))

    def test_manifest_selection_does_not_adopt_result_on_retry(self):
        fallback = recovery.clean_only("recovery_timeout")
        plan = dict(self.plan, skip_reason=None, preselected=None, date_madrid="2024-07-08",
                    clean=self.request["sources"], receipt=None)
        manifest = {key: plan[key] for key in ("sensor_snapshot_id", "sensor_metadata")}
        manifest.update(recovery_id=None, orc_location=f"{self.work}/analytics_input/data")
        with patch.object(analytics, "exists", return_value=True), \
                patch.object(analytics, "read_json", side_effect=[plan, fallback]) as read, \
                patch.object(analytics, "build", return_value=(manifest, "checksum")) as build, \
                patch.object(analytics, "put_once"), patch.object(analytics, "script", return_value="SQL"):
            analytics.select(self.work, self.run, "none")
        self.assertEqual(read.call_count, 2)
        self.assertEqual(build.call_args.args[-2:], (None, fallback))

    def test_retry_supports_shared_manifest_without_recovery_outcome(self):
        version = "1" * 64
        manifest = dict(run_id=self.run, date_madrid="2024-07-08")
        for receipt in (None, "/gomo/receipts/legacy"):
            with self.subTest(receipt=receipt), patch("builtins.open", mock_open()), \
                    patch.object(analytics.fcntl, "flock"), patch.object(analytics, "exists", return_value=False), \
                    patch.object(analytics, "dfs", return_value=encoded(dict(version=version, receipt=receipt))), \
                    patch.object(analytics, "read_input", return_value=(manifest, version)), \
                    patch.object(analytics, "archive") as archive, patch.object(analytics, "put_once") as put:
                analytics.publish(self.work, self.run, version)
                archive.assert_called_once()
                if receipt:
                    put.assert_called_once_with(receipt, (self.run + "\n").encode())
                else:
                    put.assert_not_called()


if __name__ == "__main__":
    unittest.main()
