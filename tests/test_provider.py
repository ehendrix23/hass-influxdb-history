"""Contract tests for the shared InfluxDB series provider."""
import asyncio
import unittest

from custom_components.influxdb_history.provider import (
    HistoryError,
    HistoryProvider,
    SeriesRequest,
)

HOUR = 3_600_000
QUARTER = 900_000
START = 1_797_030_000_000
START = START // HOUR * HOUR
IDS = ("office", "basement", "gateway")


def metric(name, *, enabled=True, profile="gauge", fallback=""):
    return {
        "metric_id": name,
        "primary_status_entity": "sensor." + name,
        "fallback_status_entity": fallback,
        "enabled": enabled,
        "profile": profile,
        "rollup_15m": True,
        "rollup_1h": True,
        "output_table_15m": "ha_gauge_15m_1y_revision",
        "output_table_1h": "ha_gauge_1h_2y_revision",
        "unit_of_measurement": "none",
    }


def row(name, time_ms, value, quality="primary", coverage=1.0):
    return {
        "metric_id": name,
        "bucket_start_ns": time_ms * 1_000_000,
        "value": value,
        "quality": quality,
        "coverage_ratio": coverage,
    }


class Database:
    """External query boundary; emulate only the database results."""

    def __init__(self):
        self.calls = []
        self.metrics = [metric(name) for name in IDS]
        self.rows = [
            row("office", START, 31),
            row("office", START + 2 * HOUR, 29),
            row("basement", START, 16),
            row("basement", START + HOUR, 15, "gap", 0),
            row("gateway", START, 6),
        ]
        self.delay = None

    async def __call__(self, sql, params):
        self.calls.append((sql, params))
        if self.delay:
            await self.delay.wait()
        names = [v for k, v in params.items() if k.startswith("metric")]
        if "FROM ha_rollup_metric_registry" in sql:
            return [r for r in self.metrics if r["metric_id"] in names]
        start, end = params["start_ms"], params["end_ms"]
        step = QUARTER if "_15m_" in sql else HOUR
        return [
            r for r in reversed(self.rows)
            if r["metric_id"] in names
            and start <= r["bucket_start_ns"] // 1_000_000 < end
            and (r["bucket_start_ns"] // 1_000_000) % step == 0
        ]


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.db = Database()
        self.provider = HistoryProvider(self.db, clock=lambda: START + 100 * HOUR)
        self.addCleanup(self.provider.clear)

    def request(self, names=IDS, **options):
        return SeriesRequest.create(
            names, START, START + 3 * HOUR,
            resolution=options.get("resolution", "1h"),
            statistic=options.get("statistic", "max"),
            max_points=options.get("max_points", 500),
            allow_partial=options.get("allow_partial", False),
        )

    async def test_batched_hourly_max_and_gaps(self):
        result = await self.provider.get(self.request(), lambda _: True)
        self.assertEqual(len(self.db.calls), 2)
        sql, params = self.db.calls[1]
        self.assertIn("ROW_NUMBER() OVER", sql)
        self.assertIn("ORDER BY time DESC", sql)
        self.assertIn("max AS value", sql)
        self.assertNotIn("'office'", sql)
        self.assertEqual(params["start_ms"], START)
        self.assertEqual(
            result["series"]["office"]["points"],
            [[START, 31], [START + HOUR, None], [START + 2 * HOUR, 29]],
        )
        self.assertEqual(
            result["series"]["basement"]["points"],
            [[START, 16], [START + HOUR, None], [START + 2 * HOUR, None]],
        )
        self.assertEqual(
            result["series"]["gateway"]["points"],
            [[START, 6], [START + HOUR, None], [START + 2 * HOUR, None]],
        )
        self.assertEqual(result["series"]["office"]["resolution"], "1h")

    async def test_permission_rechecked_before_cached_data(self):
        await self.provider.get(self.request(), lambda _: True)
        with self.assertRaisesRegex(HistoryError, "permission"):
            await self.provider.get(
                self.request(), lambda entity: entity != "sensor.basement"
            )
        self.assertEqual(len(self.db.calls), 3)

    async def test_fallback_entity_permission(self):
        self.db.metrics[0] = metric("office", fallback="sensor.private")
        with self.assertRaisesRegex(HistoryError, "permission"):
            await self.provider.get(
                self.request(("office",)), lambda entity: entity != "sensor.private"
            )
        self.assertEqual(len(self.db.calls), 1)

    async def test_registry_disabled_or_unknown(self):
        self.db.metrics[0] = metric("office", enabled=False)
        with self.assertRaisesRegex(HistoryError, "not registered"):
            await self.provider.get(self.request(("office",)), lambda _: True)
        self.assertEqual(len(self.db.calls), 1)

    async def test_invalid_table_rejected(self):
        self.db.metrics[0]["output_table_1h"] = "sensor; DROP TABLE sensor"
        with self.assertRaisesRegex(HistoryError, "table"):
            await self.provider.get(self.request(("office",)), lambda _: True)
        self.assertEqual(len(self.db.calls), 1)

    async def test_identical_requests_share_cache(self):
        first, second = await asyncio.gather(
            self.provider.get(self.request(), lambda _: True),
            self.provider.get(self.request(), lambda _: True),
        )
        self.assertEqual(first, second)
        self.assertEqual(
            len([s for s, p in self.db.calls if "ha_rollup_metric_registry" not in s]), 1
        )
        await self.provider.get(self.request(), lambda _: True)
        self.assertEqual(
            len([s for s, p in self.db.calls if "ha_rollup_metric_registry" not in s]), 1
        )

    async def test_counter_must_request_counter_statistic(self):
        self.db.metrics[0] = metric("office", profile="counter_total_increasing")
        self.db.metrics[0]["output_table_15m"] = "ha_counter_15m_1y_revision"
        self.db.metrics[0]["output_table_1h"] = "ha_counter_1h_2y_revision"
        with self.assertRaisesRegex(HistoryError, "statistic"):
            await self.provider.get(self.request(("office",)), lambda _: True)
        result = await self.provider.get(
            self.request(("office",), statistic="change"), lambda _: True
        )
        self.assertIn("change AS value", self.db.calls[-1][0])
        self.assertEqual(result["series"]["office"]["points"][0], [START, 31])

    async def test_auto_uses_fifteen_minute_or_hourly(self):
        self.db.rows = [row("office", START, 31), row("office", START + QUARTER, 32)]
        fine = await self.provider.get(
            self.request(("office",), resolution="auto"), lambda _: True
        )
        self.assertEqual(fine["series"]["office"]["resolution"], "15m")
        coarse = await self.provider.get(
            self.request(("office",), resolution="auto", max_points=4), lambda _: True
        )
        self.assertEqual(coarse["series"]["office"]["resolution"], "1h")

    async def test_incomplete_and_duplicate_rows_fail_closed(self):
        self.db.rows = [row("office", START, 31), row("office", START, 32)]
        with self.assertRaisesRegex(HistoryError, "duplicate"):
            await self.provider.get(self.request(("office",)), lambda _: True)
        self.db.rows = [row("office", START, 31, "partial_gap", 0.5)]
        result = await self.provider.get(self.request(("office",)), lambda _: True)
        self.assertIsNone(result["series"]["office"]["points"][0][1])

    async def test_observed_gauge_max_retains_partial_quality(self):
        self.db.rows = [row("office", START, 34, "partial_gap", 0.996),
                        row("office", START + HOUR, 34, "gap", 0)]
        result = await self.provider.get(
            self.request(("office",), allow_partial=True), lambda _: True
        )
        series = result["series"]["office"]
        self.assertEqual(series["points"], [[START, 34], [START + HOUR, None],
                                             [START + 2 * HOUR, None]])
        self.assertEqual(series["quality"], ["partial_gap", "gap", "missing"])
        self.assertEqual(series["coverage"], [0.996, 0.0, None])
        self.db.metrics[0] = metric("office", profile="counter_total_increasing")
        self.db.metrics[0]["output_table_15m"] = "ha_counter_15m_1y_revision"
        self.db.metrics[0]["output_table_1h"] = "ha_counter_1h_2y_revision"
        with self.assertRaisesRegex(HistoryError, "partial"):
            await self.provider.get(
                self.request(("office",), statistic="change", allow_partial=True),
                lambda _: True,
            )

    async def test_large_range_is_bounded_and_sql_chunks_are_complete(self):
        request = SeriesRequest.create(
            IDS, START, START + 200 * HOUR, resolution="1h",
            statistic="max", max_points=300,
        )
        result = await self.provider.get(request, lambda _: True)
        self.assertEqual(len(result["series"]["office"]["points"]), 200)
        calls = [(s, p) for s, p in self.db.calls if "ha_rollup_metric_registry" not in s]
        self.assertEqual(len(calls), 2)
        self.assertEqual(calls[0][1]["end_ms"], calls[1][1]["start_ms"])
        with self.assertRaisesRegex(HistoryError, "range"):
            SeriesRequest.create(IDS, START, START + 4000 * HOUR, resolution="1h")

    def test_request_validation(self):
        for names in [[], ["bad;sql"], ["office", "office"]]:
            with self.assertRaises(HistoryError):
                self.request(names)
        with self.assertRaises(HistoryError):
            SeriesRequest.create(IDS, START, START, resolution="1h")


if __name__ == "__main__":
    unittest.main()
