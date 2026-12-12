"""One-minute sample peaks are not duration-weighted rollups."""
import unittest

from custom_components.influxdb_history.provider import (
    HistoryError,
    HistoryProvider,
    SeriesRequest,
)

MINUTE = 60_000
START = 1_797_030_000_000 // MINUTE * MINUTE
IDS = ("upload", "download")


def definition(name):
    return {
        "metric_id": name,
        "primary_status_entity": "sensor.wan_" + name,
        "primary_entity": "wan_" + name,
        "fallback_status_entity": "",
        "enabled": True,
        "profile": "gauge",
        "rollup_15m": True,
        "rollup_1h": True,
        "output_table_15m": "ha_gauge_15m_1y_revision",
        "output_table_1h": "ha_gauge_1h_2y_revision",
        "source_table": "sensor__data_rate",
        "value_field": "value",
        "state_class": "measurement",
        "unit_of_measurement": "Mbit/s",
        "min_valid": 0,
        "max_valid": 1000.5,
    }


class RawPeakTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.calls = []
        self.definitions = [definition(name) for name in IDS]
        self.rows = [
            {"metric_id": "upload", "bucket_start_ns": START * 1_000_000,
             "value": 200.5, "samples": 30},
            {"metric_id": "upload", "bucket_start_ns": (START + 2 * MINUTE) * 1_000_000,
             "value": 0.0, "samples": 1},
            {"metric_id": "download", "bucket_start_ns": START * 1_000_000,
             "value": 900.5, "samples": 29},
        ]

        async def query(sql, params):
            self.calls.append((sql, params))
            if "FROM ha_rollup_metric_registry" in sql:
                return self.definitions
            return self.rows

        self.provider = HistoryProvider(query)
        self.addCleanup(self.provider.clear)

    def request(self, **overrides):
        args = {"resolution": "1m", "statistic": "max", "max_points": 1500}
        args.update(overrides)
        return SeriesRequest.create(IDS, START, START + 3 * MINUTE, **args)

    async def test_peaks_gap_zero_and_unknown_duration_coverage(self):
        response = await self.provider.get(self.request(), lambda _: True)
        self.assertEqual(len(self.calls), 2)
        sql, params = self.calls[1]
        self.assertIn("date_bin(INTERVAL '1 minute', time)", sql)
        self.assertIn("MAX(value)", sql)
        self.assertIn("UNION ALL", sql)
        self.assertIn("FROM sensor__data_rate", sql)
        self.assertIn("unit_of_measurement=$unit0", sql)
        self.assertIn("value >= $minimum0", sql)
        self.assertIn("value <= $maximum0", sql)
        self.assertEqual(params["unit0"], "Mbit/s")
        self.assertEqual(params["source0"], "wan_download")
        self.assertEqual(params["source1"], "wan_upload")
        self.assertEqual(params["maximum0"], 1000.5)
        self.assertNotIn("'wan_upload'", sql)
        s = response["series"]["upload"]
        self.assertEqual(s["points"], [[START, 200.5], [START+MINUTE, None], [START+2*MINUTE, 0]])
        self.assertEqual(s["quality"], ["observed_peak", "missing", "observed_peak"])
        self.assertEqual(s["coverage"], [None, None, None])
        self.assertEqual(s["resolution"], "1m")
        self.assertEqual(s["unit"], "Mbit/s")

    async def test_raw_source_is_authorized_and_identity_checked(self):
        with self.assertRaisesRegex(HistoryError, "permission"):
            await self.provider.get(self.request(), lambda e: e != "sensor.wan_download")
        self.assertEqual(len(self.calls), 1)
        for changes in (
            {"source_table": "sensor;DROP TABLE"},
            {"primary_entity": "private"},
            {"fallback_status_entity": "sensor.private"},
            {"value_field": "private_field"},
            {"state_class": "total"},
            {"unit_of_measurement": "none"},
            {"min_valid": 2000, "max_valid": 1},
        ):
            with self.subTest(changes=changes):
                self.definitions[0] = {**definition("upload"), **changes}
                with self.assertRaisesRegex(HistoryError, "raw|Raw|source"):
                    await self.provider.get(self.request(), lambda _: True)
        self.assertTrue(all("FROM ha_rollup_metric_registry" in sql for sql, _ in self.calls))

    async def test_invalid_samples_are_rejected(self):
        self.rows[0]["samples"] = 0
        with self.assertRaisesRegex(HistoryError, "sample"):
            await self.provider.get(self.request(), lambda _: True)

    def test_only_completed_minutes_and_peak_statistic(self):
        r = SeriesRequest.create(IDS, START + 1, START+3*MINUTE-1,
                                 resolution="1m", statistic="max")
        self.assertEqual(r.bounds("1m"), (START+MINUTE, START+2*MINUTE))
        for options in ({"statistic":"mean"}, {"allow_partial":True}):
            with self.assertRaises(HistoryError):
                self.request(**options)
        with self.assertRaisesRegex(HistoryError, "budget"):
            SeriesRequest.create(IDS, START, START+3001*MINUTE, resolution="1m",
                                 statistic="max", max_points=3000)

    async def test_24_hour_request_chunks_and_preserves_all_points(self):
        self.rows = []
        response = await self.provider.get(
            SeriesRequest.create(IDS, START, START+1440*MINUTE, resolution="1m",
                                 statistic="max", max_points=1500),
            lambda _: True,
        )
        self.assertEqual(len(self.calls), 7)
        self.assertEqual(len(response["series"]["upload"]["points"]), 1440)
        self.assertEqual(response["series"]["upload"]["points"][-1], [START+1439*MINUTE, None])
        for (_, prev), (_, nxt) in zip(self.calls[1:], self.calls[2:]):
            self.assertEqual(prev["end_iso"], nxt["start_iso"])


if __name__ == "__main__":
    unittest.main()
