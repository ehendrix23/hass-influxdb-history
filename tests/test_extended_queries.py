"""Contracts for calendar totals, sample statistics and held states."""
import unittest
from datetime import datetime, timezone

from custom_components.influxdb_history.provider import HistoryError, HistoryProvider, SeriesRequest

HOUR = 3_600_000
MINUTE = 60_000
START = 1_797_030_000_000 // HOUR * HOUR


def timestamp(s):
    return int(datetime.fromisoformat(s).timestamp() * 1000)


def metric(name, profile="gauge", **overrides):
    counter = profile.startswith("counter")
    family = "counter" if counter else "gauge"
    return {
        "metric_id": name,
        "primary_status_entity": "sensor." + name,
        "primary_entity": name,
        "fallback_status_entity": "",
        "profile": profile,
        "source_table": "sensor__power" if not counter else "sensor__energy",
        "value_field": "value",
        "state_class": "total_increasing" if profile == "counter_total_increasing" else "total" if counter else "measurement",
        "unit_of_measurement": "kWh" if counter else "kW",
        "enabled": True,
        "rollup_15m": True,
        "rollup_1h": True,
        "output_table_15m": f"ha_{family}_15m_1y_revision",
        "output_table_1h": f"ha_{family}_1h_2y_revision",
        **overrides,
    }


class ExtendedQueryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.metrics = [metric("power"), metric("energy", "counter_total_increasing")]
        self.calls = []
        self.rows = []
        self.seed = []

        async def query(sql, params):
            self.calls.append((sql, params))
            if "FROM ha_rollup_metric_registry" in sql:
                keys = [v for k, v in params.items() if k.startswith("metric")]
                return [r for r in self.metrics if r["metric_id"] in keys]
            if "seed_value" in sql:
                return self.seed
            return self.rows

        self.provider = HistoryProvider(query)
        self.addCleanup(self.provider.clear)

    async def test_calendar_daily_counter_sums_dst_and_missing(self):
        start = timestamp("2026-03-07T07:00:00+00:00")
        spring = timestamp("2026-03-08T07:00:00+00:00")
        next_day = timestamp("2026-03-09T06:00:00+00:00")
        end = timestamp("2026-03-10T06:00:00+00:00")
        self.rows = [
            {"metric_id": "energy", "period_ms": start, "value": 12.0,
             "coverage_seconds": 86400, "buckets": 24, "valid_buckets": 24},
            {"metric_id": "energy", "period_ms": spring, "value": 11.5,
             "coverage_seconds": 82800, "buckets": 23, "valid_buckets": 23},
            {"metric_id": "energy", "period_ms": next_day, "value": 1.0,
             "coverage_seconds": 3600, "buckets": 1, "valid_buckets": 1},
        ]
        request = SeriesRequest.create(["energy"], start, end, resolution="day",
                                       statistic="change", time_zone="America/Denver")
        series = (await self.provider.get(request, lambda _: True))["series"]["energy"]
        self.assertEqual(series["points"], [[start, 12.0], [spring, 11.5], [next_day, None]])
        self.assertEqual(series["period_ends_ms"], [spring, next_day, end])
        self.assertEqual(series["coverage"], [1, 1, 1/24])
        self.assertEqual(series["quality"], ["aggregate_complete", "aggregate_complete", "partial_gap"])
        sql, params = self.calls[-1]
        self.assertIn("ROW_NUMBER() OVER", sql)
        self.assertIn("SUM(valid_value)", sql)
        self.assertEqual(params["end1"] - params["start1"], 23*HOUR)
        self.assertIn("ha_counter_1h_2y_revision", sql)

    async def test_calendar_long_range_and_weighted_gauge_mean(self):
        start = timestamp("2026-01-01T00:00:00+00:00")
        feb = timestamp("2026-02-01T00:00:00+00:00")
        end = timestamp("2027-02-01T00:00:00+00:00")
        self.rows = [{"metric_id":"power","period_ms":start,"value":2.5,
                      "coverage_seconds":31*86400,"buckets":744,"valid_buckets":744}]
        r = SeriesRequest.create(["power"], start, end, resolution="month", statistic="mean")
        series = (await self.provider.get(r, lambda _:True))["series"]["power"]
        self.assertEqual(len(series["points"]),13)
        self.assertEqual(series["points"][:2], [[start,2.5],[feb,None]])
        self.assertIn("SUM(valid_value * covered)",self.calls[-1][0])
        self.assertEqual(series["period_ends_ms"][0],feb)

    async def test_range_counter_total_and_quarter_hour_boundaries(self):
        start=START+15*MINUTE
        end=START+45*MINUTE
        self.rows=[{"metric_id":"energy","period_ms":start,"value":0.75,
                    "coverage_seconds":1800,"buckets":2,"valid_buckets":2}]
        r=SeriesRequest.create(["energy"],start,end,resolution="range",statistic="change")
        s=(await self.provider.get(r,lambda _:True))["series"]["energy"]
        self.assertEqual(s["points"],[[start,0.75]])
        self.assertIn("ha_counter_15m_1y_revision",self.calls[-1][0])
        with self.assertRaisesRegex(HistoryError,"align"):
            SeriesRequest.create(["energy"],start+1,end,resolution="range",statistic="change")

    async def test_calendar_partial_gauge_and_bad_database_rows(self):
        self.rows=[{"metric_id":"power","period_ms":START,"value":2.5,
                    "coverage_seconds":3600,"buckets":1,"valid_buckets":1}]
        r=SeriesRequest.create(["power"],START,START+2*HOUR,resolution="range",statistic="max",allow_partial=True)
        s=(await self.provider.get(r,lambda _:True))["series"]["power"]
        self.assertEqual(s["points"],[[START,2.5]])
        self.assertEqual(s["coverage"],[0.5])
        r2=SeriesRequest.create(["power"],START,START+2*HOUR,resolution="range",statistic="max")
        self.rows[0]["buckets"]=3
        with self.assertRaisesRegex(HistoryError,"aggregate"):
            await self.provider.get(r2,lambda _:True)

    async def test_raw_period_snapshot_not_counter_sum(self):
        self.rows=[{"metric_id":"energy","bucket_start_ns":START*1000000,"value":2.5,"samples":4}]
        r=SeriesRequest.create(["energy"],START,START+2*HOUR,resolution="1h",
                               statistic="last",source="samples")
        s=(await self.provider.get(r,lambda _:True))["series"]["energy"]
        self.assertEqual(s["points"],[[START,2.5],[START+HOUR,None]])
        sql,params=self.calls[-1]
        self.assertIn("LAST_VALUE(value ORDER BY time)",sql)
        self.assertIn("state_class=$class0",sql)
        self.assertEqual(params["class0"],"total_increasing")
        with self.assertRaisesRegex(HistoryError,"statistic"):
            await self.provider.get(SeriesRequest.create(["energy"],START,START+HOUR,resolution="1h",
                                            statistic="mean",source="samples"),lambda _:True)

    async def test_sample_aggregation_explicit_mean(self):
        self.rows=[{"metric_id":"power","bucket_start_ns":START*1000000,"value":2.5,"samples":4}]
        r=SeriesRequest.create(["power"],START,START+10*MINUTE,resolution="5m",
                               statistic="mean",source="samples")
        s=(await self.provider.get(r,lambda _:True))["series"]["power"]
        self.assertEqual(s["quality"],["observed_mean","missing"])
        self.assertIn("AVG(value)",self.calls[-1][0])
        self.assertEqual(s["points"],[[START,2.5],[START+5*MINUTE,None]])

    async def test_held_state_uses_last_actual_sample_not_peak_and_clears_on_invalid(self):
        self.seed=[{"metric_id":"power","seed_value":2.0}]
        self.rows=[
            {"metric_id":"power","bucket_start_ns":(START+MINUTE)*1000000,
             "value":12,"last_value":3,"samples":2},
            {"metric_id":"power","bucket_start_ns":(START+3*MINUTE)*1000000,
             "value":None,"last_value":None,"samples":0},
            {"metric_id":"power","bucket_start_ns":(START+5*MINUTE)*1000000,
             "value":0,"last_value":0,"samples":1},
        ]
        r=SeriesRequest.create(["power"],START,START+7*MINUTE,resolution="1m",
                               statistic="max",source="samples",fill="hold")
        s=(await self.provider.get(r,lambda _:True))["series"]["power"]
        self.assertEqual(s["points"],[[START,2],[START+MINUTE,12],[START+2*MINUTE,3],
                         [START+3*MINUTE,None],[START+4*MINUTE,None],[START+5*MINUTE,0],[START+6*MINUTE,0]])
        self.assertEqual(s["quality"],["held_state","observed_peak","held_state","unavailable","missing","observed_peak","held_state"])
        self.assertTrue(all(c is None for c in s["coverage"]))
        self.assertIn("ha_entity_status",self.calls[-1][0])
        self.assertIn("LAST_VALUE(v ORDER BY event_ns, priority)",self.calls[-1][0])

    async def test_hold_rejects_counter_and_never_returns_unauthorized(self):
        r=SeriesRequest.create(["energy"],START,START+HOUR,resolution="1m",
                               statistic="max",source="samples",fill="hold")
        with self.assertRaisesRegex(HistoryError,"hold"):
            await self.provider.get(r,lambda _:True)
        self.assertEqual(len(self.calls),1)
        r=SeriesRequest.create(["power"],START,START+HOUR,resolution="1m",
                               statistic="max",source="samples",fill="hold")
        with self.assertRaisesRegex(HistoryError,"permission"):
            await self.provider.get(r,lambda _:False)
        self.assertEqual(len(self.calls),2)

    def test_more_than_twelve_metrics_and_bad_request_modes(self):
        r=SeriesRequest.create([f"metric{i}" for i in range(20)],START,START+HOUR,resolution="1h")
        self.assertEqual(len(r.metric_ids),20)
        for options in ({"resolution":"month","source":"samples"},
                        {"resolution":"5m","source":"rollup"},
                        {"resolution":"1m","source":"samples","allow_partial":True},
                        {"resolution":"day","time_zone":"Invalid/Zone"},
                        {"resolution":"1h","fill":"hold"}):
            with self.subTest(options=options),self.assertRaises(HistoryError):
                SeriesRequest.create(["power"],START,START+HOUR,**options)

    async def test_unitless_raw_gauge_and_subminute_resolution(self):
        self.metrics=[metric("power",source_table="sensor",unit_of_measurement="none")]
        self.rows=[{"metric_id":"power","bucket_start_ns":START*1000000,"value":7,"samples":1}]
        r=SeriesRequest.create(["power"],START,START+10_000,resolution="5s",statistic="max",source="samples")
        s=(await self.provider.get(r,lambda _:True))["series"]["power"]
        self.assertEqual(s["points"],[[START,7],[START+5000,None]])
        self.assertIsNone(s["unit"])
        self.assertIn("unit_of_measurement IS NULL",self.calls[-1][0])
        self.assertNotIn("unit0",self.calls[-1][1])

    def test_local_calendar_fall_dst_week_quarter_and_year(self):
        start=timestamp("2026-11-01T06:00:00+00:00")
        end=timestamp("2026-11-02T07:00:00+00:00")
        r=SeriesRequest.create(["energy"],start,end,resolution="day",statistic="change",time_zone="America/Denver")
        self.assertEqual(r.periods,((start,end),))
        self.assertEqual(end-start,25*HOUR)
        start=timestamp("2026-12-30T07:00:00+00:00")
        end=timestamp("2027-01-05T07:00:00+00:00")
        monday=timestamp("2027-01-04T07:00:00+00:00")
        new_year=timestamp("2027-01-01T07:00:00+00:00")
        for resolution,boundary in (("week",monday),("quarter",new_year),("year",new_year)):
            r=SeriesRequest.create(["energy"],start,end,resolution=resolution,statistic="change",time_zone="America/Denver")
            self.assertEqual(r.periods,((start,boundary),(boundary,end)))


if __name__ == "__main__":
    unittest.main()
