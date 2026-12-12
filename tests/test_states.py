"""Canonical state/availability timeline and binary duration contracts."""
import unittest

from custom_components.influxdb_history.provider import HistoryError, HistoryProvider, SeriesRequest

START = 1_797_030_000_000 // 3_600_000 * 3_600_000
HOUR = 3_600_000


def definition(profile="event", **extra):
    binary = profile == "binary_state"
    return {
        "metric_id": "mode", "primary_status_entity": "sensor.mode",
        "primary_entity": "mode", "fallback_status_entity": "",
        "enabled": True, "profile": profile, "unit_of_measurement": "none",
        "event_table": "ha_event_2y",
        "rollup_15m": binary, "rollup_1h": binary,
        "output_table_15m": "ha_binary_state_15m_1y_revision" if binary else "",
        "output_table_1h": "ha_binary_state_1h_2y_revision" if binary else "",
        **extra,
    }


def event(offset, kind, value):
    return {
        "metric_id": "mode",
        "event_time_ns": (START + offset) * 1_000_000,
        "event_kind": kind,
        "value_text": value if isinstance(value, str) else None,
        "value_num": None if isinstance(value, str) else value,
    }


class StateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.metric = definition()
        self.calls = []
        self.seed = [
            event(-2000, "state", "idle"),
            event(-2000, "availability", "available"),
        ]
        self.events = [
            event(1000, "state", "heat"),
            event(2000, "availability", "unavailable"),
            event(3000, "availability", "available"),
            event(3000, "state", "cool"),
            event(4000, "state", "unknown"),
        ]

        async def query(sql, params):
            self.calls.append((sql, params))
            if "FROM ha_rollup_metric_registry" in sql:
                return [self.metric]
            if "seed_rank" in sql:
                return self.seed
            return self.events

        self.provider = HistoryProvider(query)
        self.addCleanup(self.provider.clear)

    def request(self, **options):
        args = {"resolution": "events", "statistic": "state"}
        args.update(options)
        return SeriesRequest.create(["mode"], START, START+HOUR, **args)

    async def test_state_timeline_seed_transitions_and_availability(self):
        # The production HA reader preserves the selected SQL page but can
        # return the rows in a different order.
        self.events = [self.events[i] for i in (1, 3, 0, 2, 4)]
        s=(await self.provider.get(self.request(),lambda _:True))["series"]["mode"]
        self.assertEqual(s["points"],[[START,"idle"],[START+1000,"heat"],
                        [START+2000,None],[START+3000,"cool"],[START+4000,None]])
        self.assertEqual(s["quality"],["state_snapshot","state_transition",
                         "unavailable","state_transition","unavailable"])
        self.assertTrue(all(c is None for c in s["coverage"]))
        self.assertIn("PARTITION BY metric_id,event_kind,event_time_ns",self.calls[-1][0])
        self.assertIn("ORDER BY time DESC",self.calls[-1][0])
        self.assertIn("ha_event_2y",self.calls[-1][0])
        self.assertNotIn("'mode'",self.calls[-1][0])

    async def test_missing_anchor_and_available_without_change(self):
        self.seed=[event(-2000,"state","idle"),event(-1000,"availability","unknown")]
        self.events=[event(1000,"availability","available")]
        s=(await self.provider.get(self.request(),lambda _:True))["series"]["mode"]
        self.assertEqual(s["points"],[[START,None],[START+1000,"idle"]])
        self.assertEqual(s["quality"],["unavailable","state_transition"])

    async def test_event_field_numeric_value_and_unknown_availability(self):
        self.metric=definition("event_field")
        self.seed=[]
        self.events=[event(1000,"attribute",3.5),
                     event(1000,"availability","available"),
                     event(2000,"attribute",4.5)]
        s=(await self.provider.get(self.request(),lambda _:True))["series"]["mode"]
        self.assertEqual(s["points"],[[START,None],[START+1000,"3.5"],[START+2000,"4.5"]])

    async def test_state_source_denied_or_invalid_table(self):
        with self.assertRaisesRegex(HistoryError,"permission"):
            await self.provider.get(self.request(),lambda _:False)
        self.assertEqual(len(self.calls),1)
        self.metric=definition(event_table="private_table")
        with self.assertRaisesRegex(HistoryError,"event table"):
            await self.provider.get(self.request(),lambda _:True)
        self.assertEqual(len(self.calls),2)

    async def test_duplicate_rows_and_point_budget_rejected(self):
        self.events=[event(1000,"state","heat"),event(1000,"state","cool")]
        with self.assertRaisesRegex(HistoryError,"duplicate"):
            await self.provider.get(self.request(),lambda _:True)
        self.events=[event(1000,"state","heat"),event(2000,"state","cool")]
        with self.assertRaisesRegex(HistoryError,"point budget"):
            await self.provider.get(self.request(max_points=2),lambda _:True)

    async def test_binary_durations_use_canonical_rollups(self):
        self.metric=definition("binary_state")
        self.events=[{"metric_id":"mode","period_ms":START,"value":1900,
                      "coverage_seconds":3600,"buckets":1,"valid_buckets":1}]
        r=SeriesRequest.create(["mode"],START,START+HOUR,resolution="range",
                               statistic="active_seconds")
        s=(await self.provider.get(r,lambda _:True))["series"]["mode"]
        self.assertEqual(s["points"],[[START,1900]])
        self.assertEqual(s["unit"],"s")
        self.assertIn("ha_binary_state_1h_2y_revision",self.calls[-1][0])
        self.assertIn("SUM(valid_value)",self.calls[-1][0])


if __name__ == "__main__":
    unittest.main()
