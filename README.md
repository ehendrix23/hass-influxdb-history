# InfluxDB Historical Data

A Home Assistant custom integration providing authenticated historical-series queries over an existing InfluxDB 3 historical reader. Includes a reusable Plotly Graph Card v4 adapter.

## Requirements

- Home Assistant 2026.11.3 or later (initial runtime validation: 2026.11.3).
- An existing read-only `script.influxdb_query_history` service, accepting `q`, `params`, and `max_rows` and returning `ok`, `rows`, `row_count`, and `truncated`.
- An InfluxDB database containing the revision-aware `ha_rollup_metric_registry` and the registered raw, rollup or event tables required by the requested metrics. This integration consumes that existing schema; it is not a standalone installer for InfluxDB or its rollup infrastructure.
- Plotly Graph Card v4 or later for the optional frontend adapter.

The reader service must enforce read-only database permissions. Keep credentials in the server-side reader, not dashboard code. This integration does not write to InfluxDB or modify Recorder settings.

## Installation

Add `https://github.com/ehendrix23/hass-influxdb-history` as a custom Marketplace (HACS) repository, category **Integration**, then download the tagged release. Restart Home Assistant and add **InfluxDB Historical Data** in Settings > Devices & services > Add integration. No credentials are requested by the configuration flow.

## API

The authenticated WebSocket command `influxdb_history/query` and response-capable HA action `influxdb_history.query` accept:

| Field | Meaning |
|---|---|
| metric_ids | 1–32 distinct registered metric IDs |
| start_ms / end_ms | UTC epoch milliseconds, half-open range |
| resolution | auto, 1s, 5s, 10s, 30s, 1m, 5m, 15m, 1h, day, week, month, quarter, year, range, events |
| statistic | mean, min, max, last; change, start_value, end_value; active_seconds, inactive_seconds, transition_count; state |
| source | auto (default), samples, or rollup |
| fill | none (default) or hold for supported raw gauges |
| time_zone | IANA time zone for calendar periods; defaults to UTC |
| max_points | Per-series budget, default 500, maximum 3000 |
| allow_partial | Optional; defaults to false. Permit observed partial gauge values, retaining coverage metadata |

The response contains a series per metric with points, resolution, statistic, unit, coverage, and quality; calendar results also contain `period_ends_ms`. Missing buckets are null. Metric definitions and entity read permissions are rechecked before serving cached data. Queries select the latest revision before quality filtering, batch compatible series and stay within the existing 500-row transport cap, a 3,000-point per-series budget and a 12,000-point combined budget. Calendar requests also have a base-bucket scan budget. SQL is constructed server-side; the browser cannot provide SQL through this API. The HA action requires an active authenticated user context and returns the same query response; unattended calls without a user context are rejected.

### Numeric sample queries

For high-frequency measurements such as network throughput, explicitly request `resolution: "1m"`, `statistic: "max"`, `max_points: 1500` for a 24-hour chart. This reads the actual raw measurements in InfluxDB, not a 15-minute or hourly rollup. It returns the maximum valid recorded sample per completed UTC minute wholly inside the requested range; raw samples themselves remain intact in InfluxDB. Empty minutes are null and zeros are valid observations. It does not estimate duration coverage or fill missing samples: quality is `observed_peak` and coverage is null. The chart should label these values as observed peaks, not instantaneous values or averages.

For other observed statistics, request `source: "samples"` explicitly, with a fixed resolution from one second to one hour (or budget-based `auto`). Gauges support min, max, sample mean and last; registered total/total-increasing counters support max and last snapshots, not consumption sums. Sample mean weights observations, unlike the duration-weighted gauge rollup mean. Bins contain only completed intervals within the range.

The source must be a registered single-source numeric sensor with matching raw identity, state class, unit (including supported unitless sensors), validated sensor table and numeric value field. Queries bind entity IDs, units, time ranges and configured physical bounds. `fill: "hold"` is available for gauge min/max/last: the last actual valid state (not the previous peak) can be carried into an empty bin until an invalid availability transition clears it. Held values are labelled `held_state`. Without fill, empty bins remain null. Samples do not claim duration coverage and reject `allow_partial: true`. The existing one-minute max and automatic rollup defaults remain compatible.

### Rollups, calendar periods and totals

Use `source: "rollup"` or the default source for revision-aware 15-minute and hourly gauges, reset-aware counter changes, and binary active/inactive durations or transition counts. Calendar resolutions day, week (Monday start), month, quarter and year use the requested local time zone, including daylight-saving changes. `range` returns one aggregate for the requested interval. The requested boundaries must align to 15 minutes; the provider uses hourly base buckets when possible and 15-minute buckets otherwise. There is no prorating. Counter change and binary duration totals require complete coverage; only gauges may opt into partial coverage. Gauge mean is duration weighted.

Example authenticated HA action, useful from a table-building script:

```yaml
action: influxdb_history.query
data:
  metric_ids: [example_energy_counter]
  start_ms: 1767225600000
  end_ms: 1769904000000
  resolution: day
  statistic: change
  time_zone: UTC
response_variable: history
```

### State timelines

Request `resolution: "events"`, `statistic: "state"` for registered event, event-field or binary-state metrics. The provider reads the canonical event and availability lanes, seeds the state before the requested window, and returns timestamped categorical labels with null gaps for unavailable states. It uses bounded logical-key pagination and rejects requests exceeding the point budget rather than silently dropping transitions. Use a step-shaped Plotly trace and do not connect gaps.

## Plotly adapter example

```yaml
type: custom:plotly-graph
hours_to_show: 24
refresh_interval: 60
visible_range: "$fn () => { const end = Math.floor(Date.now()/3600000)*3600000; return [end-24*3600000, end]; }"
entities:
  - entity: ""
    name: Example gauge
    filters:
      - fn: |
          async (context) => {
            const { plotlySeries } = await import("/influxdb_history/plotly.mjs?v=0.3.0");
            return plotlySeries(context, "example_gauge", {
              resolution: "1h", statistic: "max", allowPartial: true
            });
          }
    customdata: "$fn ({ meta }) => meta.influxdb_history_hover || []"
    hovertemplate: "%{y}%{customdata}<extra></extra>"
    connectgaps: false
```

Replace the example metric ID with a registered gauge. Multiple traces can share an identical `metricIds` array to batch requests. The adapter accepts `source`, `fill`, `timeZone`, `resolution`, `statistic`, `maxPoints` and `allowPartial` options. Calendar charts default to HA's time zone. The adapter returns Plotly X/Y values (including categorical states) and quality/coverage hover information.

## Limitations

Numeric samples are bounded aggregates or snapshots, not an unbounded raw-row export. State timelines require the existing canonical event capture schema. Retention, onboarding, tariff calculations, device mappings, unit conversions, table presentation and Recorder exclusions remain installation-specific. Native HA Energy and History consumers are not redirected automatically. Data absent from the database cannot be reconstructed by this reader. Production dashboard rendering and source-specific migration equivalence must be verified in the target installation.

## Tests

From the repository root:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests -p 'test_*.py'
node tests/test_plotly.mjs
PYTHONDONTWRITEBYTECODE=1 /path/to/HA/venv/bin/python tests/runtime_check.py
```

The last test starts and cleans up a disposable Home Assistant instance and tests the real config flow, HTTP static resource, authenticated WebSocket endpoint and response-capable HA action with a simulated external historical reader.
