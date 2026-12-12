# InfluxDB Historical Data

A Home Assistant custom integration providing authenticated historical-series queries over an existing InfluxDB 3 historical reader. Includes a reusable Plotly Graph Card v4 adapter.

## Requirements

- Home Assistant 2026.11.3 or later (initial runtime validation: 2026.11.3).
- An existing read-only `script.influxdb_query_history` service, accepting `q`, `params`, and `max_rows` and returning `ok`, `rows`, `row_count`, and `truncated`.
- An InfluxDB database containing the revision-aware `ha_rollup_metric_registry` and registered gauge/counter rollup tables. This integration consumes that existing schema; it is not a standalone installer for InfluxDB or its rollup infrastructure.
- Plotly Graph Card v4 or later for the optional frontend adapter.

The reader service must enforce read-only database permissions. Keep credentials in the server-side reader, not dashboard code. This integration does not write to InfluxDB or modify Recorder settings.

## Installation

Add `https://github.com/ehendrix23/hass-influxdb-history` as a custom Marketplace (HACS) repository, category **Integration**, then download the tagged release. Restart Home Assistant and add **InfluxDB Historical Data** in Settings > Devices & services > Add integration. No credentials are requested by the configuration flow.

## API

The authenticated WebSocket command `influxdb_history/query` takes:

| Field | Meaning |
|---|---|
| metric_ids | 1–12 distinct registered metric IDs |
| start_ms / end_ms | UTC epoch milliseconds, half-open range |
| resolution | auto, 1m, 15m, or 1h |
| statistic | mean, min, max, last for gauges; change, start_value, end_value for counters |
| max_points | Per-series budget, default 500, maximum 3000 |
| allow_partial | Optional; defaults to false. Permit observed partial gauge values, retaining coverage metadata |

The response contains a series per metric with points, resolution, statistic, unit, coverage, and quality. Missing buckets are null. Metric definitions and entity read permissions are rechecked before serving cached data. Queries select the latest revision before quality filtering, batch compatible series and stay within the existing 500-row transport cap. SQL is constructed server-side; the browser cannot provide SQL through this API.

### One-minute observed peaks (0.2.0)

For high-frequency measurements such as network throughput, explicitly request `resolution: "1m"`, `statistic: "max"`, `max_points: 1500` for a 24-hour chart. This reads the actual raw measurements in InfluxDB, not a 15-minute or hourly rollup. It returns the maximum valid recorded sample per completed UTC minute wholly inside the requested range; raw samples themselves remain intact in InfluxDB. Empty minutes are null and zeros are valid observations. It does not estimate duration coverage or fill missing samples: quality is `observed_peak` and coverage is null. The chart should label these values as observed peaks, not instantaneous values or averages.

The source must be a registered single-source sensor measurement gauge with a matching raw entity identity, explicit unit, validated sensor table and numeric value field. Queries bind entity IDs, units, time ranges and configured physical bounds. The 500-row query cap and entity read checks remain in effect. This mode deliberately does not accept `allow_partial: true`, because it is not a duration-weighted rollup. The existing `auto` resolution selection and revision-aware 15-minute/hourly behavior are unchanged.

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
            const { plotlySeries } = await import("/influxdb_history/plotly.mjs?v=0.2.0");
            return plotlySeries(context, "example_gauge", {
              resolution: "1h", statistic: "max", allowPartial: true
            });
          }
    customdata: "$fn ({ meta }) => meta.influxdb_history_hover || []"
    hovertemplate: "%{y}%{customdata}<extra></extra>"
    connectgaps: false
```

Replace the example metric ID with a registered gauge. Multiple traces can share an identical `metricIds` array to batch requests. The adapter returns Plotly X/Y values and partial-coverage hover information.

## Limitations

Exact raw state/event timelines, daily/monthly/calendar rollups and tariff-specific calculations are not implemented. The one-minute mode is a peak-preserving numeric aggregation, not an exact raw timeline. The backend and adapter have focused tests; production dashboard rendering must be verified in the target HA installation.

## Tests

From the repository root:

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s tests -p 'test_*.py'
node tests/test_plotly.mjs
PYTHONDONTWRITEBYTECODE=1 /path/to/HA/venv/bin/python tests/runtime_check.py
```

The last test starts and cleans up a disposable Home Assistant instance and tests the real config flow, HTTP static resource and authenticated WebSocket endpoint with a simulated external historical reader.
