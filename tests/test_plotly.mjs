import assert from "node:assert/strict";
import { plotlySeries } from "../custom_components/influxdb_history/www/plotly.mjs";

const start = 1797030000000;
const end = start + 3600000;
let calls = [];
const hass = {callWS: async (message) => {
  calls.push(message);
  return {series: {
    office: {points: [[start, 31], [end, null]], resolution: "1h", quality: ["partial_gap", "missing"], coverage: [0.996, null]},
    basement: {points: [[start, 15]], resolution: "1h", quality: ["primary"], coverage: [1]},
  }};
}};
const vars = {};
const get = (name) => name === "visible_range" ? [start, end] : undefined;
const opts = {metricIds: ["office", "basement"], resolution: "1h", statistic: "max"};
const result = await plotlySeries({hass, vars, get}, "office", opts);
assert.deepEqual(result.xs.map(Number), [start, end]);
assert.deepEqual(result.ys, [31, null]);
assert.deepEqual(result.states, []);
assert.deepEqual(result.statistics, []);
assert.deepEqual(result.meta.influxdb_history_hover, [" (99.6% coverage)", ""]);
const second = await plotlySeries({hass, vars, get}, "basement", opts);
assert.deepEqual(second.ys, [15]);
assert.equal(calls.length, 1);
assert.deepEqual(calls[0], {type: "influxdb_history/query", metric_ids: ["office", "basement"], start_ms: start, end_ms: end, resolution: "1h", statistic: "max", max_points: 500});
await assert.rejects(plotlySeries({hass, vars: {}, get}, "missing", opts), /metric/);
await assert.rejects(plotlySeries({hass, vars: {}, get: () => undefined}, "office", opts), /range/);
await assert.rejects(plotlySeries({hass: {callWS: async () => ({series: {office: {points: [[start, 31]], quality: [], coverage: []}}})}, vars: {}, get}, "office", opts), /coverage/);
console.log("Plotly adapter contract passed");
const peakHass = {callWS: async (message) => {
  assert.equal(message.resolution, "1m");
  assert.equal(message.statistic, "max");
  assert.equal(message.max_points, 1500);
  assert.equal(message.allow_partial, undefined);
  return {series: {wan: {points: [[start, 321.5], [start+60000, null], [start+120000, 0]],
    resolution: "1m", quality: ["observed_peak", "missing", "observed_peak"],
    coverage: [null, null, null], unit: "Mbit/s"}}};
}};
const peak = await plotlySeries({hass: peakHass, vars: {}, get}, "wan",
  {resolution:"1m", statistic:"max", maxPoints:1500});
assert.deepEqual(peak.ys, [321.5, null, 0]);
assert.deepEqual(peak.meta.influxdb_history_hover, ["", "", ""]);
assert.equal(peak.meta.unit_of_measurement, "Mbit/s");
console.log("One-minute observed peak adapter contract passed");
