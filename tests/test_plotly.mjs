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
const range = {get: name => name === "visible_range" ? [start,end] : undefined, vars:{}};
const calendar = await plotlySeries({...range,hass:{
  config:{time_zone:"America/Denver"},
  callWS:async m=>{
    assert.equal(m.resolution,"month");
    assert.equal(m.time_zone,"America/Denver");
    assert.equal(m.statistic,"change");
    return {series:{energy:{points:[[start,12.5]],resolution:"month",quality:["aggregate_complete"],coverage:[1],unit:"kWh"}}};
  }
}},"energy",{resolution:"month",statistic:"change"});
assert.deepEqual(calendar.ys,[12.5]);
const hold = await plotlySeries({...range,vars:{},hass:{callWS:async m=>{
  assert.equal(m.source,"samples");assert.equal(m.fill,"hold");
  return {series:{power:{points:[[start,3],[start+60000,3]],resolution:"1m",quality:["observed_peak","held_state"],coverage:[null,null],unit:"kW"}}};
}}},"power",{resolution:"1m",statistic:"max",source:"samples",fill:"hold"});
assert.deepEqual(hold.meta.influxdb_history_hover,[""," (held value)"]);
const states = await plotlySeries({...range,vars:{},hass:{callWS:async m=>{
  assert.equal(m.resolution,"events");assert.equal(m.statistic,"state");
  return {series:{mode:{points:[[start,"idle"],[start+1000,"heat"],[start+2000,null]],resolution:"events",
    quality:["state_snapshot","state_transition","unavailable"],coverage:[null,null,null]}}};
}}},"mode",{resolution:"events",statistic:"state"});
assert.deepEqual(states.ys,["idle","heat",null]);
console.log("Calendar, held-state and categorical adapter contracts passed");
