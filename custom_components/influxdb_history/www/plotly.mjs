/** Plotly v4 async-filter adapter. All SQL and credentials stay in HA. */
const BATCH = Symbol.for("influxdb_history.plotly_batch");

function validatedRange(get) {
  const range = get?.("visible_range");
  if (!Array.isArray(range) || range.length !== 2) {
    throw new Error("InfluxDB History requires a resolved Plotly visible range");
  }
  const [start, end] = range.map((value) => typeof value === "string" ? Date.parse(value) : Number(value));
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start >= end) {
    throw new Error("Invalid InfluxDB History chart range");
  }
  return [start, end];
}

/**
 * Reuse the same request for all traces participating in one Plotly update.
 * The backend also shares results across cards/connections after authorization.
 */
export async function plotlySeries({hass, vars, get}, metricId, options = {}) {
  const metricIds = options.metricIds ?? [metricId];
  if (!Array.isArray(metricIds) || !metricIds.includes(metricId)) {
    throw new Error("Requested metric is not in the chart batch");
  }
  const [start, end] = validatedRange(get);
  const resolution = options.resolution ?? "auto";
  const calendar = ["day", "week", "month", "quarter", "year", "range"].includes(resolution);
  const message = {
    type: "influxdb_history/query",
    metric_ids: metricIds,
    start_ms: start,
    end_ms: end,
    resolution,
    statistic: options.statistic ?? "mean",
    max_points: options.maxPoints ?? 500,
    ...(options.allowPartial === true ? {allow_partial: true} : {}),
    ...(options.source !== undefined ? {source: options.source} : {}),
    ...(options.fill !== undefined ? {fill: options.fill} : {}),
    ...(calendar || options.timeZone !== undefined
      ? {time_zone: options.timeZone ?? hass.config?.time_zone ?? "UTC"} : {}),
  };
  const key = JSON.stringify(message);
  const batches = vars ? (vars[BATCH] ??= new Map()) : new Map();
  let promise = batches.get(key);
  if (!promise) {
    promise = Promise.resolve().then(() => hass.callWS(message));
    batches.set(key, promise);
    promise.catch(() => batches.delete(key));
  }
  const response = await promise;
  const series = response?.series?.[metricId];
  if (!series || !Array.isArray(series.points)) {
    throw new Error("InfluxDB History did not return the requested metric");
  }
  if (!Array.isArray(series.quality) || !Array.isArray(series.coverage) ||
      series.quality.length !== series.points.length || series.coverage.length !== series.points.length) {
    throw new Error("InfluxDB History returned incomplete coverage metadata");
  }
  const xs = [];
  const ys = [];
  const categorical = series.resolution === "events";
  for (const point of series.points) {
    if (!Array.isArray(point) || point.length !== 2 || !Number.isSafeInteger(point[0]) ||
        (point[1] !== null && (categorical ? typeof point[1] !== "string" : !Number.isFinite(point[1])))) {
      throw new Error("InfluxDB History returned an invalid point");
    }
    xs.push(new Date(point[0]));
    ys.push(point[1]);
  }
  const hover = series.coverage.map((ratio, index) => {
    if (ratio !== null && (!Number.isFinite(ratio) || ratio < 0 || ratio > 1.000000001)) {
      throw new Error("InfluxDB History returned invalid coverage");
    }
    if (series.quality[index] === "held_state" && ys[index] !== null) return " (held value)";
    return ys[index] !== null && ratio !== null && ratio < 0.999999999
      ? " (" + (100 * ratio).toFixed(1) + "% coverage)" : "";
  });
  return {xs, ys, states: [], statistics: [], meta: {
    unit_of_measurement: series.unit ?? "",
    influxdb_history_hover: hover,
  }};
}
