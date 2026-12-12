"""Exercise the actual HA component/WS boundary in a disposable HA instance.

Run with the Python interpreter of a compatible installed Home Assistant.
The test uses a real config entry, HTTP and authenticated WebSocket server.
Only the existing InfluxDB script service is replaced with an external-boundary
test response. It never touches the running HA instances.
"""
from __future__ import annotations

import asyncio
from pathlib import Path
import shutil
import socket
from tempfile import TemporaryDirectory

import aiohttp
from homeassistant import bootstrap, loader
from homeassistant.auth.const import GROUP_ID_ADMIN
from homeassistant.core import HomeAssistant, SupportsResponse
from homeassistant.exceptions import Unauthorized

DOMAIN = "influxdb_history"
START = 1_797_030_000_000 // 3_600_000 * 3_600_000
HOUR = 3_600_000
ROOT = Path(__file__).resolve().parents[1]


async def run(config_dir: Path) -> None:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    shutil.copytree(
        ROOT / "custom_components" / DOMAIN,
        config_dir / "custom_components" / DOMAIN,
        ignore=shutil.ignore_patterns("__pycache__"),
    )
    hass = HomeAssistant(str(config_dir))
    loader.async_setup(hass)
    hass.config.skip_pip = True
    config = {
        "homeassistant": {"name": "Isolated InfluxDB History Test", "time_zone": "UTC"},
        "http": {"server_host": "127.0.0.1", "server_port": port},
        "websocket_api": {},
    }
    calls = []

    async def history_query(call):
        calls.append(dict(call.data))
        params = call.data["params"]
        assert call.data["max_rows"] == 500
        if "FROM ha_rollup_metric_registry" in call.data["q"]:
            if params["metric0"] == "mode":
                rows = [{
                    "metric_id":"mode","primary_status_entity":"sensor.mode",
                    "primary_entity":"mode","fallback_status_entity":"",
                    "profile":"event","enabled":True,"unit_of_measurement":"none",
                    "event_table":"ha_event_2y","rollup_15m":False,"rollup_1h":False,
                    "output_table_15m":"","output_table_1h":"",
                }]
                return {"ok": True, "status": 200, "rows": rows,
                        "row_count": len(rows), "max_rows": 500, "truncated": False}
            if params["metric0"] == "wan":
                rows = [{
                    "metric_id": "wan", "primary_status_entity": "sensor.wan",
                    "primary_entity": "wan", "fallback_status_entity": "",
                    "profile": "gauge", "source_table": "sensor__data_rate",
                    "value_field": "value", "state_class": "measurement",
                    "unit_of_measurement": "Mbit/s", "enabled": True,
                    "rollup_15m": True, "rollup_1h": True,
                    "output_table_15m": "ha_gauge_15m_1y_revision",
                    "output_table_1h": "ha_gauge_1h_2y_revision", "min_valid": 0,
                }]
                return {"ok": True, "status": 200, "rows": rows,
                        "row_count": len(rows), "max_rows": 500, "truncated": False}
            rows = [{
                "metric_id": "office", "primary_status_entity": "sensor.office",
                "fallback_status_entity": "", "profile": "gauge",
                "unit_of_measurement": "none", "enabled": True,
                "rollup_15m": True, "rollup_1h": True,
                "output_table_15m": "ha_gauge_15m_1y_revision",
                "output_table_1h": "ha_gauge_1h_2y_revision",
            }]
        elif "seed_rank" in call.data["q"]:
            rows = [
                {"metric_id":"mode","event_time_ns":(START-1000)*1_000_000,
                 "event_kind":"availability","value_text":"available","value_num":None},
                {"metric_id":"mode","event_time_ns":(START-1000)*1_000_000,
                 "event_kind":"state","value_text":"idle","value_num":None},
            ]
        elif "FROM ha_event_2y" in call.data["q"]:
            rows = [
                {"metric_id":"mode","event_time_ns":(START+1000)*1_000_000,
                 "event_kind":"state","value_text":"heat","value_num":None},
                {"metric_id":"mode","event_time_ns":(START+2000)*1_000_000,
                 "event_kind":"availability","value_text":"unavailable","value_num":None},
            ]
        elif "period_ms" in call.data["q"]:
            assert params["start0"] == START and params["end0"] == START + 2*HOUR
            rows = [{"metric_id":"office","period_ms":START,"value":31,
                     "coverage_seconds":3600,"buckets":1,"valid_buckets":1}]
        elif "FROM sensor__data_rate" in call.data["q"]:
            assert params["source0"] == "wan" and params["unit0"] == "Mbit/s"
            assert params["minimum0"] == 0
            rows = [
                {"metric_id": "wan", "bucket_start_ns": START * 1_000_000,
                 "value": 321.5, "samples": 32},
                {"metric_id": "wan", "bucket_start_ns": (START + 120_000) * 1_000_000,
                 "value": 0, "samples": 1},
            ]
        else:
            assert params["start_ms"] == START
            assert params["end_ms"] == START + 2 * HOUR
            rows = [{
                "metric_id": "office", "bucket_start_ns": START * 1_000_000,
                "value": 31.0, "quality": "partial_gap", "coverage_ratio": 0.996,
            }]
        return {"ok": True, "status": 200, "rows": rows,
                "row_count": len(rows), "max_rows": 500, "truncated": False}

    try:
        assert await bootstrap.async_from_config_dict(config, hass) is hass
        hass.services.async_register(
            "script", "influxdb_query_history", history_query,
            supports_response=SupportsResponse.ONLY,
        )
        flow = await hass.config_entries.flow.async_init(DOMAIN, context={"source": "user"})
        assert flow["type"] == "form", flow
        entry = await hass.config_entries.flow.async_configure(flow["flow_id"], {})
        assert entry["type"] == "create_entry", entry
        await hass.async_start()
        await hass.async_block_till_done()
        user = await hass.auth.async_create_user("History Test Admin", group_ids=[GROUP_ID_ADMIN])
        base = f"http://127.0.0.1:{port}"
        refresh = await hass.auth.async_create_refresh_token(user, client_id=base + "/")
        token = hass.auth.async_create_access_token(refresh)
        async with aiohttp.ClientSession() as client:
            async with client.get(base + "/influxdb_history/plotly.mjs") as static:
                assert static.status == 200, static.status
                assert "javascript" in static.headers.get("Content-Type", ""), static.headers
                assert await static.text() == (ROOT / "custom_components" / DOMAIN / "www" / "plotly.mjs").read_text()
            async with client.ws_connect(base + "/api/websocket") as ws:
                assert (await ws.receive_json())["type"] == "auth_required"
                await ws.send_json({"type": "auth", "access_token": token})
                assert (await ws.receive_json())["type"] == "auth_ok"
                request = {"id": 1, "type": DOMAIN + "/query", "metric_ids": ["office"],
                           "start_ms": START, "end_ms": START + 2 * HOUR,
                           "resolution": "1h", "statistic": "max", "allow_partial": True}
                await ws.send_json(request)
                reply = await ws.receive_json()
                assert reply["success"], reply
                series = reply["result"]["series"]["office"]
                assert series["points"] == [[START, 31.0], [START + HOUR, None]], series
                assert series["quality"] == ["partial_gap", "missing"], series
                assert series["coverage"] == [0.996, None], series
                assert len(calls) == 2, calls
                await ws.send_json({**request, "id": 2})
                second = await ws.receive_json()
                assert second["success"] and second["result"] == reply["result"], second
                assert len(calls) == 3, calls
                await ws.send_json({**request, "id": 3, "metric_ids": ["bad;sql"]})
                denied = await ws.receive_json()
                assert not denied["success"] and denied["error"]["code"] == "invalid_format", denied
                assert len(calls) == 3, calls
                await ws.send_json({
                    **request, "id": 4, "metric_ids": ["wan"],
                    "end_ms": START + 180_000, "resolution": "1m",
                    "allow_partial": False,
                })
                raw_reply = await ws.receive_json()
                assert raw_reply["success"], raw_reply
                raw = raw_reply["result"]["series"]["wan"]
                assert raw["points"] == [[START, 321.5], [START + 60_000, None], [START + 120_000, 0]], raw
                assert raw["coverage"] == [None, None, None], raw
                assert raw["quality"] == ["observed_peak", "missing", "observed_peak"], raw
                assert len(calls) == 5, calls
                aggregate = {
                    "metric_ids":["office"],"start_ms":START,"end_ms":START+2*HOUR,
                    "resolution":"range","statistic":"max","allow_partial":True,
                    "time_zone":"America/Denver",
                }
                await ws.send_json({"id":5,"type":"call_service","domain":DOMAIN,
                    "service":"query","service_data":aggregate,"return_response":True})
                service_reply=await ws.receive_json()
                assert service_reply["success"],service_reply
                returned=service_reply["result"]["response"]["series"]["office"]
                assert returned["points"]==[[START,31]] and returned["coverage"]==[0.5],returned
                assert returned["period_ends_ms"]==[START+2*HOUR],returned
                await ws.send_json({"id":6,"type":DOMAIN+"/query",**aggregate})
                calendar_reply=await ws.receive_json()
                assert calendar_reply["success"] and calendar_reply["result"]["series"]["office"]==returned,calendar_reply
                await ws.send_json({"id":7,"type":DOMAIN+"/query","metric_ids":["mode"],
                    "start_ms":START,"end_ms":START+2*HOUR,"resolution":"events","statistic":"state"})
                event_reply=await ws.receive_json()
                assert event_reply["success"],event_reply
                assert event_reply["result"]["series"]["mode"]["points"]==[
                    [START,"idle"],[START+1000,"heat"],[START+2000,None]],event_reply
                count=len(calls)
                try:
                    await hass.services.async_call(DOMAIN,"query",aggregate,blocking=True,return_response=True)
                except Unauthorized:
                    pass
                else:
                    raise AssertionError("A service call without an authenticated HA user was allowed")
                assert len(calls)==count
        print("Real HA config flow, entry setup, served JavaScript, authenticated WebSocket, result and cache: PASS")
    finally:
        await hass.async_stop(force=True)


if __name__ == "__main__":
    with TemporaryDirectory(prefix="influxdb-history-runtime-") as config:
        asyncio.run(run(Path(config)))
