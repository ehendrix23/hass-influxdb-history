"""Authenticated historical-series access over the existing HA read transport."""
from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING

from .const import DOMAIN, QUERY_SCRIPT, STATIC_URL
from .provider import HistoryError, HistoryProvider

if TYPE_CHECKING:
    from homeassistant.config_entries import ConfigEntry
    from homeassistant.core import HomeAssistant


async def async_setup(hass: HomeAssistant, config: dict) -> bool:
    """Register the WebSocket API and a static, credential-free JS adapter."""
    from homeassistant.components.http import StaticPathConfig

    from .services import register_services
    from .websocket import register_commands

    await hass.http.async_register_static_paths(
        [StaticPathConfig(STATIC_URL, str(Path(__file__).parent / "www"), False)]
    )
    register_commands(hass)
    register_services(hass)
    return True


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Create a shared query/cache owner for the single configured instance."""
    async def query(sql: str, params: dict[str, str | int | float]) -> list[dict]:
        if not hass.services.has_service("script", QUERY_SCRIPT):
            raise HistoryError("The InfluxDB historical reader service is unavailable")
        response = await hass.services.async_call(
            "script",
            QUERY_SCRIPT,
            {"q": sql, "params": params, "max_rows": 500},
            blocking=True,
            return_response=True,
        )
        if not isinstance(response, dict) or response.get("ok") is not True:
            raise HistoryError("InfluxDB historical query failed")
        if response.get("truncated") is not False:
            raise HistoryError("InfluxDB returned a truncated or incomplete response")
        rows = response.get("rows")
        if (
            not isinstance(rows, list)
            or len(rows) > 500
            or response.get("row_count") != len(rows)
            or any(not isinstance(row, dict) for row in rows)
        ):
            raise HistoryError("InfluxDB returned malformed historical rows")
        return rows

    hass.data[DOMAIN] = HistoryProvider(query)
    return True


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Disable querying until the integration is configured again."""
    provider = hass.data.pop(DOMAIN, None)
    if provider is not None:
        provider.clear()
    return True
