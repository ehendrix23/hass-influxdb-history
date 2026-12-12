"""Configure the single, credential-free historical data service."""
import voluptuous as vol

from homeassistant import config_entries

from .const import DOMAIN


class InfluxDBHistoryConfigFlow(config_entries.ConfigFlow, domain=DOMAIN):
    """Use the installation's existing historical reader."""

    VERSION = 1

    async def async_step_user(self, user_input=None):
        """Confirm installation; database credentials stay in the reader."""
        await self.async_set_unique_id(DOMAIN)
        self._abort_if_unique_id_configured()
        if user_input is not None:
            return self.async_create_entry(title="InfluxDB Historical Data", data={})
        return self.async_show_form(step_id="user", data_schema=vol.Schema({}))
