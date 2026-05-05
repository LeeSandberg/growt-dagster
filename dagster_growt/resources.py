"""Growt API resource for Dagster."""
from dagster import ConfigurableResource
from growt_client import GrowtClient


class GrowtResource(ConfigurableResource):
    """Dagster resource wrapping the Growt Transfer Oracle API."""

    api_url: str
    api_key: str

    def get_client(self) -> GrowtClient:
        return GrowtClient(api_url=self.api_url, api_key=self.api_key)
