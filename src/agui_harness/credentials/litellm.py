from __future__ import annotations
from datetime import datetime
import httpx
from agui_harness.domain import CredentialLease
from agui_harness.errors import HarnessError


class LiteLLMCredentialBroker:
    def __init__(self, base_url: str, master_key: str):
        self.base_url = base_url.rstrip("/")
        self.master_key = master_key

    async def issue(self, scope: dict) -> CredentialLease:
        async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
            response = await client.post(
                f"{self.base_url}/key/generate",
                json=scope,
                headers={"Authorization": f"Bearer {self.master_key}"}
            )
        if response.status_code != 200:
            raise HarnessError("CREDENTIAL_ERROR", "failed to issue model credential", 503)
        data = response.json()
        return CredentialLease(
            data["key_name"],
            self.base_url,
            data["key"],
            datetime.fromisoformat(data["expires"].replace("Z", "+00:00"))
        )

    async def revoke(self, lease: CredentialLease) -> None:
        async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
            response = await client.post(
                f"{self.base_url}/key/delete",
                json={"key_aliases": [lease.provider_ref]},
                headers={"Authorization": f"Bearer {self.master_key}"}
            )
        if response.status_code != 200:
            raise HarnessError("CREDENTIAL_ERROR", "failed to revoke model credential", 503)
