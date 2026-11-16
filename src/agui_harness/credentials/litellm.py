from __future__ import annotations
from datetime import datetime, timedelta, timezone
import httpx
from agui_harness.domain import CredentialLease
from agui_harness.errors import HarnessError


class LiteLLMCredentialBroker:
    def __init__(self, base_url: str, master_key: str):
        self.base_url = base_url.rstrip("/")
        self.master_key = master_key

    async def issue(self, scope: dict) -> CredentialLease:
        payload = {**scope, "key_alias": scope["key_name"], "duration": scope.get("duration", "15m")}
        payload.pop("key_name")
        async with httpx.AsyncClient(timeout=10, trust_env=False) as client:
            response = await client.post(
                f"{self.base_url}/key/generate",
                json=payload,
                headers={"Authorization": f"Bearer {self.master_key}"}
            )
        if response.status_code != 200:
            raise HarnessError("CREDENTIAL_ERROR", "failed to issue model credential", 503)
        data = response.json()
        provider_ref = data.get("key_alias") or data.get("token_id")
        if not provider_ref:
            raise HarnessError("CREDENTIAL_ERROR", "credential response lacks a revocation reference", 503)
        expires = data.get("expires")
        expires_at = (
            datetime.fromisoformat(expires.replace("Z", "+00:00"))
            if expires
            else datetime.now(timezone.utc) + timedelta(minutes=15)
        )
        return CredentialLease(
            provider_ref,
            self.base_url,
            data["key"],
            expires_at,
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
