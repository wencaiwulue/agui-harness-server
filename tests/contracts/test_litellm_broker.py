import json
import os
from datetime import datetime, timedelta, timezone

import respx
from httpx import Response


@respx.mock
async def test_issue_and_revoke_use_scoped_virtual_key(broker):
    # Disable proxy for this test
    original_proxies = {k: os.environ.pop(k, None) for k in ['http_proxy', 'https_proxy', 'all_proxy']}
    try:
        respx.post("http://litellm:4000/key/generate").mock(return_value=Response(200, json={
            "key": "sk-limited",
            "key_name": "sk-...masked",
            "key_alias": "ah-run-1",
            "expires": None,
        }))
        respx.post("http://litellm:4000/key/delete").mock(return_value=Response(200, json={"deleted": True}))
        from tests.factories import credential_scope
        lease = await broker.issue(credential_scope())
        assert lease.token == "sk-limited"
        assert lease.provider_ref == "ah-run-1"
        assert lease.expires_at > datetime.now(timezone.utc)
        request_body = json.loads(respx.calls[0].request.content)
        assert request_body["key_alias"] == "ah-run-1"
        assert request_body["duration"] == "15m"
        assert "key_name" not in request_body
        await broker.revoke(lease)
        delete_body = respx.calls[1].request.content
        assert b"sk-limited" not in delete_body
        assert b"ah-run-1" in delete_body
    finally:
        # Restore original proxy settings
        for k, v in original_proxies.items():
            if v is not None:
                os.environ[k] = v
