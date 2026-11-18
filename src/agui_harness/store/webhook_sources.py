"""Webhook source configuration and token verification."""
import hashlib
import hmac
from dataclasses import dataclass


def token_hash(token: str) -> str:
    """Compute SHA-256 hash of a token for storage."""
    return hashlib.sha256(token.encode()).hexdigest()


def token_matches(token: str, expected_hash: str) -> bool:
    """Verify a token against its expected hash using constant-time comparison."""
    return hmac.compare_digest(token_hash(token), expected_hash)


@dataclass(frozen=True)
class WebhookSource:
    """Configuration for a webhook source."""
    token_hash: str
    user_id: str
    thread_id: str
