"""Secret resolution from env vars and optional Azure Key Vault."""

from __future__ import annotations

import os
import re
from functools import lru_cache
from typing import Any, Dict, Optional

from src.common.logging_utils import get_logger

logger = get_logger(__name__)

# Matches ${ENV_VAR} or ${ENV_VAR:default} where default has no unescaped }
_ENV_PATTERN = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::([^}]*))?\}")
# Matches @kv:secret-name
_KV_PATTERN = re.compile(r"^@kv:([A-Za-z0-9\-_/]+)$")


@lru_cache(maxsize=1)
def _key_vault_client(vault_url: str):
    from azure.identity import DefaultAzureCredential
    from azure.keyvault.secrets import SecretClient

    credential = DefaultAzureCredential()
    return SecretClient(vault_url=vault_url, credential=credential)


def resolve_env_placeholders(value: str, *, max_passes: int = 5) -> str:
    """
    Replace ${VAR} / ${VAR:default} with environment values.

    Runs multiple passes so a default that itself is ${OTHER} can resolve, e.g.
    ${TARGET_HOST:${SOURCE_HOST}} after SOURCE_HOST is set in the environment.
    Nested forms only work when the *default* side is a full ${...} placeholder
    written as a flat default that gets resolved on a later pass — prefer setting
    both env vars explicitly for clarity.
    """

    def _repl(match: re.Match) -> str:
        var = match.group(1)
        default = match.group(2)
        env_val = os.getenv(var)
        if env_val is not None and env_val != "":
            return env_val
        if default is not None:
            return default
        raise KeyError(f"Environment variable '{var}' is not set and has no default")

    text = value
    for _ in range(max_passes):
        new_text = _ENV_PATTERN.sub(_repl, text)
        if new_text == text:
            break
        text = new_text
    return text


def resolve_secret(
    value: Any,
    *,
    key_vault_url: Optional[str] = None,
) -> Any:
    """
    Resolve a config value that may be:
      - a plain string
      - ${ENV_VAR} / ${ENV_VAR:default}
      - @kv:secret-name  (Azure Key Vault)
    """
    if not isinstance(value, str):
        return value

    text = resolve_env_placeholders(value).strip()
    kv_match = _KV_PATTERN.match(text)
    if kv_match:
        if not key_vault_url:
            raise ValueError(
                f"Key Vault secret '{kv_match.group(1)}' referenced but key_vault.url is not set"
            )
        secret_name = kv_match.group(1)
        logger.debug("Fetching Key Vault secret: %s", secret_name)
        client = _key_vault_client(key_vault_url)
        return client.get_secret(secret_name).value

    return text


def resolve_mapping(
    data: Dict[str, Any],
    *,
    key_vault_url: Optional[str] = None,
) -> Dict[str, Any]:
    """Deep-resolve secrets/placeholders in a nested dict."""
    resolved: Dict[str, Any] = {}
    for key, val in data.items():
        if isinstance(val, dict):
            resolved[key] = resolve_mapping(val, key_vault_url=key_vault_url)
        elif isinstance(val, list):
            resolved[key] = [
                resolve_mapping(item, key_vault_url=key_vault_url)
                if isinstance(item, dict)
                else resolve_secret(item, key_vault_url=key_vault_url)
                for item in val
            ]
        else:
            resolved[key] = resolve_secret(val, key_vault_url=key_vault_url)
    return resolved
