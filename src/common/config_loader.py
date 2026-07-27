"""Load and merge YAML configs for environments and jobs."""

from __future__ import annotations

import copy
import os
from pathlib import Path
from typing import Any, Dict, Optional

import yaml
from dotenv import load_dotenv

from src.common.logging_utils import get_logger
from src.common.secrets import resolve_mapping

logger = get_logger(__name__)

# Project root: .../SQLMISalesforce
PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CONFIG_DIR = PROJECT_ROOT / "configs"


def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
    """Recursively merge override into base (override wins)."""
    result = copy.deepcopy(base)
    for key, value in override.items():
        if key in result and isinstance(result[key], dict) and isinstance(value, dict):
            result[key] = _deep_merge(result[key], value)
        else:
            result[key] = copy.deepcopy(value)
    return result


def _load_yaml(path: Path) -> Dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Config file not found: {path}")
    with path.open("r", encoding="utf-8") as fh:
        data = yaml.safe_load(fh) or {}
    if not isinstance(data, dict):
        raise ValueError(f"Config root must be a mapping: {path}")
    return data


def load_config(
    job_name: str,
    env_name: Optional[str] = None,
    config_dir: Optional[Path] = None,
    dotenv_path: Optional[Path] = None,
) -> Dict[str, Any]:
    """
    Load merged config for a job:
      1. configs/environments/{env}.yaml
      2. configs/jobs/{job_name}.yaml
      3. Resolve ${ENV} and @kv: secrets

    env_name defaults to ENV_NAME or 'dev'.
    """
    config_dir = Path(config_dir) if config_dir else Path(
        os.getenv("CONFIG_DIR", str(DEFAULT_CONFIG_DIR))
    )
    env_name = env_name or os.getenv("ENV_NAME", "dev")

    # Load .env early so ${VAR} placeholders resolve
    env_file = dotenv_path or (PROJECT_ROOT / ".env")
    if env_file.exists():
        load_dotenv(env_file, override=False)
        logger.info("Loaded dotenv from %s", env_file)
    else:
        load_dotenv(override=False)

    env_path = config_dir / "environments" / f"{env_name}.yaml"
    job_path = config_dir / "jobs" / f"{job_name}.yaml"

    logger.info("Loading env config: %s", env_path)
    logger.info("Loading job config: %s", job_path)

    env_cfg = _load_yaml(env_path)
    job_cfg = _load_yaml(job_path)
    merged = _deep_merge(env_cfg, job_cfg)

    kv_url = None
    kv = merged.get("key_vault") or {}
    if kv.get("enabled"):
        kv_url = kv.get("url") or os.getenv("AZURE_KEY_VAULT_URL")

    resolved = resolve_mapping(merged, key_vault_url=kv_url)
    resolved["_meta"] = {
        "job_name": job_name,
        "env_name": env_name,
        "config_dir": str(config_dir),
        "env_config": str(env_path),
        "job_config": str(job_path),
    }
    return resolved


def get_connection(config: Dict[str, Any], name: str) -> Dict[str, Any]:
    """Return a named connection block from config.connections."""
    connections = config.get("connections") or {}
    if name not in connections:
        raise KeyError(
            f"Connection '{name}' not found. Available: {list(connections.keys())}"
        )
    return connections[name]
