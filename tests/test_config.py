"""Unit tests that do not require a live Spark/SQL/Salesforce connection."""

from __future__ import annotations

from src.common.config_loader import PROJECT_ROOT, _deep_merge, _load_yaml
from src.common.secrets import resolve_env_placeholders, resolve_secret


def test_deep_merge_override_wins():
    base = {"a": 1, "nested": {"x": 1, "y": 2}}
    override = {"nested": {"y": 99}, "b": 3}
    merged = _deep_merge(base, override)
    assert merged == {"a": 1, "b": 3, "nested": {"x": 1, "y": 99}}


def test_env_placeholder_with_default(monkeypatch):
    monkeypatch.delenv("MISSING_VAR", raising=False)
    assert resolve_env_placeholders("${MISSING_VAR:hello}") == "hello"


def test_env_placeholder_required(monkeypatch):
    monkeypatch.delenv("MUST_EXIST", raising=False)
    import pytest

    with pytest.raises(KeyError):
        resolve_env_placeholders("${MUST_EXIST}")


def test_env_placeholder_set(monkeypatch):
    monkeypatch.setenv("MY_HOST", "mi.example.com")
    assert resolve_env_placeholders("${MY_HOST}") == "mi.example.com"


def test_kv_requires_url():
    import pytest

    with pytest.raises(ValueError):
        resolve_secret("@kv:some-secret", key_vault_url=None)


def test_job_yaml_files_exist_and_parse():
    jobs_dir = PROJECT_ROOT / "configs" / "jobs"
    for name in ("onprem_to_mi.yaml", "mi_to_mi.yaml", "mi_to_salesforce.yaml"):
        data = _load_yaml(jobs_dir / name)
        assert "job" in data


def test_env_yaml_files_exist_and_parse():
    env_dir = PROJECT_ROOT / "configs" / "environments"
    for name in ("dev.yaml", "staging.yaml", "prod.yaml"):
        data = _load_yaml(env_dir / name)
        assert "connections" in data
        assert "onprem_sql" in data["connections"]
        assert "azure_sql_mi" in data["connections"]
        assert "salesforce" in data["connections"]
