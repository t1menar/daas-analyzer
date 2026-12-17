"""Конфиг анализатора читается только из переданного окружения."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from daas_analyzer.config import load_settings, normalize_secret
from daas_analyzer.domain.errors import ConfigInvalid

_BASE_ENV = {
    "DAAS_ANALYZER_DATABASE_URL": (
        "postgres://daas_analyzer:change-me@postgres:5432/daas?sslmode=disable"
    ),
    "DAAS_RABBITMQ_URL": "amqp://daas:change-me@rabbitmq:5672/",
}


def test_normalize_secret_strips_edges_quotes_and_bearer_prefix() -> None:
    assert normalize_secret("  Bearer sample-key  ") == "sample-key"
    assert normalize_secret("\nBearer sample-key\n") == "sample-key"
    assert normalize_secret("\tBearer sample-key\t") == "sample-key"
    assert normalize_secret('"Bearer sample-key"') == "sample-key"
    assert normalize_secret("'Bearer sample-key'") == "sample-key"
    assert normalize_secret("  'Bearer sample-key'  ") == "sample-key"
    assert normalize_secret("Bearer sample-key") == "sample-key"
    assert normalize_secret("sample-key") == "sample-key"
    assert normalize_secret("Bearer sample key") == "sample key"
    assert normalize_secret("BearerBearer sample-key") == "BearerBearer sample-key"
    assert normalize_secret("  'Bearer Bearer sample-key'  ") == "Bearer sample-key"
    assert normalize_secret("Bearer  sample-key") == " sample-key"
    assert normalize_secret("Bearer ") == "Bearer"
    assert normalize_secret('"Bearer "') == ""
    assert normalize_secret("") == ""
    assert normalize_secret("   ") == ""
    assert normalize_secret('""') == ""
    assert normalize_secret("'sample-key'") == "sample-key"
    assert normalize_secret("\"'sample-key'\"") == "'sample-key'"


def test_missing_database_url_is_config_invalid() -> None:
    env = {"DAAS_RABBITMQ_URL": _BASE_ENV["DAAS_RABBITMQ_URL"]}
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert exc.value.code == "CONFIG_INVALID"
    assert "DAAS_ANALYZER_DATABASE_URL" in exc.value.message


def test_blank_database_url_is_config_invalid() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_ANALYZER_DATABASE_URL"] = " \n\t "
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert exc.value.code == "CONFIG_INVALID"
    assert "DAAS_ANALYZER_DATABASE_URL" in exc.value.message


def test_missing_rabbitmq_url_is_config_invalid() -> None:
    env = {"DAAS_ANALYZER_DATABASE_URL": _BASE_ENV["DAAS_ANALYZER_DATABASE_URL"]}
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_RABBITMQ_URL" in exc.value.message


def test_invalid_url_does_not_echo_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAAS_LLM_API_KEY", "super-secret-value")
    env = dict(_BASE_ENV)
    env["DAAS_RABBITMQ_URL"] = "http://rabbitmq:5672/"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    text = str(exc.value)
    assert exc.value.code == "CONFIG_INVALID"
    assert "DAAS_RABBITMQ_URL" in text
    assert "change-me" not in text
    assert "super-secret-value" not in text


def test_load_settings_ignores_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAAS_LLM_API_KEY", "super-secret-value")
    monkeypatch.setenv("DAAS_LLM_PROVIDER", "real")
    monkeypatch.setenv("DAAS_ANALYZER_DATABASE_URL", "postgres://evil:secret@evil/db")
    settings = load_settings(_BASE_ENV)
    assert settings.llm_provider == "mock"
    assert settings.llm_api_key == ""
    assert settings.database_url == _BASE_ENV["DAAS_ANALYZER_DATABASE_URL"]
    assert "super-secret-value" not in repr(settings)


def test_mock_defaults_and_redacted_repr(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("DAAS_LLM_API_KEY", "super-secret-value")
    settings = load_settings(_BASE_ENV)
    expected: dict[str, object] = {
        "qdrant_url": "http://qdrant:6333",
        "qdrant_api_key": "",
        "qdrant_alias": "docs_active",
        "llm_provider": "mock",
        "llm_base_url": "http://llm-mock:8090/v1",
        "llm_api_key": "",
        "llm_model_analysis": "anthropic/claude-sonnet-5",
        "llm_model_fast": "openai/gpt-5.4-nano",
        "llm_model_embedding": "timeweb/bge-m3",
        "llm_model_fallback": "deepseek/deepseek-v4-pro",
        "llm_timeout_analysis_sec": 180,
        "llm_timeout_fast_sec": 45,
        "llm_timeout_embedding_sec": 30,
        "llm_timeout_fallback_sec": 180,
        "llm_bridge_timeout_sec": 900,
        "llm_max_retries": 3,
        "llm_retry_base_sec": 1,
        "llm_retry_cap_sec": 30,
        "llm_max_concurrency": 2,
        "llm_rpm": 20,
        "init_token_budget": 1000000,
        "step_token_ceiling_project_map": 80000,
        "step_token_ceiling_modules": 120000,
        "step_token_ceiling_api": 150000,
        "step_token_ceiling_integrations": 150000,
        "step_token_ceiling_documentation": 350000,
        "step_token_ceiling_chunks": 100000,
        "diagnose_token_budget": 200000,
        "diagnose_max_rounds": 8,
        "stale_after_days": 90,
        "profile": "",
        "git_deploy_token": "",
        "git_http_timeout_sec": 60,
        "github_api_url": "https://api.github.com",
        "job_heartbeat_sec": 15,
        "job_max_attempts": 5,
        "rabbit_prefetch_llm": 1,
        "rabbit_prefetch_index": 4,
        "rabbit_heartbeat_sec": 30,
        "embedding_dim": 1024,
        "doc_chunk_max_chars": 1500,
        "code_chunk_max_lines": 200,
        "log_level": "info",
    }
    for name, value in expected.items():
        assert getattr(settings, name) == value, name
    assert settings.clock_now is None
    assert settings.timeout_sec("analysis") == 180
    assert settings.timeout_sec("fast") == 45
    assert settings.timeout_sec("embedding") == 30
    assert settings.timeout_sec("fallback") == 180
    rendered = repr(settings)
    assert "change-me" not in rendered
    assert "super-secret-value" not in rendered
    assert "postgres:5432" not in rendered
    assert str(settings) == rendered


def test_blank_optional_values_use_defaults() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = " "
    env["DAAS_EMBEDDING_DIM"] = "\n"
    env["DAAS_QDRANT_URL"] = ""
    env["DAAS_GITHUB_API_URL"] = " https://github.example/api/ "
    settings = load_settings(env)
    assert settings.llm_provider == "mock"
    assert settings.embedding_dim == 1024
    assert settings.qdrant_url == "http://qdrant:6333"
    assert settings.github_api_url == "https://github.example/api"
    assert settings.llm_base_url == "http://llm-mock:8090/v1"


def test_mock_overrides_base_url_and_allows_zero_rpm() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_BASE_URL"] = "https://ignored.example/v1/"
    env["DAAS_LLM_RPM"] = "0"
    env["DAAS_LLM_API_KEY"] = "  'Bearer sample-key'  "
    env["DAAS_QDRANT_API_KEY"] = " Bearer qdrant-key "
    env["DAAS_GIT_DEPLOY_TOKEN"] = ' "Bearer deploy-token" '
    settings = load_settings(env)
    assert settings.llm_base_url == "http://llm-mock:8090/v1"
    assert settings.llm_rpm == 0
    assert settings.llm_api_key == "sample-key"
    assert settings.qdrant_api_key == "Bearer qdrant-key"
    assert settings.git_deploy_token == "deploy-token"
    rendered = repr(settings)
    assert "sample-key" not in rendered
    assert "deploy-token" not in rendered
    assert "qdrant-key" not in rendered


def test_invalid_unused_base_url_still_fails() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_BASE_URL"] = "not-a-url"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_LLM_BASE_URL" in exc.value.message
    assert "not-a-url" not in str(exc.value)


def test_real_provider_normalizes_key_and_strips_slash() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "real"
    env["DAAS_LLM_API_KEY"] = "  Bearer sample-key  "
    env["DAAS_LLM_BASE_URL"] = "https://llm.example/v1/"
    env["DAAS_LLM_RPM"] = "5"
    settings = load_settings(env)
    assert settings.llm_provider == "real"
    assert settings.llm_api_key == "sample-key"
    assert settings.llm_base_url == "https://llm.example/v1"
    assert settings.llm_rpm == 5
    assert settings.timeout_sec("analysis") == 180
    assert "sample-key" not in repr(settings)


def test_real_provider_default_base_url_and_rpm() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "real"
    env["DAAS_LLM_API_KEY"] = "\nBearer sample-key\n"
    settings = load_settings(env)
    assert settings.llm_base_url == "https://api.timeweb.ai/v1"
    assert settings.llm_rpm == 20
    assert settings.llm_api_key == "sample-key"


def test_real_provider_rejects_empty_key_without_echo() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "real"
    env["DAAS_LLM_API_KEY"] = '"Bearer "'
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert exc.value.code == "CONFIG_INVALID"
    assert "DAAS_LLM_API_KEY" in exc.value.message
    assert "Bearer" not in str(exc.value)


def test_real_provider_rejects_zero_rpm() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "real"
    env["DAAS_LLM_API_KEY"] = "sample-key"
    env["DAAS_LLM_RPM"] = "0"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_LLM_RPM" in exc.value.message
    assert "sample-key" not in str(exc.value)


def test_bridge_replaces_base_url_and_timeout() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "bridge"
    env["DAAS_LLM_BASE_URL"] = "https://ignored.example/v1"
    env["DAAS_LLM_BRIDGE_TIMEOUT_SEC"] = "12"
    env["DAAS_LLM_TIMEOUT_ANALYSIS_SEC"] = "3"
    env["DAAS_LLM_TIMEOUT_FAST_SEC"] = "4"
    env["DAAS_LLM_TIMEOUT_EMBEDDING_SEC"] = "5"
    env["DAAS_LLM_TIMEOUT_FALLBACK_SEC"] = "6"
    settings = load_settings(env)
    assert settings.llm_base_url == "http://llm-bridge:8091/v1"
    assert settings.llm_api_key == ""
    for role in ("analysis", "fast", "embedding", "fallback"):
        assert settings.timeout_sec(role) == 12


def test_bridge_embedding_mode_defaults_and_rejects_unknown() -> None:
    settings = load_settings(_BASE_ENV)
    assert settings.bridge_embedding_mode == "deterministic"
    env = dict(_BASE_ENV)
    env["DAAS_BRIDGE_EMBEDDING_MODE"] = " remote "
    assert load_settings(env).bridge_embedding_mode == "remote"
    env["DAAS_BRIDGE_EMBEDDING_MODE"] = "local"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_BRIDGE_EMBEDDING_MODE" in exc.value.message


def test_provider_must_be_known() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_PROVIDER"] = "REAL"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_LLM_PROVIDER" in exc.value.message


def test_embedding_dim_must_be_1024_without_echoing_other_secrets() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_EMBEDDING_DIM"] = "512"
    env["DAAS_LLM_API_KEY"] = "Bearer unique-secret-xyz"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_EMBEDDING_DIM" in exc.value.message
    assert "512" not in str(exc.value)
    assert "unique-secret-xyz" not in str(exc.value)


def test_integer_and_log_level_must_parse() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LLM_TIMEOUT_FAST_SEC"] = "45s"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_LLM_TIMEOUT_FAST_SEC" in exc.value.message
    assert "45s" not in str(exc.value)

    env = dict(_BASE_ENV)
    env["DAAS_LOG_LEVEL"] = "INFO"
    with pytest.raises(ConfigInvalid) as exc_level:
        load_settings(env)
    assert "DAAS_LOG_LEVEL" in exc_level.value.message


def test_log_level_warn_is_accepted() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_LOG_LEVEL"] = "warn"
    assert load_settings(env).log_level == "warn"


def test_clock_is_read_only_in_test_profile() -> None:
    env = dict(_BASE_ENV)
    env["DAAS_CLOCK_NOW"] = "not-a-date"
    settings = load_settings(env)
    assert settings.profile == ""
    assert settings.clock_now is None

    env["DAAS_PROFILE"] = "test"
    env["DAAS_CLOCK_NOW"] = " "
    settings = load_settings(env)
    assert settings.profile == "test"
    assert settings.clock_now is None

    env["DAAS_PROFILE"] = "test"
    env["DAAS_CLOCK_NOW"] = "2026-12-02T03:00:00+03:00"
    settings = load_settings(env)
    assert settings.profile == "test"
    assert settings.clock_now == datetime(2026, 12, 2, 0, 0, tzinfo=UTC)

    env["DAAS_CLOCK_NOW"] = "2026-12-02T00:00:00Z"
    settings = load_settings(env)
    assert settings.clock_now == datetime(2026, 12, 2, 0, 0, tzinfo=UTC)

    env["DAAS_CLOCK_NOW"] = "2026-12-02T00:00:00"
    with pytest.raises(ConfigInvalid) as exc:
        load_settings(env)
    assert "DAAS_CLOCK_NOW" in exc.value.message
    assert "2026-12-02" not in str(exc.value)

    env["DAAS_CLOCK_NOW"] = "not-a-date"
    with pytest.raises(ConfigInvalid) as bad_clock:
        load_settings(env)
    assert "DAAS_CLOCK_NOW" in bad_clock.value.message
    assert "not-a-date" not in str(bad_clock.value)


def test_amqps_and_postgresql_schemes_are_accepted() -> None:
    env = {
        "DAAS_ANALYZER_DATABASE_URL": "postgresql://daas@127.0.0.1:5432/daas",
        "DAAS_RABBITMQ_URL": "amqps://daas@rabbitmq:5671/vhost",
    }
    settings = load_settings(env)
    assert settings.database_url == env["DAAS_ANALYZER_DATABASE_URL"]
    assert settings.rabbitmq_url == env["DAAS_RABBITMQ_URL"]
