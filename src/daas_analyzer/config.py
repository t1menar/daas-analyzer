"""Чтение переменных окружения анализатора."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urlsplit

from daas_analyzer.domain.errors import ConfigInvalid

_POSTGRES_SCHEMES = frozenset({"postgres", "postgresql"})
_AMQP_SCHEMES = frozenset({"amqp", "amqps"})
_HTTP_SCHEMES = frozenset({"http", "https"})
_PROVIDERS = frozenset({"real", "mock", "bridge"})
_BRIDGE_EMBEDDING_MODES = frozenset({"deterministic", "remote"})
_LOG_LEVELS = frozenset({"debug", "info", "warn", "error"})
_BEARER_PREFIX = "Bearer "
_INT = re.compile(r"-?\d+")

_MOCK_BASE_URL = "http://llm-mock:8090/v1"
_BRIDGE_BASE_URL = "http://llm-bridge:8091/v1"


def normalize_secret(value: str) -> str:
    """Обрезает края, одну пару кавычек и один префикс Bearer."""

    text = value.strip()
    if len(text) >= 2 and text[0] == text[-1] and text[0] in {'"', "'"}:
        text = text[1:-1]
    if text.startswith(_BEARER_PREFIX):
        text = text[len(_BEARER_PREFIX) :]
    return text


@dataclass(frozen=True, repr=False)
class Settings:
    """Разобранный конфиг. Секреты не попадают в repr."""

    database_url: str
    rabbitmq_url: str
    qdrant_url: str
    qdrant_api_key: str
    qdrant_alias: str
    llm_provider: str
    bridge_embedding_mode: str
    llm_base_url: str
    llm_api_key: str
    llm_model_analysis: str
    llm_model_fast: str
    llm_model_embedding: str
    llm_model_fallback: str
    llm_timeout_analysis_sec: int
    llm_timeout_fast_sec: int
    llm_timeout_embedding_sec: int
    llm_timeout_fallback_sec: int
    llm_bridge_timeout_sec: int
    llm_max_retries: int
    llm_retry_base_sec: int
    llm_retry_cap_sec: int
    llm_max_concurrency: int
    llm_rpm: int
    init_token_budget: int
    step_token_ceiling_project_map: int
    step_token_ceiling_modules: int
    step_token_ceiling_api: int
    step_token_ceiling_integrations: int
    step_token_ceiling_documentation: int
    step_token_ceiling_chunks: int
    diagnose_token_budget: int
    diagnose_max_rounds: int
    stale_after_days: int
    profile: str
    clock_now: datetime | None
    git_deploy_token: str
    git_http_timeout_sec: int
    github_api_url: str
    job_heartbeat_sec: int
    job_max_attempts: int
    rabbit_prefetch_llm: int
    rabbit_prefetch_index: int
    rabbit_heartbeat_sec: int
    embedding_dim: int
    doc_chunk_max_chars: int
    code_chunk_max_lines: int
    log_level: str

    def timeout_sec(self, role: str) -> int:
        """Таймаут HTTP роли. В bridge у всех ролей один дедлайн."""

        if self.llm_provider == "bridge":
            return self.llm_bridge_timeout_sec
        values = {
            "analysis": self.llm_timeout_analysis_sec,
            "fast": self.llm_timeout_fast_sec,
            "embedding": self.llm_timeout_embedding_sec,
            "fallback": self.llm_timeout_fallback_sec,
        }
        return values[role]

    def __repr__(self) -> str:
        return (
            f"Settings(provider={self.llm_provider!r}, "
            f"embedding_dim={self.embedding_dim}, "
            f"log_level={self.log_level!r})"
        )

    def __str__(self) -> str:
        return repr(self)


def load_settings(env: Mapping[str, str]) -> Settings:
    """Собирает настройки из переданного отображения, не из os.environ."""

    database_url = _url(env, "DAAS_ANALYZER_DATABASE_URL", None, _POSTGRES_SCHEMES)
    rabbitmq_url = _url(env, "DAAS_RABBITMQ_URL", None, _AMQP_SCHEMES)
    qdrant_url = _url(env, "DAAS_QDRANT_URL", "http://qdrant:6333", _HTTP_SCHEMES)
    qdrant_api_key = _raw(env, "DAAS_QDRANT_API_KEY") or ""
    qdrant_alias = _raw(env, "DAAS_QDRANT_ALIAS") or "docs_active"
    provider = _raw(env, "DAAS_LLM_PROVIDER") or "mock"
    if provider not in _PROVIDERS:
        raise ConfigInvalid("Переменная DAAS_LLM_PROVIDER должна быть real, mock или bridge")
    bridge_embedding_mode = _raw(env, "DAAS_BRIDGE_EMBEDDING_MODE") or "deterministic"
    if bridge_embedding_mode not in _BRIDGE_EMBEDDING_MODES:
        raise ConfigInvalid(
            "Переменная DAAS_BRIDGE_EMBEDDING_MODE должна быть deterministic или remote"
        )
    configured_base = _http_base(env, "DAAS_LLM_BASE_URL", "https://api.timeweb.ai/v1")
    if provider == "mock":
        llm_base_url = _MOCK_BASE_URL
    elif provider == "bridge":
        llm_base_url = _BRIDGE_BASE_URL
    else:
        llm_base_url = configured_base
    llm_api_key = normalize_secret(env.get("DAAS_LLM_API_KEY", ""))
    embedding_dim = _int(env, "DAAS_EMBEDDING_DIM", 1024)
    if embedding_dim != 1024:
        raise ConfigInvalid("Переменная DAAS_EMBEDDING_DIM должна быть 1024")
    llm_rpm = _int(env, "DAAS_LLM_RPM", 20)
    if provider == "real" and llm_api_key == "":
        raise ConfigInvalid("При провайдере real ключ DAAS_LLM_API_KEY пуст")
    if provider == "real" and llm_rpm <= 0:
        raise ConfigInvalid("При провайдере real переменная DAAS_LLM_RPM должна быть больше 0")
    log_level = _raw(env, "DAAS_LOG_LEVEL") or "info"
    if log_level not in _LOG_LEVELS:
        raise ConfigInvalid("Переменная DAAS_LOG_LEVEL должна быть debug, info, warn или error")
    profile = _raw(env, "DAAS_PROFILE") or ""
    clock_now = _clock(env) if profile == "test" else None
    return Settings(
        database_url=database_url,
        rabbitmq_url=rabbitmq_url,
        qdrant_url=qdrant_url,
        qdrant_api_key=qdrant_api_key,
        qdrant_alias=qdrant_alias,
        llm_provider=provider,
        bridge_embedding_mode=bridge_embedding_mode,
        llm_base_url=llm_base_url,
        llm_api_key=llm_api_key,
        llm_model_analysis=_text(env, "DAAS_LLM_MODEL_ANALYSIS", "anthropic/claude-sonnet-5"),
        llm_model_fast=_text(env, "DAAS_LLM_MODEL_FAST", "openai/gpt-5.4-nano"),
        llm_model_embedding=_text(env, "DAAS_LLM_MODEL_EMBEDDING", "timeweb/bge-m3"),
        llm_model_fallback=_text(env, "DAAS_LLM_MODEL_FALLBACK", "deepseek/deepseek-v4-pro"),
        llm_timeout_analysis_sec=_int(env, "DAAS_LLM_TIMEOUT_ANALYSIS_SEC", 180),
        llm_timeout_fast_sec=_int(env, "DAAS_LLM_TIMEOUT_FAST_SEC", 45),
        llm_timeout_embedding_sec=_int(env, "DAAS_LLM_TIMEOUT_EMBEDDING_SEC", 30),
        llm_timeout_fallback_sec=_int(env, "DAAS_LLM_TIMEOUT_FALLBACK_SEC", 180),
        llm_bridge_timeout_sec=_int(env, "DAAS_LLM_BRIDGE_TIMEOUT_SEC", 900),
        llm_max_retries=_int(env, "DAAS_LLM_MAX_RETRIES", 3),
        llm_retry_base_sec=_int(env, "DAAS_LLM_RETRY_BASE_SEC", 1),
        llm_retry_cap_sec=_int(env, "DAAS_LLM_RETRY_CAP_SEC", 30),
        llm_max_concurrency=_int(env, "DAAS_LLM_MAX_CONCURRENCY", 2),
        llm_rpm=llm_rpm,
        init_token_budget=_int(env, "DAAS_INIT_TOKEN_BUDGET", 1000000),
        step_token_ceiling_project_map=_int(env, "DAAS_STEP_TOKEN_CEILING_PROJECT_MAP", 80000),
        step_token_ceiling_modules=_int(env, "DAAS_STEP_TOKEN_CEILING_MODULES", 120000),
        step_token_ceiling_api=_int(env, "DAAS_STEP_TOKEN_CEILING_API", 150000),
        step_token_ceiling_integrations=_int(env, "DAAS_STEP_TOKEN_CEILING_INTEGRATIONS", 150000),
        step_token_ceiling_documentation=_int(env, "DAAS_STEP_TOKEN_CEILING_DOCUMENTATION", 350000),
        step_token_ceiling_chunks=_int(env, "DAAS_STEP_TOKEN_CEILING_CHUNKS", 100000),
        diagnose_token_budget=_int(env, "DAAS_DIAGNOSE_TOKEN_BUDGET", 200000),
        diagnose_max_rounds=_int(env, "DAAS_DIAGNOSE_MAX_ROUNDS", 8),
        stale_after_days=_int(env, "DAAS_STALE_AFTER_DAYS", 90),
        profile=profile,
        clock_now=clock_now,
        git_deploy_token=normalize_secret(env.get("DAAS_GIT_DEPLOY_TOKEN", "")),
        git_http_timeout_sec=_int(env, "DAAS_GIT_HTTP_TIMEOUT_SEC", 60),
        github_api_url=_http_base(env, "DAAS_GITHUB_API_URL", "https://api.github.com"),
        job_heartbeat_sec=_int(env, "DAAS_JOB_HEARTBEAT_SEC", 15),
        job_max_attempts=_int(env, "DAAS_JOB_MAX_ATTEMPTS", 5),
        rabbit_prefetch_llm=_int(env, "DAAS_RABBIT_PREFETCH_LLM", 1),
        rabbit_prefetch_index=_int(env, "DAAS_RABBIT_PREFETCH_INDEX", 4),
        rabbit_heartbeat_sec=_int(env, "DAAS_RABBIT_HEARTBEAT_SEC", 30),
        embedding_dim=embedding_dim,
        doc_chunk_max_chars=_int(env, "DAAS_DOC_CHUNK_MAX_CHARS", 1500),
        code_chunk_max_lines=_int(env, "DAAS_CODE_CHUNK_MAX_LINES", 200),
        log_level=log_level,
    )


def _raw(env: Mapping[str, str], name: str) -> str | None:
    if name not in env:
        return None
    value = env[name].strip()
    if value == "":
        return None
    return value


def _text(env: Mapping[str, str], name: str, default: str) -> str:
    return _raw(env, name) or default


def _int(env: Mapping[str, str], name: str, default: int) -> int:
    raw = _raw(env, name)
    if raw is None:
        return default
    if _INT.fullmatch(raw) is None:
        raise ConfigInvalid(f"Переменная {name} не разбирается")
    return int(raw)


def _url(
    env: Mapping[str, str],
    name: str,
    default: str | None,
    schemes: frozenset[str],
) -> str:
    raw = _raw(env, name)
    if raw is None:
        if default is None:
            raise ConfigInvalid(f"Не задана переменная {name}")
        raw = default
    parts = urlsplit(raw)
    if parts.scheme.lower() not in schemes or parts.netloc == "":
        raise ConfigInvalid(f"Переменная {name} не разбирается")
    return raw


def _http_base(env: Mapping[str, str], name: str, default: str) -> str:
    return _url(env, name, default, _HTTP_SCHEMES).rstrip("/")


def _clock(env: Mapping[str, str]) -> datetime | None:
    raw = _raw(env, "DAAS_CLOCK_NOW")
    if raw is None:
        return None
    text = f"{raw[:-1]}+00:00" if raw.endswith("Z") else raw
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        raise ConfigInvalid("Переменная DAAS_CLOCK_NOW не разбирается") from None
    if parsed.tzinfo is None:
        raise ConfigInvalid("Переменная DAAS_CLOCK_NOW не разбирается")
    return parsed.astimezone(UTC)
