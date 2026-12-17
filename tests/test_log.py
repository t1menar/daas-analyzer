"""Структурный JSON-лог: ts, level, service, msg."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta, timezone

import pytest

from daas_analyzer.log import configure_logging, get_logger, rfc3339_nano

_TS = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?Z")


def test_rfc3339_nano_is_utc_and_strips_trailing_zeros() -> None:
    moment = datetime(2026, 12, 2, 0, 0, 1, 230000, tzinfo=UTC)
    assert rfc3339_nano(moment) == "2026-12-02T00:00:01.23Z"
    midnight = datetime(2026, 12, 2, tzinfo=UTC)
    assert rfc3339_nano(midnight) == "2026-12-02T00:00:00Z"
    shifted = datetime(2026, 12, 2, 3, 0, tzinfo=timezone(timedelta(hours=3)))
    assert rfc3339_nano(shifted) == "2026-12-02T00:00:00Z"
    with pytest.raises(ValueError):
        rfc3339_nano(datetime(2026, 12, 2))


def test_error_line_has_required_json_fields(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("info")
    get_logger().error("Конфигурация недействительна", code="CONFIG_INVALID")
    line = capsys.readouterr().out.strip()
    data = json.loads(line)
    assert list(data)[:4] == ["ts", "level", "service", "msg"]
    assert _TS.fullmatch(data["ts"])
    assert data["level"] == "error"
    assert data["service"] == "daas-analyzer"
    assert data["msg"] == "Конфигурация недействительна"
    assert data["code"] == "CONFIG_INVALID"


def test_warn_is_the_level_name_and_info_is_filtered(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("warn")
    get_logger().info("тихо")
    get_logger().warning("важно")
    out = capsys.readouterr().out.strip()
    assert "тихо" not in out
    data = json.loads(out)
    assert data["level"] == "warn"
    assert data["msg"] == "важно"


def test_debug_is_emitted_only_at_debug(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("info")
    get_logger().debug("скрыто")
    configure_logging("debug")
    get_logger().debug("подробно")
    out = capsys.readouterr().out.strip()
    assert "скрыто" not in out
    data = json.loads(out)
    assert data["level"] == "debug"
    assert data["msg"] == "подробно"
