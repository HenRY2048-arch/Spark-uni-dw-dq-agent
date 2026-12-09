from __future__ import annotations

from crt_agent.config.settings import AppSettings


def test_safe_summary_redacts_database_credentials(monkeypatch):
    monkeypatch.setenv(
        "CRT_AGENT_DATABASE_URL",
        "postgresql+psycopg://user:secret@db.example:5432/crt_agent",
    )
    monkeypatch.setenv("CRT_AGENT_OPENAI_API_KEY", "super-secret")
    monkeypatch.setenv("CRT_AGENT_CUBE_API_SECRET", "cube-super-secret")

    settings = AppSettings(_env_file=None)
    summary = settings.safe_summary()

    assert summary["database"] == "postgresql+psycopg://***@db.example:5432/crt_agent"
    assert "super-secret" not in repr(summary)
    assert "cube-super-secret" not in repr(summary)


def test_invalid_http_limits_are_not_forced_by_settings():
    settings = AppSettings(
        _env_file=None,
        http_timeout_seconds=1.5,
        http_max_response_bytes=1024,
    )
    assert settings.http_timeout_seconds == 1.5
    assert settings.http_max_response_bytes == 1024
