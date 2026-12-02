
import pytest
from pydantic import ValidationError

from job_market_pipeline.config.settings import Settings


@pytest.fixture
def required_settings():
    return {
        "api_base_url": "https://api.adzuna.com/v1/api",
        "adzuna_app_id": "test_app_id",
        "adzuna_app_key": "test_app_key",
        "db_host": "localhost",
        "db_port": 5432,
        "db_name": "job_market",
        "db_user": "test_user",
        "db_password": "test_password",
    }


def test_default_search_settings(required_settings, monkeypatch):
    monkeypatch.delenv("COUNTRIES", raising=False)
    monkeypatch.delenv("ROLES", raising=False)
    monkeypatch.delenv("RESULTS_PER_PAGE", raising=False)
    monkeypatch.delenv("MAX_PAGES", raising=False)

    settings = Settings(_env_file=None, **required_settings)

    assert settings.countries == ["gb", "us", "ca"]
    assert settings.roles == [
        "data engineer",
        "data analyst",
        "analytics engineer",
    ]
    assert settings.results_per_page == 50
    assert settings.max_pages == 5

@pytest.mark.parametrize(
    ("field", "value", "expected"),
    [
        ("countries", "gb, us, ca", ["gb", "us", "ca"]),
        (
            "roles",
            "data engineer, data analyst, analytics engineer",
            ["data engineer", "data analyst", "analytics engineer"],
        ),
        ('countries', '["gb", "us", "ca"]', ["gb", "us", "ca"]),
        (
            "roles",
            '["data engineer", "data analyst", "analytics engineer"]',
            ["data engineer", "data analyst", "analytics engineer"],
        ),
    ],
)
def test_search_list_parsing(required_settings, field, value, expected):
    settings = Settings(
        _env_file=None,
        **required_settings,
        **{field: value},
    )

    assert getattr(settings, field) == expected


@pytest.mark.parametrize("field", ["countries", "roles"])
def test_empty_search_lists_rejected(required_settings, field):
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            **required_settings,
            **{field: []},
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("results_per_page", 0),
        ("results_per_page", -1),
        ("max_pages", 0),
        ("max_pages", -1),
    ],
)
def test_invalid_page_settings_rejected(required_settings, field, value):
    with pytest.raises(ValidationError):
        Settings(
            _env_file=None,
            **required_settings,
            **{field: value},
        )


def test_unlimited_pages_allowed(required_settings):
    settings = Settings(
        _env_file=None,
        **required_settings,
        max_pages=None,
    )

    assert settings.max_pages is None
