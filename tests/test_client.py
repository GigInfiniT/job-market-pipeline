from unittest.mock import Mock, patch

import pytest
import requests

from job_market_pipeline.client.adzuna_client import AdzunaClient

@pytest.fixture
def mock_settings():
    return Mock(
        api_base_url="https://api.adzuna.com/v1/api/",
        adzuna_app_id="test-app-id",
        adzuna_app_key="test-app-key"
    )
@pytest.fixture
def client(mock_settings):
    with patch(
        "job_market_pipeline.client.adzuna_client.get_settings",
        return_value=mock_settings
    ):
        api_client = AdzunaClient(
            timeout=10,
            max_retries=2,
            backoff_factor=1,
            request_interval=0
        )

    yield api_client
    api_client.close()


@pytest.mark.parametrize(
    "kwargs",
    [
        {"timeout": 0},
        {"timeout": -1},
        {"timeout": True},
        {"timeout": "10"},
        {"max_retries": -1},
        {"max_retries": True},
        {"max_retries": 1.5},
        {"backoff_factor": -1},
        {"backoff_factor": True},
        {"backoff_factor": "1"},
        {"request_interval": -1},
        {"request_interval": False},
        {"request_interval": "3"}
    ]
)
def test_rejects_invalid_configuration(mock_settings, kwargs):
    with (
        patch("job_market_pipeline.client.adzuna_client.get_settings", 
              return_value=mock_settings
            ),
        pytest.raises(ValueError)
    ):
        AdzunaClient(**kwargs)


def test_client_initialization(client):
    assert client.base_url == "https://api.adzuna.com/v1/api"
    assert client.app_id == "test-app-id"
    assert client.app_key == "test-app-key"

    assert client.timeout == 10
    assert client.max_retries == 2
    assert client.backoff_factor == 1
    assert client.request_interval == 0

    assert client.last_request_time is None
    assert client.session.headers["Accept"] == "application/json"


def test_get_retry_delay(client):
    assert client._get_retry_delay(0) == 1
    assert client._get_retry_delay(1) == 2
    assert client._get_retry_delay(2) == 4


def test_first_request_has_no_rate_limit_wait(client):
    with patch(
        "job_market_pipeline.client.adzuna_client.time.sleep"
    ) as mock_sleep:
        client._wait_for_rate_limit()

    mock_sleep.assert_not_called()


def test_rate_limit_waits_when_required(client):
    client.request_interval = 3
    client.last_request_time = 10

    with (
        patch(
            "job_market_pipeline.client.adzuna_client.time.monotonic",
            return_value=11
        ),
        patch(
            "job_market_pipeline.client.adzuna_client.time.sleep"
        ) as mock_sleep
    ):
        client._wait_for_rate_limit()

    mock_sleep.assert_called_once_with(2)


def test_rate_limit_does_not_wait_when_interval_elapsed(client):
    client.request_interval = 3
    client.last_request_time = 10

    with (
        patch(
            "job_market_pipeline.client.adzuna_client.time.monotonic",
            return_value=15
        ),
        patch(
            "job_market_pipeline.client.adzuna_client.time.sleep"
        ) as mock_sleep
    ):
        client._wait_for_rate_limit()

    mock_sleep.assert_not_called()


def test_successful_request(client):
    response = Mock()
    response.raise_for_status.return_value = None
    client.session.get = Mock(return_value=response)

    result = client._request_with_retries(
        url="https://example.com/jobs",
        params={"what": "data engineer"}
    )

    assert result is response
    client.session.get.assert_called_once_with(
        "https://example.com/jobs",
        params={"what": "data engineer"},
        timeout=10
    )
    assert client.last_request_time is not None


@pytest.mark.parametrize(
    "error_type",
    [
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError
    ]
)
def test_retries_transient_network_errors(client, error_type):
    response = Mock()
    response.raise_for_status.return_value = None

    client.session.get = Mock(
        side_effect=[
            error_type("Temporary network failure"),
            response
        ]
    )

    with patch(
        "job_market_pipeline.client.adzuna_client.time.sleep"
    ) as mock_sleep:
        result = client._request_with_retries(
            url="https://example.com/jobs",
            params={}
        )

    assert result is response
    assert client.session.get.call_count == 2
    mock_sleep.assert_called_once_with(1)


@pytest.mark.parametrize(
    "status_code",
    [429, 500, 502, 503, 504],
)
def test_retries_retryable_http_errors(client, status_code):
    failed_response = Mock(spec=requests.Response)
    failed_response.status_code = status_code
    failed_response.raise_for_status.side_effect = (
        requests.exceptions.HTTPError(
            f"HTTP {status_code}",
            response=failed_response
        )
    )

    successful_response = Mock(spec=requests.Response)
    successful_response.raise_for_status.return_value = None

    client.session.get = Mock(
        side_effect=[failed_response, successful_response]
    )

    with patch(
        "job_market_pipeline.client.adzuna_client.time.sleep"
    ) as mock_sleep:
        result = client._request_with_retries(
            url="https://example.com/jobs",
            params={}
        )

    assert result is successful_response
    assert client.session.get.call_count == 2
    mock_sleep.assert_called_once_with(1)


@pytest.mark.parametrize("status_code", [400, 401, 403, 404])
def test_does_not_retry_non_retryable_http_errors(
    client, status_code
):
    response = Mock(spec=requests.Response)
    response.status_code = status_code
    response.raise_for_status.side_effect = (
        requests.exceptions.HTTPError(
            f"HTTP {status_code}",
            response=response
        )
    )

    client.session.get = Mock(return_value=response)

    with pytest.raises(requests.exceptions.HTTPError):
        client._request_with_retries(
            url="https://example.com/jobs",
            params={}
        )

    client.session.get.assert_called_once()


def test_network_failure_exhausts_retries(client):
    client.session.get = Mock(
        side_effect=requests.exceptions.Timeout("Timed out")
    )

    with patch(
        "job_market_pipeline.client.adzuna_client.time.sleep"
    ) as mock_sleep:
        with pytest.raises(requests.exceptions.Timeout):
            client._request_with_retries(
                url="https://example.com/jobs",
                params={}
            )

    assert client.session.get.call_count == 3
    assert [
        call.args[0] for call in mock_sleep.call_args_list
    ] == [1, 2]


def test_http_failure_exhausts_retries(client):
    response = Mock(spec=requests.Response)
    response.status_code = 503
    response.raise_for_status.side_effect = (
        requests.exceptions.HTTPError(
            "Service unavailable",
            response=response
        )
    )

    client.session.get = Mock(return_value=response)

    with patch(
        "job_market_pipeline.client.adzuna_client.time.sleep"
    ) as mock_sleep:
        with pytest.raises(requests.exceptions.HTTPError):
            client._request_with_retries(
                url="https://example.com/jobs",
                params={}
            )

    assert client.session.get.call_count == 3
    assert [
        call.args[0] for call in mock_sleep.call_args_list
    ] == [1, 2]


def test_other_request_errors_are_not_retried(client):
    client.session.get = Mock(
        side_effect=requests.exceptions.InvalidURL("Invalid URL")
    )

    with pytest.raises(requests.exceptions.InvalidURL):
        client._request_with_retries(
            url="invalid",
            params={}
        )

    client.session.get.assert_called_once()


@pytest.mark.parametrize(
    "country,page",
    [
        ("", 1),
        ("   ", 1),
        (None, 1),
        (123, 1),
        ("gb", 0),
        ("gb", -1),
        ("gb", True),
        ("gb", "1"),
        ("gb", 1.5)
    ]
)
def test_fetch_page_rejects_invalid_inputs(client, country, page):
    with pytest.raises(ValueError):
        client.fetch_page(country=country, page=page)


def test_fetch_page_builds_request_correctly(client):
    original_params = {
        "what": "data engineer",
        "results_per_page": 50,
        "app_id": "incorrect-id"
    }

    response = Mock()
    response.json.return_value = {
        "count": 1,
        "results": [{"id": "101"}]
    }

    with patch.object(
        client, "_request_with_retries", return_value=response
    ) as mock_request:
        result = client.fetch_page(
            country=" GB ",
            page=2,
            params=original_params
        )

    mock_request.assert_called_once_with(
        url="https://api.adzuna.com/v1/api/jobs/gb/search/2",
        params={
            "what": "data engineer",
            "results_per_page": 50,
            "app_id": "test-app-id",
            "app_key": "test-app-key"
        }
    )

    assert result["count"] == 1

    # Caller-owned parameters must not be modified.
    assert original_params == {
        "what": "data engineer",
        "results_per_page": 50,
        "app_id": "incorrect-id",
    }


def test_fetch_page_without_optional_params(client):
    response = Mock()
    response.json.return_value = {"count": 0, "results": []}

    with patch.object(
        client, "_request_with_retries", return_value=response
    ) as mock_request:
        result = client.fetch_page(country="gb", page=1)

    assert result == {"count": 0, "results": []}
    assert mock_request.call_args.kwargs["params"] == {
        "app_id": "test-app-id",
        "app_key": "test-app-key"
    }


def test_fetch_page_rejects_invalid_json(client):
    """Convert JSON decoding failures into a clear ValueError."""
    response = Mock()
    response.json.side_effect = requests.exceptions.JSONDecodeError(
        "Invalid JSON", "not-json", 0
    )

    with patch.object(
        client, "_request_with_retries", return_value=response
    ):
        with pytest.raises(ValueError, match="not valid JSON"):
            client.fetch_page(country="gb", page=1)


@pytest.mark.parametrize(
    "payload",
    [[], None, "invalid", 123]
)
def test_fetch_page_rejects_non_object_json(client, payload):
    response = Mock()
    response.json.return_value = payload

    with patch.object(
        client, "_request_with_retries", return_value=response
    ):
        with pytest.raises(TypeError, match="JSON object"):
            client.fetch_page(country="gb", page=1)


def test_close_closes_session(client):
    with patch.object(client.session, "close") as mock_close:
        client.close()

    mock_close.assert_called_once()


def test_context_manager_closes_session(client):
    with patch.object(client.session, "close") as mock_close:
        with client as active_client:
            assert active_client is client

    mock_close.assert_called_once()


def test_context_manager_closes_session_on_error(client):
    with patch.object(client.session, "close") as mock_close:
        with pytest.raises(RuntimeError):
            with client:
                raise RuntimeError("Something went wrong")

    mock_close.assert_called_once()
