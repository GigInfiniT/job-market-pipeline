import logging
import time
from typing import Any

import requests

from job_market_pipeline.config.settings import get_settings

logger = logging.getLogger(__name__)

RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


class AdzunaClient:
    """
    HTTP client for communicating with the Adzuna Jobs API.
    """

    def __init__(
        self,
        timeout: float = 15.0,
        max_retries: int = 3,
        backoff_factor: float = 1.5,
        request_interval: float = 3.0
    ) -> None:
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or timeout <= 0
        ):
            raise ValueError(
                "'timeout' must be a positive number"
            )

        if (
           isinstance(max_retries, bool)
           or not isinstance(max_retries, int)
           or max_retries < 0
           ):
            raise ValueError(
                "'max_retries' must be a non-negative integer"
            )

        if (
            isinstance(backoff_factor, bool)
            or not isinstance(backoff_factor, (int, float))
            or backoff_factor < 0
        ):
            raise ValueError(
                "'backoff_factor' must be a non-negative number"
            )

        if (
            isinstance(request_interval, bool)
            or not isinstance(request_interval, (int, float)) or request_interval < 0
        ):
            raise ValueError(
                "'request_interval' must be a non-negative number"
            )

        settings = get_settings()

        self.base_url = settings.api_base_url.rstrip("/")
        self.app_id = settings.adzuna_app_id
        self.app_key = settings.adzuna_app_key

        self.timeout = timeout
        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.request_interval = request_interval

        self.last_request_time: float | None = None

        # Reuse HTTP connections and request JSON responses by default.
        self.session = requests.Session()
        self.session.headers.update(
            {"Accept": "application/json"}
        )

    def _wait_for_rate_limit(self) -> None:
        """
        Enforce the minimum interval between request starts.
        """
        if self.last_request_time is None:
            return

        elapsed_time = time.monotonic() - self.last_request_time
        remaining_time = self.request_interval - elapsed_time

        if remaining_time > 0:
            time.sleep(remaining_time)

    def _get_retry_delay(self, attempt: int) -> float:
        """
        Return the exponential backoff delay for a retry
        """
        return self.backoff_factor * (2 ** attempt)

    def _request_with_retries(
        self,
        url: str,
        params: dict[str, Any]
    ) -> requests.Response:
        """
        Send a GET request with bounded retries.
        """
        for attempt in range(self.max_retries + 1):
            self._wait_for_rate_limit()

            # Track request starts so pacing is enforced between attempts.
            self.last_request_time = time.monotonic()

            try:
                response = self.session.get(
                    url,
                    params=params,
                    timeout=self.timeout
                )

                response.raise_for_status()

                return response

            except (
                requests.exceptions.Timeout,
                requests.exceptions.ConnectionError
            ) as error:
                logger.warning(
                    "%s on attempt %s/%s",
                    type(error).__name__,
                    attempt + 1,
                    self.max_retries + 1
                )
                if attempt == self.max_retries:
                    raise

                delay = self._get_retry_delay(attempt)

            except requests.exceptions.HTTPError as error:
                status_code = error.response.status_code

                logger.warning(
                    "HTTP %s on attempt %s/%s",
                    status_code,
                    attempt + 1,
                    self.max_retries + 1
                )

                if (
                    status_code not in RETRYABLE_STATUS_CODES
                    or attempt == self.max_retries
                ):
                    raise

                delay = self._get_retry_delay(attempt)

            except requests.exceptions.RequestException:
                raise

            logger.info(
                "Retrying request in %.2f seconds",
                delay
            )

            time.sleep(delay)

    def fetch_page(
        self,
        country: str,
        page: int,
        params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        """
        Fetch one page from the Adzuna job-search API.
        """
        if not isinstance(country, str) or not country.strip():
            raise ValueError(
                "'country' must be  a non-empty string."
            )

        if (
            isinstance(page, bool)
            or not isinstance(page, int)
            or page <= 0
        ):
            raise ValueError(
                "'page' must be a positive integer"
            )

        country = country.strip().lower()

        url = f"{self.base_url}/jobs/{country}/search/{page}"

        # Copy caller parameters so this method never mutates their dictionary.
        request_params = dict(params or {})

        # Credentials come from application settings, not caller input.
        request_params.update(
            {
                "app_id": self.app_id,
                "app_key": self.app_key
            }
        )

        logger.info(
            "Requesting Adzuna jobs: country=%s, page=%s",
            country,
            page
        )

        response = self._request_with_retries(
            url=url,
            params=request_params
        )

        try:
            data = response.json()

        except requests.exceptions.JSONDecodeError as error:
            raise ValueError(
                "Adzuna response is not valid JSON"
            ) from error

        if not isinstance(data, dict):
            raise TypeError(
                "Adzuna response must be a JSON object (dictionary)"
            )

        return data

    def close(self) -> None:
        """
        Close the HTTP session and its connection pool.
        """
        self.session.close()

    # Enable context-manager usage so the HTTP session is closed automatically.
    def __enter__(self) -> "AdzunaClient":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()
