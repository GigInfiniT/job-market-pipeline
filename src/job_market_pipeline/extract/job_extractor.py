import logging
import math
from datetime import datetime, timezone
from typing import Any, Iterator

from job_market_pipeline.client.adzuna_client import AdzunaClient


logger = logging.getLogger(__name__)


class JobExtractor:
    """
    Extract job data from Adzuna in page-sized batches.
    """

    def __init__(
        self,
        client: AdzunaClient,
        countries: list[str],
        roles: list[str],
        results_per_page: int = 50,
        max_pages: int | None = 5
    ) -> None:
        if not countries:
            raise ValueError("'countries' must not be empty")

        if not roles:
            raise ValueError("'roles' must not be empty")

        # Reject booleans because Python treats bool as a subclass of int
        if (
            isinstance(results_per_page, bool)
            or not isinstance(results_per_page, int)
            or results_per_page <= 0
        ):
            raise ValueError(
                "'results_per_page' must be a positive integer"
            )

        if (
            max_pages is not None
            and (
                isinstance(max_pages, bool)
                or not isinstance(max_pages, int)
                or max_pages <= 0
            )
        ):
            raise ValueError(
                "'max_pages' must be a positive integer or None"
            )

        # Store the validated configuration and API client for use across extractor methods.
        self.client = client
        self.countries = countries
        self.roles = roles
        self.results_per_page = results_per_page
        self.max_pages = max_pages

    def _calculate_pages(self, total_results: int) -> int:
        """
        Calculate the number of pages to fetch based on Adzuna's reported result count and the configured page limit.
        """

        # Zero matching jobs means there are no pages to fetch.
        # Negative counts are rejected by _extract_search().
        if total_results == 0:
            return 0

        # Include the last page even when it contains fewer jobs.
        total_pages = math.ceil(
            total_results / self.results_per_page
        )

        # Enforce safety cap without requesting unnecessary pages.
        if self.max_pages is not None:
            return min(total_pages, self.max_pages)

        # None means pagination is not limited by our configuration.
        return total_pages

    def _prepare_jobs(
        self,
        response: dict[str, Any],
        country: str,
        role: str,
        ingested_at: str
    ) -> list[dict[str, Any]]:
        """
        Validate and enrich one page of extracted jobs.
        """
        # A missing key indicates an unexpected API response, not
        # a valid page containing zero jobs.
        if "results" not in response:
            raise ValueError(
                "Adzuna response is missing 'results'"
            )

        page_jobs = response["results"]

        if not isinstance(page_jobs, list):
            raise TypeError(
                "Adzuna 'results' must be a list"
            )

        prepared_jobs: list[dict[str, Any]] = []

        # Skip malformed records without discarding valid jobs in the same page.
        for index, job in enumerate(page_jobs, start=1):
            if not isinstance(job, dict):
                logger.warning(
                    "Skipping malformed job: country=%s, role=%s, record=%s, received=%s",
                    country,
                    role,
                    index,
                    type(job).__name__
                )
                continue

            # Copy the API record so enrichment does not mutate
            # the original response data.
            enriched_job = dict(job)

            # Record how and when our pipeline discovered the job.
            # These are pipeline metadata, not Adzuna job fields.
            enriched_job["search_country"] = country
            enriched_job["search_role"] = role
            enriched_job["ingested_at"] = ingested_at

            prepared_jobs.append(enriched_job)

        return prepared_jobs

    def _extract_search(
        self,
        country: str,
        role: str,
        ingested_at: str
    ) -> Iterator[list[dict[str, Any]]]:
        """
        Yield page-sized batches for one country and role.
        """

        logger.info(
            "Starting extraction: country=%s, role=%s",
            country,
            role
        )

        params = {
            "what": role,
            "results_per_page": self.results_per_page
        }

        # Fetch page 1 once because it provides both the result
        # count for pagination and the first batch of jobs.
        first_page = self.client.fetch_page(
            country=country,
            page=1,
            params=params
        )

        # Missing count must not be interpreted as zero matches.
        if "count" not in first_page:
            raise ValueError(
                "Adzuna response is missing 'count'"
            )

        total_results = first_page["count"]

        if (
            isinstance(total_results, bool)
            or not isinstance(total_results, int)
            or total_results < 0
        ):
            raise ValueError(
                "Adzuna response contains an invalid result count"
            )

        pages_to_fetch = self._calculate_pages(total_results)

        # Validate and enrich page 1 before yielding it.
        first_batch = self._prepare_jobs(
            response=first_page,
            country=country,
            role=role,
            ingested_at=ingested_at
        )

        # A zero result count must not contradict the returned jobs.
        # Raise an error rather than silently discarding data.
        if pages_to_fetch == 0:
            if first_page["results"]:
                raise ValueError(
                    "Adzuna reported zero results but returned jobs."
                )
            return

        logger.info(
            "Adzuna reports %s results for country=%s, role=%s "
            "fetching up to %s page(s)",
            total_results,
            country,
            role,
            pages_to_fetch
        )

        # Adzuna returned no records on page 1.
        # There is nothing to paginate, so stop this search.
        if not first_page["results"]:
            logger.info(
                "No results returned: country=%s, role=%s, page=1; "
                "stopping pagination",
                country,
                role
            )
            return

        # Adzuna returned records, but all were rejected.
        # Do not terminate the search; later pages may contain valid jobs.
        if not first_batch:
            logger.warning(
                "All job records rejected: country=%s, role=%s, page=1",
                country,
                role
            )

        else:
            logger.info(
                "Extracted batch: country=%s, role=%s, page=1, jobs=%s",
                country,
                role,
                len(first_batch)
            )

            # Yield a completed page immediately instead of accumulating
            # all pages in memory.
            yield first_batch

        # Page 1 has already been fetched and processed.
        for page in range(2, pages_to_fetch + 1):
            response = self.client.fetch_page(
                country=country,
                page=page,
                params=params
            )
            batch = self._prepare_jobs(
                response=response,
                country=country,
                role=role,
                ingested_at=ingested_at
            )

            # Adzuna returned no records. Stop pagination.
            if not response["results"]:
                logger.info(
                    "No results returned: country=%s, role=%s, page=%s; "
                    "stopping pagination",
                    country,
                    role,
                    page
                )
                break

            # Adzuna returned records, but all were rejected.
            # Skip this batch and try the next page.
            if not batch:
                logger.warning(
                    "All job records rejected: country=%s, role=%s, page=%s",
                    country,
                    role,
                    page
                )
                continue

            logger.info(
                "Extracted batch: country=%s, role=%s, page=%s, jobs=%s",
                country,
                role,
                page,
                len(batch)
            )

            yield batch

    def extract(
            self
    ) -> Iterator[list[dict[str, Any]]]:
        """
        Yield job batches across all configured countries and roles.
        """

        # Create one UTC timestamp for the entire extraction run
        ingested_at = datetime.now(timezone.utc).isoformat()

        for country in self.countries:
            for role in self.roles:
                # Forward each batch directly to the caller.
                yield from self._extract_search(
                    country=country,
                    role=role,
                    ingested_at=ingested_at
                )
