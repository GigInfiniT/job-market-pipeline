from unittest.mock import Mock

import pytest

from job_market_pipeline.extract.job_extractor import JobExtractor


@pytest.fixture
def mock_client():
    """Provide a fake Adzuna client for each test."""
    return Mock()


@pytest.fixture
def extractor(mock_client):
    """Create an extractor with a small page size for testing."""
    return JobExtractor(
        client=mock_client,
        countries=["gb"],
        roles=["data engineer"],
        results_per_page=2,
        max_pages=3
    )


@pytest.mark.parametrize(
    "settings",
    [
        {"countries": []},
        {"countries": ["gb", ""]},
        {"countries": ["gb", "   "]},
        {"countries": ["gb", None]},
        {"countries": ["gb", 123]},
        {"countries": "gb"},
        {"roles": []},
        {"roles": ["data engineer", ""]},
        {"roles": ["data engineer", "   "]},
        {"roles": ["data engineer", None]},
        {"roles": ["data engineer", 123]},
        {"roles": "data engineer"},
        {"results_per_page": 0},
        {"results_per_page": -1},
        {"results_per_page": True},
        {"results_per_page": 2.5},
        {"max_pages": 0},
        {"max_pages": -1},
        {"max_pages": False},
        {"max_pages": 1.5}
    ]
)
def test_rejects_invalid_configuration(mock_client, settings):
    """Reject empty search settings and invalid pagination limits."""
    base = {
        "client": mock_client,
        "countries": ["gb"],
        "roles": ["data engineer"]
    }

    with pytest.raises(ValueError):
        JobExtractor(**(base | settings))

def test_normalizes_countries_and_roles(mock_client):
    """Normalize search values and remove duplicates."""
    extractor = JobExtractor(
        client=mock_client,
        countries=[" GB ", "US", "us"],
        roles=[" Data Engineer ", "DATA ANALYST", "data analyst"]
    )

    assert extractor.countries == ["gb", "us"]
    assert extractor.roles == ["data engineer", "data analyst"]

def test_extract_uses_normalized_configuration(mock_client):
    """Pass normalized search values to the API client."""
    extractor = JobExtractor(
        client=mock_client,
        countries=[" GB "],
        roles=[" Data Engineer "],
        results_per_page=2,
        max_pages=1
    )
    mock_client.fetch_page.return_value = {
        "count": 1,
        "results": [{"id": "101"}]
    }

    list(extractor.extract())

    mock_client.fetch_page.assert_called_once_with(
        country="gb",
        page=1,
        params={
            "what": "data engineer",
            "results_per_page": 2
        }
    )


def test_calculate_pages(extractor):
    """Calculate pages correctly and respect the configured limit."""
    assert extractor._calculate_pages(0) == 0
    assert extractor._calculate_pages(1) == 1
    assert extractor._calculate_pages(4) == 2
    assert extractor._calculate_pages(5) == 3
    assert extractor._calculate_pages(20) == 3


def test_calculate_pages_without_limit(mock_client):
    """Allow unrestricted pagination when max_pages is None."""
    extractor = JobExtractor(
        client=mock_client,
        countries=["gb"],
        roles=["data engineer"],
        results_per_page=2,
        max_pages=None
    )

    assert extractor._calculate_pages(9) == 5


def test_prepare_jobs_adds_metadata_without_mutating_source(extractor):
    """Enrich valid jobs while preserving the original API response."""
    original_job = {"id": "101", "title": "Data Engineer"}
    response = {"results": [original_job]}

    jobs = extractor._prepare_jobs(
        response=response,
        country="gb",
        role="data engineer",
        ingested_at="2026-10-09T10:00:00+00:00"
    )

    assert len(jobs) == 1
    assert jobs[0]["id"] == "101"
    assert jobs[0]["title"] == "Data Engineer"
    assert jobs[0]["search_country"] == "gb"
    assert jobs[0]["search_role"] == "data engineer"
    assert jobs[0]["ingested_at"] == "2026-10-09T10:00:00+00:00"

    # The original dictionary must remain unchanged.
    assert original_job == {"id": "101", "title": "Data Engineer"}
    assert jobs[0] is not original_job


def test_prepare_jobs_skips_malformed_records(extractor, caplog):
    """Skip invalid records without discarding valid jobs."""
    response = {
        "results": [
            {"id": "101"},
            None,
            "invalid",
            {"id": "102"}
        ]
    }

    jobs = extractor._prepare_jobs(
        response=response,
        country="gb",
        role="data engineer",
        ingested_at="2026-10-09T10:00:00+00:00"
    )

    assert [job["id"] for job in jobs] == ["101", "102"]
    assert caplog.text.count("Skipping malformed job") == 2


@pytest.mark.parametrize(
    "response, error",
    [
        ({}, ValueError),
        ({"results": None}, TypeError),
        ({"results": "invalid"}, TypeError)
    ]
)
def test_prepare_jobs_rejects_invalid_response(extractor, response, error):
    """Reject missing or incorrectly structured results."""
    with pytest.raises(error):
        extractor._prepare_jobs(
            response=response,
            country="gb",
            role="data engineer",
            ingested_at="2026-10-09T10:00:00+00:00"
        )


def test_extracts_multiple_pages(extractor, mock_client):
    """Fetch each page once and yield jobs in separate batches."""
    mock_client.fetch_page.side_effect = [
        {
            "count": 5,
            "results": [{"id": "1"}, {"id": "2"}],
        },
        {
            "results": [{"id": "3"}, {"id": "4"}],
        },
        {
            "results": [{"id": "5"}]
        }
    ]

    batches = list(extractor.extract())

    assert len(batches) == 3
    assert [len(batch) for batch in batches] == [2, 2, 1]
    assert [job["id"] for batch in batches for job in batch] == [
        "1", "2", "3", "4", "5"
    ]

    assert mock_client.fetch_page.call_count == 3

    pages = [
        call.kwargs["page"]
        for call in mock_client.fetch_page.call_args_list
    ]
    assert pages == [1, 2, 3]

    # Every job in the same extraction run shares one timestamp.
    timestamps = {
        job["ingested_at"]
        for batch in batches
        for job in batch
    }
    assert len(timestamps) == 1


def test_respects_max_pages(extractor, mock_client):
    """Stop at the configured page limit even if more jobs exist."""
    mock_client.fetch_page.side_effect = [
        {"count": 100, "results": [{"id": "1"}]},
        {"results": [{"id": "2"}]},
        {"results": [{"id": "3"}]}
    ]

    batches = list(extractor.extract())

    assert len(batches) == 3
    assert mock_client.fetch_page.call_count == 3


def test_zero_results_does_not_fetch_more_pages(extractor, mock_client):
    """Return no batches when Adzuna reports zero matching jobs."""
    mock_client.fetch_page.return_value = {
        "count": 0,
        "results": []
    }

    assert list(extractor.extract()) == []
    mock_client.fetch_page.assert_called_once()


def test_zero_count_with_jobs_raises_error(extractor, mock_client):
    """Detect contradictory result counts instead of losing data."""
    mock_client.fetch_page.return_value = {
        "count": 0,
        "results": [{"id": "1"}]
    }

    with pytest.raises(ValueError, match="zero results"):
        list(extractor.extract())


@pytest.mark.parametrize("count", [None, -1, True, "10", 2.5])
def test_invalid_result_count_raises_error(
    extractor, mock_client, count
):
    """Reject invalid result counts returned by Adzuna."""
    mock_client.fetch_page.return_value = {
        "count": count,
        "results": []
    }

    with pytest.raises(ValueError, match="invalid result count"):
        list(extractor.extract())


def test_missing_count_raises_error(extractor, mock_client):
    """Reject an API response without its required result count."""
    mock_client.fetch_page.return_value = {
        "results": [{"id": "1"}]
    }

    with pytest.raises(ValueError, match="missing 'count'"):
        list(extractor.extract())


def test_empty_first_page_stops_search(extractor, mock_client):
    """Stop when the first page contains no records."""
    mock_client.fetch_page.return_value = {
        "count": 10,
        "results": []
    }

    assert list(extractor.extract()) == []
    mock_client.fetch_page.assert_called_once()


def test_empty_later_page_stops_pagination(extractor, mock_client):
    """Stop requesting pages when Adzuna returns an empty page."""
    mock_client.fetch_page.side_effect = [
        {"count": 6, "results": [{"id": "1"}]},
        {"results": []}
    ]

    batches = list(extractor.extract())

    assert len(batches) == 1
    assert mock_client.fetch_page.call_count == 2


def test_all_malformed_first_page_continues(extractor, mock_client):
    """Continue to page 2 when all page-1 records are invalid."""
    mock_client.fetch_page.side_effect = [
        {"count": 4, "results": [None, "invalid"]},
        {"results": [{"id": "3"}, {"id": "4"}]}
    ]

    batches = list(extractor.extract())

    assert len(batches) == 1
    assert [job["id"] for job in batches[0]] == ["3", "4"]
    assert mock_client.fetch_page.call_count == 2


def test_all_malformed_later_page_continues(extractor, mock_client):
    """Skip a malformed page without stopping subsequent pagination."""
    mock_client.fetch_page.side_effect = [
        {"count": 6, "results": [{"id": "1"}]},
        {"results": [None, "invalid"]},
        {"results": [{"id": "5"}]}
    ]

    batches = list(extractor.extract())

    assert [job["id"] for batch in batches for job in batch] == [
        "1", "5"
    ]
    assert mock_client.fetch_page.call_count == 3


def test_fetch_failure_propagates(extractor, mock_client):
    """Allow API failures to reach the caller rather than hiding them."""
    mock_client.fetch_page.side_effect = ConnectionError(
        "API connection failed"
    )

    with pytest.raises(ConnectionError, match="API connection failed"):
        list(extractor.extract())


def test_extracts_all_country_role_combinations(mock_client):
    """Run one search for every configured country and role."""
    extractor = JobExtractor(
        client=mock_client,
        countries=["gb", "us"],
        roles=["data engineer", "data analyst"],
        results_per_page=2,
        max_pages=1
    )

    mock_client.fetch_page.return_value = {
        "count": 1,
        "results": [{"id": "101"}]
    }

    batches = list(extractor.extract())

    assert len(batches) == 4
    assert mock_client.fetch_page.call_count == 4

    combinations = {
        (batch[0]["search_country"], batch[0]["search_role"])
        for batch in batches
    }

    assert combinations == {
        ("gb", "data engineer"),
        ("gb", "data analyst"),
        ("us", "data engineer"),
        ("us", "data analyst")
    }
