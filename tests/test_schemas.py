"""
Unit tests for Pydantic schema validation.

These tests verify our input validation boundaries, specifically:
- SSRF prevention (restricting URL schemes to http/https)
- Concurrency and request count boundary limits
- Default value assignment
"""

import pytest
from pydantic import ValidationError

from src.orchestrator.models.schemas import TestConfigCreate, HttpMethod


def test_valid_test_config_creation():
    """Verify that a valid config parses successfully with correct types and defaults."""
    config = TestConfigCreate(
        name="Valid test config",
        target_url="https://api.example.com/health",
        total_requests=5000,
        concurrency=100
    )
    assert config.name == "Valid test config"
    assert str(config.target_url) == "https://api.example.com/health"
    assert config.total_requests == 5000
    assert config.concurrency == 100
    assert config.method == HttpMethod.GET
    assert config.timeout_seconds == 10.0
    assert config.duration_seconds is None


def test_ssrf_prevention_schemes():
    """Verify that only http and https URL schemes are allowed to prevent SSRF."""
    # Invalid schemes
    bad_urls = [
        "file:///etc/passwd",
        "ftp://example.com/files",
        "gopher://example.com",
        "tftp://example.com",
        "mongodb://localhost:27017",
    ]
    for url in bad_urls:
        with pytest.raises(ValidationError) as exc_info:
            TestConfigCreate(
                name="SSRF Attempt",
                target_url=url,
                total_requests=100,
                concurrency=10
            )
        assert "Only http:// and https:// URLs are allowed" in str(exc_info.value)


def test_concurrency_bounds():
    """Verify concurrency constraints (min 1, max 10000)."""
    # Under minimum
    with pytest.raises(ValidationError) as exc_info:
        TestConfigCreate(
            name="Too low concurrency",
            target_url="https://example.com",
            total_requests=100,
            concurrency=0
        )
    assert "Input should be greater than or equal to 1" in str(exc_info.value)

    # Over maximum
    with pytest.raises(ValidationError) as exc_info:
        TestConfigCreate(
            name="Too high concurrency",
            target_url="https://example.com",
            total_requests=100,
            concurrency=15000
        )
    assert "Input should be less than or equal to 10000" in str(exc_info.value)


def test_total_requests_bounds():
    """Verify total request count constraints (min 1, max 1000000)."""
    # Under minimum
    with pytest.raises(ValidationError) as exc_info:
        TestConfigCreate(
            name="Too few requests",
            target_url="https://example.com",
            total_requests=0,
            concurrency=5
        )
    assert "Input should be greater than or equal to 1" in str(exc_info.value)

    # Over maximum
    with pytest.raises(ValidationError) as exc_info:
        TestConfigCreate(
            name="Too many requests",
            target_url="https://example.com",
            total_requests=2_000_000,
            concurrency=50
        )
    assert "Input should be less than or equal to 1000000" in str(exc_info.value)
