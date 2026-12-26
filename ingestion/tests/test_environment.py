"""Checkpoint 1 smoke tests verifying Python 3.12 runtime and core dependencies."""

import sys
from pathlib import Path

import certifi
import confluent_kafka
import lxml.etree
import prometheus_client
import pydantic
import pydantic_settings
import structlog
import tenacity

import rail_ingest


def test_python_version_is_3_12() -> None:
    assert sys.version_info[:2] == (3, 12)


def test_package_version() -> None:
    assert rail_ingest.__version__ == "0.1.0"


def test_runtime_dependencies_importable() -> None:
    modules = (
        confluent_kafka,
        certifi,
        lxml.etree,
        pydantic,
        pydantic_settings,
        structlog,
        tenacity,
        prometheus_client,
    )
    assert all(module is not None for module in modules)


def test_certifi_ca_bundle_exists() -> None:
    ca_path = Path(certifi.where())
    assert ca_path.is_file()
    assert ca_path.stat().st_size > 0
