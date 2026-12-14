from __future__ import annotations

import shutil
from datetime import date
from pathlib import Path

import pytest

from seoul_pipeline import pipeline
from seoul_pipeline.config import load_settings
from seoul_pipeline.sources import synthetic

needs_dbt = pytest.mark.skipif(shutil.which("dbt") is None, reason="dbt is not installed")


@pytest.fixture
def settings(tmp_path: Path):
    return load_settings(data_dir=tmp_path / "data", min_rows_per_day=500)


@pytest.fixture
def clean_day():
    return synthetic.generate_day(date(2025, 11, 3))


@pytest.fixture(scope="session")
def built_settings(tmp_path_factory):
    """A warehouse built once for the whole session: 70 synthetic days, dbt build, publish."""
    if shutil.which("dbt") is None:
        pytest.skip("dbt is not installed")
    s = load_settings(data_dir=tmp_path_factory.mktemp("built") / "data")
    result = pipeline.backfill(date(2025, 9, 1), date(2025, 11, 9), "synthetic", s)
    assert result["rejected"] == []
    return s
