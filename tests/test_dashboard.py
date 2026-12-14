"""Renders the Streamlit app headlessly (no browser) against a built serving database."""

from pathlib import Path

import pytest

pytest.importorskip("streamlit")
from streamlit.testing.v1 import AppTest

pytestmark = pytest.mark.dbt
APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")


def test_dashboard_renders_without_errors(built_settings, monkeypatch):
    monkeypatch.setenv("SERVING_DB", str(built_settings.serving_path))
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception
    assert [t.label for t in at.tabs] == ["Overview", "Lines", "Stations", "Unusual days", "Data quality"]
    assert len(at.metric) == 4
    assert "synthetic" in at.warning[0].value


def test_dashboard_explains_missing_database(tmp_path, monkeypatch):
    monkeypatch.setenv("SERVING_DB", str(tmp_path / "nothing.duckdb"))
    at = AppTest.from_file(APP, default_timeout=60).run()
    assert "No serving database" in at.error[0].value
