"""Demo mode: the dashboard runs from the committed Parquet snapshot, without SQL Server."""
from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from dashboard import data

APP = str(Path(__file__).resolve().parents[1] / "dashboard" / "app.py")


def _frames() -> dict[str, pd.DataFrame]:
    return {name: pd.DataFrame({"x": [1, 2]}) for name in data.LOADERS}


def test_snapshot_round_trip(tmp_path):
    meta = data.save_snapshot(_frames(), tmp_path)
    assert meta["rows"]["sales"] == 2
    assert data.snapshot_meta(tmp_path)["exported_at"] == meta["exported_at"]
    loaded = data.load_snapshot(tmp_path)
    assert set(loaded) == set(data.LOADERS)
    assert loaded["runs"]["x"].tolist() == [1, 2]


def test_auto_mode_falls_back_to_snapshot(tmp_path, monkeypatch):
    data.save_snapshot(_frames(), tmp_path)

    def unreachable(*_args, **_kwargs):
        raise ConnectionError("SQL Server is not running")

    monkeypatch.setitem(data.LOADERS, "sales", unreachable)
    frames, source = data.load_all("auto", tmp_path)
    assert source == "snapshot"
    assert len(frames["sales"]) == 2
    with pytest.raises(ConnectionError):
        data.load_all("warehouse", tmp_path)


def test_auto_mode_without_snapshot_reraises(tmp_path, monkeypatch):
    def unreachable(*_args, **_kwargs):
        raise ConnectionError("down")

    monkeypatch.setitem(data.LOADERS, "sales", unreachable)
    with pytest.raises(ConnectionError):
        data.load_all("auto", tmp_path / "empty")


def test_invalid_mode():
    with pytest.raises(ValueError):
        data.load_all("cloud")


@pytest.mark.skipif(data.snapshot_meta() is None, reason="no committed snapshot")
def test_app_renders_from_committed_snapshot(monkeypatch):
    from streamlit.testing.v1 import AppTest

    monkeypatch.setenv("DASHBOARD_MODE", "snapshot")
    at = AppTest.from_file(APP, default_timeout=120).run()
    assert not at.exception
    assert any("Demo mode" in info.value for info in at.info)
    labels = {metric.label: metric.value for metric in at.metric}
    assert labels["Revenue (R$)"].endswith("M")
