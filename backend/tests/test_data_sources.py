import json

import pytest

from backend import data_sources as sources


def test_save_and_load_local_json(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path))
    path = sources.save_local_json([{"id": "1"}], "crime.json")
    assert path.exists()
    assert sources.load_local_json("crime.json") == [{"id": "1"}]


def test_load_crime_records_prefers_local_in_auto(tmp_path, monkeypatch, mocker):
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DATA_SOURCE", "auto")
    (tmp_path / sources.CRIME_LOCAL_FILENAME).write_text(
        json.dumps([{"id": "local"}]), encoding="utf-8"
    )
    s3 = mocker.patch.object(sources, "_download_s3")
    api = mocker.patch.object(sources, "_fetch_crimes_from_api")
    assert sources.load_crime_records() == [{"id": "local"}]
    s3.assert_not_called()
    api.assert_not_called()


def test_load_crime_records_auto_falls_back_to_api(tmp_path, monkeypatch, mocker):
    monkeypatch.setenv("LOCAL_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("DATA_SOURCE", "auto")
    mocker.patch.object(sources, "_download_s3", return_value=None)
    mocker.patch.object(
        sources, "_fetch_crimes_from_api", return_value=[{"id": "api"}]
    )
    assert sources.load_crime_records() == [{"id": "api"}]


def test_load_crime_records_s3_only(monkeypatch, mocker):
    monkeypatch.setenv("DATA_SOURCE", "s3")
    mocker.patch.object(sources, "_download_s3", return_value=[{"id": "s3"}])
    api = mocker.patch.object(sources, "_fetch_crimes_from_api")
    assert sources.load_crime_records() == [{"id": "s3"}]
    api.assert_not_called()


def test_load_poi_records_api(monkeypatch, mocker):
    monkeypatch.setenv("DATA_SOURCE", "api")
    mocker.patch.object(sources, "_fetch_pois_from_api", return_value=[{"id": 1}])
    assert sources.load_poi_records() == [{"id": 1}]


def test_unknown_data_source_raises(monkeypatch):
    monkeypatch.setenv("DATA_SOURCE", "redis")
    with pytest.raises(ValueError, match="Unknown DATA_SOURCE"):
        sources.load_crime_records()


def test_crime_fetch_limit_validation(monkeypatch):
    monkeypatch.setenv("CRIME_FETCH_LIMIT", "0")
    with pytest.raises(ValueError):
        sources.crime_fetch_limit()
