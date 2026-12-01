"""
Raw data source resolution for ETL when S3 may be unavailable.

DATA_SOURCE:
  auto  - local file → S3 → API (default)
  api   - fetch live APIs and refresh local cache
  local - read data/local only
  s3    - S3 only
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import Any, Callable

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LOCAL_DIR = PROJECT_ROOT / "data" / "local"
CRIME_LOCAL_FILENAME = "historical_crime_full.json"
POI_LOCAL_FILENAME = "gainesville_pois.json"
S3_CRIME_PATH = "raw/crime/historical_crime_full.json"
S3_POI_PATH = "raw/crime/gainesville_pois.json"


def local_data_dir() -> Path:
    configured = os.getenv("LOCAL_DATA_DIR")
    return Path(configured) if configured else DEFAULT_LOCAL_DIR


def resolve_data_source() -> str:
    return (os.getenv("DATA_SOURCE") or "auto").strip().lower()


def crime_fetch_limit() -> int | None:
    raw = os.getenv("CRIME_FETCH_LIMIT")
    if raw in (None, ""):
        return None
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError("CRIME_FETCH_LIMIT must be an integer") from exc
    if value <= 0:
        raise ValueError("CRIME_FETCH_LIMIT must be > 0")
    return value


def local_path(filename: str) -> Path:
    return local_data_dir() / filename


def save_local_json(records: list[dict[str, Any]], filename: str) -> Path:
    path = local_path(filename)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(records), encoding="utf-8")
    logger.info("Saved %s records to %s", len(records), path)
    return path


def load_local_json(filename: str) -> list[dict[str, Any]] | None:
    path = local_path(filename)
    if not path.exists():
        logger.warning("Local data file missing: %s", path)
        return None
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, list):
        raise ValueError(f"Local data file must be a JSON list: {path}")
    logger.info("Loaded %s records from %s", len(payload), path)
    return payload


def _download_s3(path: str) -> list[dict[str, Any]] | None:
    try:
        from backend.s3_utils import download_data
    except ImportError:  # pragma: no cover
        from s3_utils import download_data  # type: ignore
    try:
        return download_data(path)
    except Exception as exc:
        logger.warning("S3 download failed for %s: %s", path, exc)
        return None


def _fetch_crimes_from_api() -> list[dict[str, Any]] | None:
    try:
        from backend.ingestion.ingest_historical import fetch_historical_crimes
    except ImportError:  # pragma: no cover
        from ingestion.ingest_historical import fetch_historical_crimes  # type: ignore

    records = fetch_historical_crimes(limit=crime_fetch_limit())
    if not records:
        return None
    save_local_json(records, CRIME_LOCAL_FILENAME)
    return records


def _fetch_pois_from_api() -> list[dict[str, Any]] | None:
    try:
        from backend.ingestion.ingest_osm import fetch_gainesville_pois
    except ImportError:  # pragma: no cover
        from ingestion.ingest_osm import fetch_gainesville_pois  # type: ignore

    records = fetch_gainesville_pois()
    if not records:
        return None
    save_local_json(records, POI_LOCAL_FILENAME)
    return records


def _load_with_fallback(
    *,
    filename: str,
    s3_path: str,
    fetch_api: Callable[[], list[dict[str, Any]] | None],
    label: str,
) -> list[dict[str, Any]] | None:
    source = resolve_data_source()
    logger.info("Resolving %s data with DATA_SOURCE=%s", label, source)

    if source == "local":
        return load_local_json(filename)
    if source == "api":
        return fetch_api()
    if source == "s3":
        return _download_s3(s3_path)

    if source != "auto":
        raise ValueError(
            f"Unknown DATA_SOURCE={source!r}. Use auto|api|local|s3."
        )

    local = load_local_json(filename)
    if local is not None:
        return local

    s3_data = _download_s3(s3_path)
    if s3_data is not None:
        try:
            save_local_json(s3_data, filename)
        except Exception as exc:
            logger.warning("Could not cache S3 %s locally: %s", label, exc)
        return s3_data

    logger.info("S3 unavailable for %s; falling back to API", label)
    return fetch_api()


def load_crime_records() -> list[dict[str, Any]] | None:
    """Load raw crime records for the Kafka producer."""
    return _load_with_fallback(
        filename=CRIME_LOCAL_FILENAME,
        s3_path=S3_CRIME_PATH,
        fetch_api=_fetch_crimes_from_api,
        label="crime",
    )


def load_poi_records() -> list[dict[str, Any]] | None:
    """Load raw POI records for Neo4j POI ETL."""
    return _load_with_fallback(
        filename=POI_LOCAL_FILENAME,
        s3_path=S3_POI_PATH,
        fetch_api=_fetch_pois_from_api,
        label="poi",
    )
