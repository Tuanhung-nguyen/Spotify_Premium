"""Unit tests cho Spotify Data Lakehouse pipeline (CI/CD)."""

import importlib.util
import io
import json
import sys
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = Path(__file__).resolve().parent.parent


def load_module(name: str, rel_path: str):
    """Nạp module Python theo đường dẫn tương đối để test độc lập."""
    spec = importlib.util.spec_from_file_location(name, ROOT_DIR / rel_path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# Nạp các module cần test
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

lambda_mod = load_module("spotify_ingest_handler", "lambda/spotify_ingest_handler.py")
migrate_mod = load_module("migrate_to_s3", "src/migrate_to_s3.py")


def test_build_s3_bronze_key_hive_partition():
    """Đảm bảo S3 key tuân thủ phân vùng Hive year=/month=/day=."""
    dt = datetime(2026, 12, 15, 0, 5, 30, tzinfo=timezone.utc)
    key = lambda_mod.build_s3_bronze_key(dt, "20261215_000530")
    assert key == "bronze/personal/year=2026/month=12/day=15/personal_20261215_000530.json"


def test_migrate_build_s3_key_variants():
    """Kiểm tra mapping S3 key cho personal, album_catalog và file lạ."""
    assert (
        migrate_mod.build_s3_key("personal_20260828_030548.json")
        == "bronze/personal/year=2026/month=08/day=28/personal_20260828_030548.json"
    )
    assert (
        migrate_mod.build_s3_key("album_catalog_20260923_065837.json")
        == "bronze/albums/album_catalog_20260923_065837.json"
    )
    assert migrate_mod.build_s3_key("random_notes.txt") is None


def test_http_retry_succeeds_after_503():
    """Giả lập Spotify trả 503 Turnstile Unavailable lần 1, thành công ở lần 2."""
    http_503 = urllib.error.HTTPError(
        url="https://api.spotify.com/v1/me/player/recently-played",
        code=503,
        msg="Service Unavailable",
        hdrs=None,
        fp=io.BytesIO(b"Turnstile Unavailable"),
    )

    ok_resp = MagicMock()
    ok_resp.read.return_value = json.dumps({"items": [{"id": "trk_1"}]}).encode("utf-8")
    ok_resp.__enter__ = lambda s: s
    ok_resp.__exit__ = lambda s, *args: None

    with (
        patch("urllib.request.urlopen", side_effect=[http_503, ok_resp]) as mock_open,
        patch("time.sleep") as mock_sleep,
    ):
        result = lambda_mod.http_request_with_retry(
            "https://api.spotify.com/v1/me/player/recently-played",
            max_retries=3,
            base_delay=1.0,
        )

    assert result == {"items": [{"id": "trk_1"}]}
    assert mock_open.call_count == 2
    mock_sleep.assert_called_once_with(1.0)


def test_http_retry_does_not_retry_on_401():
    """Lỗi 401 Unauthorized phải fail ngay lập tức, không retry vô ích."""
    http_401 = urllib.error.HTTPError(
        url="https://api.spotify.com/v1/me/player/recently-played",
        code=401,
        msg="Unauthorized",
        hdrs=None,
        fp=io.BytesIO(b"Invalid access token"),
    )

    with (
        patch("urllib.request.urlopen", side_effect=http_401) as mock_open,
        pytest.raises(RuntimeError, match="HTTP 401"),
    ):
        lambda_mod.http_request_with_retry(
            "https://api.spotify.com/v1/me/player/recently-played",
            max_retries=3,
        )

    assert mock_open.call_count == 1


@pytest.mark.parametrize(
    "trigger_flag, expected_dbx_calls",
    [
        (False, 0),
        (True, 1),
    ],
)
def test_lambda_handler_respects_eventbridge_trigger_flag(monkeypatch, trigger_flag, expected_dbx_calls):
    """Kiểm tra cờ trigger_databricks từ EventBridge quyết định việc gọi Databricks Job."""
    monkeypatch.setenv("SPOTIFY_CLIENT_ID", "cid")
    monkeypatch.setenv("SPOTIFY_CLIENT_SECRET", "csec")
    monkeypatch.setenv("SPOTIFY_REFRESH_TOKEN", "rtok")
    monkeypatch.setenv("AWS_S3_BUCKET", "hung-spotify-pre")
    monkeypatch.setenv("DATABRICKS_HOST", "https://dbc-test.cloud.databricks.com")
    monkeypatch.setenv("DATABRICKS_TOKEN", "dapi_test")
    monkeypatch.setenv("DATABRICKS_JOB_ID", "517291405198661")

    mock_s3 = MagicMock()
    with (
        patch.object(lambda_mod, "get_spotify_access_token", return_value="acc_tok"),
        patch.object(lambda_mod, "fetch_recently_played", return_value={"items": [{"track": {"id": "1"}}]}),
        patch.object(lambda_mod.boto3, "client", return_value=mock_s3),
        patch.object(lambda_mod, "trigger_databricks_job", return_value={"run_id": 999}) as mock_dbx,
    ):
        resp = lambda_mod.lambda_handler({"trigger_databricks": trigger_flag}, None)

    assert resp["statusCode"] == 200
    body = json.loads(resp["body"])
    assert body["record_count"] == 1
    assert mock_s3.put_object.call_count == 1
    assert mock_dbx.call_count == expected_dbx_calls
