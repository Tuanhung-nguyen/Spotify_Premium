"""
AWS Lambda Handler: Spotify Bronze Ingestion -> AWS S3 -> Trigger Databricks Job.

Thiết kế tối ưu cho AWS Lambda:
- Không phụ thuộc thư viện ngoài (chỉ dùng Python Standard Library + boto3 cài sẵn trên Lambda).
- Có cơ chế Retry + Exponential Backoff chống lỗi tạm thời (503 Turnstile Unavailable, 429, 5xx).
- Sử dụng IAM Execution Role của Lambda để ghi vào S3 (không cần lưu AWS Access Key tĩnh).
- Tự động kích hoạt Databricks Workflow (SptPre) ngay sau khi đẩy file mới lên S3.
"""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

SPOTIFY_TOKEN_URL = "https://accounts.spotify.com/api/token"
SPOTIFY_RECENTLY_PLAYED_URL = "https://api.spotify.com/v1/me/player/recently-played?limit=50"

RETRYABLE_HTTP_CODES = {429, 500, 502, 503, 504}


def http_request_with_retry(
    url: str,
    method: str = "GET",
    headers: dict | None = None,
    data: bytes | None = None,
    timeout: int = 20,
    max_retries: int = 3,
    base_delay: float = 2.0,
) -> dict:
    """Gửi HTTP request có cơ chế Retry + Exponential Backoff cho lỗi tạm thời."""
    last_error = None
    for attempt in range(1, max_retries + 1):
        req = urllib.request.Request(url, data=data, headers=headers or {}, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                body = resp.read().decode("utf-8")
                return json.loads(body) if body else {}
        except urllib.error.HTTPError as e:
            err_body = e.read().decode("utf-8", errors="replace")
            last_error = RuntimeError(f"HTTP {e.code} from {url}: {err_body}")
            if e.code in RETRYABLE_HTTP_CODES and attempt < max_retries:
                wait_sec = base_delay * (2 ** (attempt - 1))
                print(f"⚠️ Gặp lỗi tạm thời HTTP {e.code} (lần {attempt}/{max_retries}). Thử lại sau {wait_sec}s...")
                time.sleep(wait_sec)
                continue
            raise last_error from e
        except (urllib.error.URLError, TimeoutError) as e:
            last_error = RuntimeError(f"Network error calling {url}: {e}")
            if attempt < max_retries:
                wait_sec = base_delay * (2 ** (attempt - 1))
                print(f"⚠️ Lỗi kết nối mạng (lần {attempt}/{max_retries}). Thử lại sau {wait_sec}s...")
                time.sleep(wait_sec)
                continue
            raise last_error from e

    raise last_error


def get_spotify_access_token(client_id: str, client_secret: str, refresh_token: str) -> str:
    """Đổi Refresh Token lấy Access Token mới từ Spotify."""
    form_data = urllib.parse.urlencode(
        {
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        }
    ).encode("utf-8")

    result = http_request_with_retry(
        SPOTIFY_TOKEN_URL,
        method="POST",
        headers={"Content-Type": "application/x-www-form-urlencoded"},
        data=form_data,
    )
    return result["access_token"]


def fetch_recently_played(access_token: str) -> dict:
    """Lấy 50 lượt nghe gần nhất từ Spotify API."""
    return http_request_with_retry(
        SPOTIFY_RECENTLY_PLAYED_URL,
        method="GET",
        headers={"Authorization": f"Bearer {access_token}"},
    )


def build_s3_bronze_key(now_utc: datetime, batch_id: str) -> str:
    """Tạo đường dẫn S3 theo chuẩn Hive-style date partitioning."""
    return (
        f"bronze/personal/year={now_utc.strftime('%Y')}/"
        f"month={now_utc.strftime('%m')}/day={now_utc.strftime('%d')}/"
        f"personal_{batch_id}.json"
    )


def upload_to_s3(bucket: str, s3_key: str, payload: dict) -> None:
    """Ghi file JSON thô lên AWS S3 bằng IAM Role của Lambda."""
    s3_client = boto3.client("s3")
    json_bytes = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
    s3_client.put_object(
        Bucket=bucket,
        Key=s3_key,
        Body=json_bytes,
        ContentType="application/json; charset=utf-8",
    )
    print(f"☁️ Đã ghi thành công lên S3: s3://{bucket}/{s3_key}")


def trigger_databricks_job(host: str, token: str, job_id: str) -> dict:
    """Kích hoạt Databricks Workflow Job (Build Silver -> Gold -> Views)."""
    url = f"{host.rstrip('/')}/api/2.1/jobs/run-now"
    body = json.dumps({"job_id": int(job_id)}).encode("utf-8")
    result = http_request_with_retry(
        url,
        method="POST",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        data=body,
    )
    print(f"🚀 Đã kích hoạt Databricks Job {job_id} (run_id={result.get('run_id')})")
    return result


def lambda_handler(event, context):
    """Entrypoint chính cho AWS Lambda (được gọi bởi EventBridge Scheduler)."""
    client_id = os.environ["SPOTIFY_CLIENT_ID"]
    client_secret = os.environ["SPOTIFY_CLIENT_SECRET"]
    refresh_token = os.environ["SPOTIFY_REFRESH_TOKEN"]
    s3_bucket = os.environ.get("AWS_S3_BUCKET", "hung-spotify-pre")

    databricks_host = os.environ.get("DATABRICKS_HOST", "").strip()
    databricks_token = os.environ.get("DATABRICKS_TOKEN", "").strip()
    databricks_job_id = os.environ.get("DATABRICKS_JOB_ID", "").strip()

    # Ưu tiên cờ `trigger_databricks` truyền từ EventBridge payload; nếu không có mới đọc biến môi trường
    event_trigger = event.get("trigger_databricks") if isinstance(event, dict) else None
    if event_trigger is not None:
        trigger_dbx = str(event_trigger).lower() == "true"
    else:
        trigger_dbx = os.environ.get("TRIGGER_DATABRICKS", "true").lower() == "true"

    print("🔄 [1/3] Đang lấy Spotify Access Token...")
    access_token = get_spotify_access_token(client_id, client_secret, refresh_token)

    print("📥 [2/3] Đang trích xuất 50 lượt nghe gần nhất từ Spotify API...")
    payload = fetch_recently_played(access_token)

    now_utc = datetime.now(timezone.utc)
    batch_id = now_utc.strftime("%Y%m%d_%H%M%S")
    record_count = len(payload.get("items", []))
    payload["ingestion_metadata"] = {
        "ingestion_time": now_utc.isoformat(),
        "batch_id": batch_id,
        "record_count": record_count,
        "source": "aws_lambda",
    }

    s3_key = build_s3_bronze_key(now_utc, batch_id)
    upload_to_s3(s3_bucket, s3_key, payload)

    dbx_run_id = None
    if trigger_dbx and databricks_host and databricks_token and databricks_job_id:
        print(f"⚡ [3/3] Đang kích hoạt Databricks Job ID {databricks_job_id}...")
        dbx_res = trigger_databricks_job(databricks_host, databricks_token, databricks_job_id)
        dbx_run_id = dbx_res.get("run_id")
    else:
        print("ℹ️ Bỏ qua bước kích hoạt Databricks Job (chưa bật hoặc thiếu cấu hình).")

    return {
        "statusCode": 200,
        "body": json.dumps(
            {
                "message": "Spotify Bronze ingestion succeeded",
                "s3_uri": f"s3://{s3_bucket}/{s3_key}",
                "record_count": record_count,
                "databricks_run_id": dbx_run_id,
            }
        ),
    }
