"""
Script đồng bộ toàn bộ dữ liệu Bronze lịch sử (từ máy local & Databricks /Workspace/spotify_raw/)
lên AWS S3 Data Lake (s3://<bucket>/bronze/) theo chuẩn phân vùng ngày (Hive-style partitioning).

Tính năng:
- Tự động kiểm tra các file đã có trên S3 để bỏ qua (Idempotent, không upload trùng).
- Đồng bộ cả `personal_*.json` (vào bronze/personal/year=YYYY/month=MM/day=DD/)
  và `album_catalog_*.json` (vào bronze/albums/).
"""

import os
import re
import sys
import glob
import base64
import requests
import boto3
from botocore.exceptions import ClientError
from dotenv import load_dotenv

# Khắc phục lỗi in Unicode/Emoji trên Terminal Windows
if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8")

# Tự động khắc phục sự cố biến chứng chỉ SSL hỏng của Windows
for env_var in ["REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "SSL_CERT_FILE"]:
    if env_var in os.environ and not os.path.exists(os.environ[env_var]):
        os.environ.pop(env_var, None)

load_dotenv()

DATABRICKS_HOST = os.getenv("DATABRICKS_HOST", "").strip().rstrip("/")
DATABRICKS_TOKEN = os.getenv("DATABRICKS_TOKEN", "").strip()

AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
AWS_S3_BUCKET = os.getenv("AWS_S3_BUCKET")

LOCAL_BRONZE_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data", "bronze_spotify_raw")
DATABRICKS_RAW_DIR = "/Workspace/spotify_raw"


def build_s3_key(filename: str) -> str | None:
    """Tạo S3 key chuẩn Data Lake từ tên file JSON."""
    if filename.startswith("personal_") and filename.endswith(".json"):
        match = re.match(r"personal_(\d{4})(\d{2})(\d{2})_.*\.json$", filename)
        if match:
            yyyy, mm, dd = match.groups()
            return f"bronze/personal/year={yyyy}/month={mm}/day={dd}/{filename}"
        return f"bronze/personal/unknown_date/{filename}"

    if filename.startswith("album_catalog_") and filename.endswith(".json"):
        return f"bronze/albums/{filename}"

    return None


def get_existing_s3_keys(s3_client, bucket: str, prefix: str = "bronze/") -> set[str]:
    """Liệt kê toàn bộ key hiện có trong thư mục bronze/ trên S3 để tránh upload trùng."""
    existing = set()
    paginator = s3_client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            existing.add(obj["Key"])
    return existing


def upload_bytes_to_s3(s3_client, bucket: str, s3_key: str, content_bytes: bytes) -> bool:
    """Ghi nội dung JSON bytes lên S3."""
    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=s3_key,
            Body=content_bytes,
            ContentType="application/json; charset=utf-8",
        )
        return True
    except ClientError as e:
        print(f"❌ Lỗi upload {s3_key}: {e.response['Error']['Message']}")
        return False


def sync_local_files(s3_client, bucket: str, existing_keys: set[str]) -> tuple[int, int]:
    """Đồng bộ các file JSON đang lưu ở máy local lên S3."""
    uploaded, skipped = 0, 0
    local_files = sorted(glob.glob(os.path.join(LOCAL_BRONZE_DIR, "*.json")))
    print(f"\n📁 [1/2] Quét thư mục local ({len(local_files)} file): {LOCAL_BRONZE_DIR}")

    for file_path in local_files:
        filename = os.path.basename(file_path)
        s3_key = build_s3_key(filename)
        if not s3_key:
            continue

        if s3_key in existing_keys:
            skipped += 1
            continue

        with open(file_path, "rb") as f:
            content_bytes = f.read()

        if upload_bytes_to_s3(s3_client, bucket, s3_key, content_bytes):
            existing_keys.add(s3_key)
            uploaded += 1
            print(f"  ✅ Uploaded (local): {s3_key}")

    print(f"  ➔ Local: đã đẩy mới {uploaded} file, bỏ qua {skipped} file đã có trên S3.")
    return uploaded, skipped


def sync_databricks_workspace_files(s3_client, bucket: str, existing_keys: set[str]) -> tuple[int, int]:
    """Đồng bộ toàn bộ file JSON lịch sử từ Databricks /Workspace/spotify_raw/ lên S3."""
    if not DATABRICKS_HOST or not DATABRICKS_TOKEN or "your_databricks" in DATABRICKS_TOKEN:
        print("\nℹ️ Chưa cấu hình DATABRICKS_HOST/DATABRICKS_TOKEN. Bỏ qua đồng bộ từ Databricks.")
        return 0, 0

    headers = {"Authorization": f"Bearer {DATABRICKS_TOKEN}"}
    list_url = f"{DATABRICKS_HOST}/api/2.0/workspace/list"

    print(f"\n☁️ [2/2] Đang lấy danh sách file lịch sử từ Databricks: {DATABRICKS_RAW_DIR}")
    try:
        resp = requests.get(list_url, headers=headers, params={"path": DATABRICKS_RAW_DIR}, timeout=30)
        if resp.status_code != 200:
            print(f"⚠️ Không đọc được danh sách từ Databricks ({resp.status_code}): {resp.text}")
            return 0, 0
        objects = resp.json().get("objects", [])
    except Exception as e:
        print(f"⚠️ Lỗi kết nối Databricks Workspace: {e}")
        return 0, 0

    json_objs = [o for o in objects if o.get("path", "").endswith(".json")]
    print(f"  📦 Tìm thấy {len(json_objs)} file JSON trên Databricks Workspace.")

    uploaded, skipped, failed = 0, 0, 0
    export_url = f"{DATABRICKS_HOST}/api/2.0/workspace/export"

    for idx, obj in enumerate(json_objs, 1):
        ws_path = obj["path"]
        filename = os.path.basename(ws_path)
        s3_key = build_s3_key(filename)
        if not s3_key:
            continue

        if s3_key in existing_keys:
            skipped += 1
            continue

        try:
            exp_resp = requests.get(
                export_url,
                headers=headers,
                params={"path": ws_path, "format": "AUTO"},
                timeout=30,
            )
            if exp_resp.status_code != 200:
                print(f"  ❌ Lỗi tải {filename} từ Databricks ({exp_resp.status_code})")
                failed += 1
                continue

            content_b64 = exp_resp.json().get("content", "")
            content_bytes = base64.b64decode(content_b64)

            if upload_bytes_to_s3(s3_client, bucket, s3_key, content_bytes):
                existing_keys.add(s3_key)
                uploaded += 1
                if uploaded % 10 == 0 or uploaded == 1:
                    print(f"  ✅ [{idx}/{len(json_objs)}] Uploaded: {s3_key}")
            else:
                failed += 1
        except Exception as e:
            print(f"  ❌ Lỗi xử lý {filename}: {e}")
            failed += 1

    print(f"  ➔ Databricks: đã đẩy mới {uploaded} file, bỏ qua {skipped} file đã có, lỗi {failed} file.")
    return uploaded, skipped


def main():
    if not AWS_S3_BUCKET or not AWS_ACCESS_KEY_ID or not AWS_SECRET_ACCESS_KEY:
        print("❌ Thiếu cấu hình AWS_S3_BUCKET / AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY trong .env!")
        sys.exit(1)

    print(f"🚀 Bắt đầu đồng bộ dữ liệu Bronze lịch sử lên s3://{AWS_S3_BUCKET}/bronze/ ...")
    s3_client = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        region_name=AWS_REGION,
    )

    existing_keys = get_existing_s3_keys(s3_client, AWS_S3_BUCKET, prefix="bronze/")
    print(f"🔍 Hiện đang có sẵn {len(existing_keys)} file trong s3://{AWS_S3_BUCKET}/bronze/")

    loc_up, loc_skip = sync_local_files(s3_client, AWS_S3_BUCKET, existing_keys)
    db_up, db_skip = sync_databricks_workspace_files(s3_client, AWS_S3_BUCKET, existing_keys)

    print("\n" + "=" * 60)
    print(f"🎉 HOÀN TẤT ĐỒNG BỘ LÊN AWS S3 (s3://{AWS_S3_BUCKET}/bronze/)")
    print(f"   • Tổng số file mới đẩy lên : {loc_up + db_up}")
    print(f"   • Tổng số file đã có (skip): {loc_skip + db_skip}")
    print(f"   • Tổng số file hiện trên S3: {len(existing_keys)}")
    print("=" * 60)


if __name__ == "__main__":
    main()
