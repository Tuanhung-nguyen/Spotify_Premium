# Databricks notebook source
# DBTITLE 1,01. Khởi tạo Semantic Reporting Views cho Dashboard
import pyspark.sql.functions as F

# 1. Đảm bảo Database Gold đã tồn tại
spark.sql("CREATE DATABASE IF NOT EXISTS spotify_gold")

# COMMAND ----------
# DBTITLE 1,02. VIEW 1: Top 50 Bài Hát Nghe Nhiều Nhất (gold_top_tracks)
# Truy vấn siêu tốc từ bảng vật lý agg_track_metrics
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_top_tracks AS
SELECT 
  track_id,
  track_name,
  artist_names,
  image_url,
  album_name,
  spotify_url,
  total_streams,
  total_minutes_listened,
  first_listened_at,
  last_listened_at
FROM spotify_gold.agg_track_metrics
ORDER BY total_streams DESC
LIMIT 50
""")
print("✅ Đã tạo View: spotify_gold.gold_top_tracks")

# COMMAND ----------
# DBTITLE 1,03. VIEW 2: Top 50 Nghệ Sĩ Yêu Thích Nhất (gold_top_artists)
# Truy vấn siêu tốc từ bảng vật lý agg_artist_metrics
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_top_artists AS
SELECT 
  artist_id,
  artist_name,
  sample_image_url,
  spotify_url,
  total_streams,
  total_minutes_listened,
  first_listened_at,
  last_listened_at
FROM spotify_gold.agg_artist_metrics
ORDER BY total_streams DESC
LIMIT 50
""")
print("✅ Đã tạo View: spotify_gold.gold_top_artists")

# COMMAND ----------
# DBTITLE 1,04. VIEW 3: Phân Bố Khung Giờ & Thói Quen Nghe Nhạc (gold_listening_schedule)
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_listening_schedule AS
SELECT 
  hour_of_day,
  day_of_week_num,
  day_of_week_name,
  time_slot,
  stream_count
FROM spotify_gold.agg_listening_schedule
ORDER BY hour_of_day ASC
""")
print("✅ Đã tạo View: spotify_gold.gold_listening_schedule")

# COMMAND ----------
# DBTITLE 1,05. VIEW 4: Thẻ Số KPI Tổng Quan Cho Dashboard (gold_listening_summary)
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_listening_summary AS
SELECT 
  COUNT(DISTINCT f.played_at, f.track_id) AS total_streams,
  COUNT(DISTINCT f.track_id) AS unique_tracks,
  COUNT(DISTINCT b.artist_id) AS unique_artists,
  ROUND(SUM(t.duration_ms) / 3600000.0, 2) AS total_hours_listened,
  ROUND(COUNT(DISTINCT b.artist_id) * 1.0 / COUNT(*), 4) AS diversity_ratio
FROM spotify_silver.fact_streams f
JOIN spotify_silver.dim_tracks t ON f.track_id = t.track_id
LEFT JOIN spotify_silver.bridge_track_artists b ON f.track_id = b.track_id
""")
print("✅ Đã tạo View: spotify_gold.gold_listening_summary")

# COMMAND ----------
# DBTITLE 1,06. VIEW 5: Top Album Bạn Nghe Nhiều Nhất (gold_top_albums)
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_top_albums AS
SELECT 
  album_id,
  album_name,
  album_type,
  release_date,
  artist_names,
  image_url,
  spotify_url,
  total_tracks,
  tracks_listened,
  unheard_tracks_count,
  completion_rate,
  total_streams,
  total_minutes_listened,
  last_listened_at
FROM spotify_gold.agg_album_metrics
WHERE total_streams > 0
ORDER BY total_streams DESC, completion_rate DESC
LIMIT 50
""")
print("✅ Đã tạo View: spotify_gold.gold_top_albums")

# COMMAND ----------
# DBTITLE 1,07. VIEW 6: Gợi Ý Bài Hát Chưa Nghe Trong Album Yêu Thích (gold_unheard_recommendations)
spark.sql("""
CREATE OR REPLACE VIEW spotify_gold.gold_unheard_recommendations AS
WITH unheard_tracks AS (
  SELECT 
    t.track_id,
    t.track_name,
    t.track_number,
    t.duration_ms,
    t.album_id,
    al.album_name,
    al.image_url AS album_image_url,
    t.spotify_url,
    b.artist_id,
    art.artist_name,
    COALESCE(art_metric.total_streams, 0) AS artist_listen_count,
    COALESCE(alb_metric.total_streams, 0) AS album_listen_count
  FROM spotify_silver.dim_tracks t
  JOIN spotify_silver.dim_albums al ON t.album_id = al.album_id
  LEFT JOIN spotify_silver.fact_streams f ON t.track_id = f.track_id
  LEFT JOIN spotify_silver.bridge_track_artists b ON t.track_id = b.track_id
  LEFT JOIN spotify_silver.dim_artists art ON b.artist_id = art.artist_id
  LEFT JOIN spotify_gold.agg_artist_metrics art_metric ON b.artist_id = art_metric.artist_id
  LEFT JOIN spotify_gold.agg_album_metrics alb_metric ON t.album_id = alb_metric.album_id
  WHERE f.track_id IS NULL AND t.album_id IS NOT NULL
)
SELECT 
  track_id,
  track_name,
  track_number,
  album_id,
  album_name,
  album_image_url,
  spotify_url,
  CONCAT_WS(', ', COLLECT_SET(artist_name)) AS artist_names,
  MAX(artist_listen_count) AS top_artist_listen_count,
  MAX(album_listen_count) AS album_listen_count
FROM unheard_tracks
GROUP BY track_id, track_name, track_number, album_id, album_name, album_image_url, spotify_url
ORDER BY top_artist_listen_count DESC, album_listen_count DESC, track_number ASC
LIMIT 50
""")
print("✅ Đã tạo View: spotify_gold.gold_unheard_recommendations")

print("🎉 Hoàn tất khởi tạo toàn bộ Semantic Views cho Lakeview Dashboard!")

# COMMAND ----------
# DBTITLE 1,08. Xuất Pre-computed Serving Snapshot ra AWS S3 (gold/serving/dashboard_snapshot.json)
import json
from datetime import datetime, timezone

S3_SERVING_SNAPSHOT_PATH = "s3://hung-spotify-pre/gold/serving/dashboard_snapshot.json"


def _iso(val):
    if val is None:
        return None
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return str(val)


try:
    # 1. Summary KPIs
    summary_rows = spark.sql("SELECT * FROM spotify_gold.gold_listening_summary").collect()
    summary = summary_rows[0].asDict() if summary_rows else {}

    total_streams = int(summary.get("total_streams") or 0)
    unique_tracks = int(summary.get("unique_tracks") or 0)
    unique_artists = int(summary.get("unique_artists") or 0)
    total_hours = float(summary.get("total_hours_listened") or 0.0)
    diversity_ratio = float(summary.get("diversity_ratio") or 0.0)

    # 2. Schedule & Persona
    hourly_distribution = [0] * 24
    time_schedule = {
        "Sáng (05h-12h)": 0,
        "Chiều (12h-18h)": 0,
        "Tối (18h-23h)": 0,
        "Đêm (23h-05h)": 0,
    }
    for row in spark.sql("SELECT * FROM spotify_gold.gold_listening_schedule").collect():
        h = int(row["hour_of_day"] or 0)
        cnt = int(row["stream_count"] or 0)
        slot = row["time_slot"]
        if 0 <= h < 24:
            hourly_distribution[h] += cnt
        if slot in time_schedule:
            time_schedule[slot] += cnt

    peak_slot = max(time_schedule.items(), key=lambda x: x[1])[0] if any(time_schedule.values()) else "Cân bằng"
    persona = (
        "Cú Đêm Yêu Âm Nhạc 🦉" if "Đêm" in peak_slot else (
            "Người Truyền Năng Lượng Sáng ☀️" if "Sáng" in peak_slot else (
                "Lofi Buổi Chiều 🌇" if "Chiều" in peak_slot else "Âm Nhạc Buổi Tối 🌙"
            )
        )
    )

    # 3. Heard Tracks (all + top 50)
    heard_rows = spark.sql("""
        SELECT track_id, track_name, artist_names, image_url, album_name, spotify_url,
               total_streams, total_minutes_listened, first_listened_at, last_listened_at
        FROM spotify_gold.agg_track_metrics
        ORDER BY total_streams DESC
    """).collect()

    heard_tracks = []
    heard_track_ids = set()
    for r in heard_rows:
        t_id = r["track_id"]
        heard_track_ids.add(t_id)
        heard_tracks.append({
            "track_id": t_id,
            "track_name": r["track_name"] or "Unknown Track",
            "artist_names": r["artist_names"] or "Unknown Artist",
            "image_url": r["image_url"] or "",
            "album_name": r["album_name"] or "Spotify Album",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/track/{t_id}",
            "total_streams": int(r["total_streams"] or 0),
            "total_minutes": float(r["total_minutes_listened"] or 0.0),
            "first_listened_at": _iso(r["first_listened_at"]),
            "last_listened_at": _iso(r["last_listened_at"]),
            "is_listened": True,
        })
    top_tracks = heard_tracks[:50]

    # 4. Artists (all + top 50)
    artist_rows = spark.sql("""
        SELECT artist_id, artist_name, sample_image_url, spotify_url,
               total_streams, total_minutes_listened, first_listened_at, last_listened_at
        FROM spotify_gold.agg_artist_metrics
        ORDER BY total_streams DESC
    """).collect()

    all_artists = []
    for r in artist_rows:
        a_id = r["artist_id"]
        all_artists.append({
            "artist_id": a_id,
            "artist_name": r["artist_name"] or "Unknown Artist",
            "sample_image": r["sample_image_url"] or "",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/artist/{a_id}",
            "total_streams": int(r["total_streams"] or 0),
            "total_minutes": float(r["total_minutes_listened"] or 0.0),
            "first_listened_at": _iso(r["first_listened_at"]),
            "last_listened_at": _iso(r["last_listened_at"]),
        })
    top_artists = all_artists[:50]

    # 5. Recent Streams (25 lượt gần nhất)
    recent_rows = spark.sql("""
        SELECT
            f.played_at,
            f.track_id,
            t.track_name,
            t.album_name,
            t.image_url,
            t.spotify_url,
            t.duration_ms,
            f.time_slot,
            HOUR(f.played_at) AS hour,
            CONCAT_WS(', ', COLLECT_SET(a.artist_name)) AS artist_names
        FROM spotify_silver.fact_streams f
        JOIN spotify_silver.dim_tracks t ON f.track_id = t.track_id
        LEFT JOIN spotify_silver.bridge_track_artists b ON f.track_id = b.track_id
        LEFT JOIN spotify_silver.dim_artists a ON b.artist_id = a.artist_id
        GROUP BY f.played_at, f.track_id, t.track_name, t.album_name, t.image_url,
                 t.spotify_url, t.duration_ms, f.time_slot, HOUR(f.played_at)
        ORDER BY f.played_at DESC
        LIMIT 25
    """).collect()

    recent_streams = []
    for r in recent_rows:
        recent_streams.append({
            "played_at": _iso(r["played_at"]),
            "track_id": r["track_id"],
            "track_name": r["track_name"] or "Unknown Track",
            "artist_names": r["artist_names"] or "Unknown Artist",
            "album_name": r["album_name"] or "",
            "image_url": r["image_url"] or "",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/track/{r['track_id']}",
            "duration_ms": int(r["duration_ms"] or 0),
            "time_slot": r["time_slot"] or "",
            "hour": int(r["hour"] or 0),
        })

    # 6. Album Tracklists & Album Metrics (Discovery Tab)
    catalog_track_rows = spark.sql("""
        SELECT
            t.track_id,
            t.track_name,
            t.track_number,
            t.duration_ms,
            t.album_id,
            t.album_name,
            t.image_url,
            t.spotify_url,
            CONCAT_WS(', ', COLLECT_SET(a.artist_name)) AS artist_names
        FROM spotify_silver.dim_tracks t
        LEFT JOIN spotify_silver.bridge_track_artists b ON t.track_id = b.track_id
        LEFT JOIN spotify_silver.dim_artists a ON b.artist_id = a.artist_id
        WHERE t.album_id IS NOT NULL
        GROUP BY t.track_id, t.track_name, t.track_number, t.duration_ms,
                 t.album_id, t.album_name, t.image_url, t.spotify_url
        ORDER BY t.album_id, t.track_number ASC
    """).collect()

    tracks_by_album = {}
    unheard_search_tracks = []
    for r in catalog_track_rows:
        t_id = r["track_id"]
        is_heard = t_id in heard_track_ids
        item = {
            "track_id": t_id,
            "track_name": r["track_name"] or "Unknown Track",
            "track_number": int(r["track_number"] or 0),
            "duration_ms": int(r["duration_ms"] or 0),
            "album_id": r["album_id"],
            "album_name": r["album_name"] or "",
            "image_url": r["image_url"] or "",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/track/{t_id}",
            "artist_names": r["artist_names"] or "Unknown Artist",
            "is_listened": is_heard,
            "total_streams": 0,
        }
        tracks_by_album.setdefault(r["album_id"], []).append(item)
        if not is_heard:
            unheard_search_tracks.append(item)

    album_rows = spark.sql("""
        SELECT * FROM spotify_gold.agg_album_metrics
        WHERE total_tracks > 1 AND tracks_listened > 0
        ORDER BY tracks_listened DESC, completion_rate DESC
        LIMIT 60
    """).collect()

    albums_list = []
    for r in album_rows:
        alb_id = r["album_id"]
        albums_list.append({
            "album_id": alb_id,
            "album_name": r["album_name"] or "Unknown Album",
            "album_type": r["album_type"] or "album",
            "release_date": r["release_date"] or "",
            "artist_names": r["artist_names"] or "Various Artists",
            "image_url": r["image_url"] or "",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/album/{alb_id}",
            "total_tracks": int(r["total_tracks"] or 0),
            "tracks_listened": int(r["tracks_listened"] or 0),
            "unheard_tracks_count": int(r["unheard_tracks_count"] or 0),
            "completion_rate": float(r["completion_rate"] or 0.0),
            "tracklist": tracks_by_album.get(alb_id, []),
        })

    # 7. Unheard Recommendations (top 50)
    rec_rows = spark.sql("SELECT * FROM spotify_gold.gold_unheard_recommendations").collect()
    unheard_recommendations = []
    for r in rec_rows:
        t_id = r["track_id"]
        unheard_recommendations.append({
            "track_id": t_id,
            "track_name": r["track_name"] or "Unknown Track",
            "track_number": int(r["track_number"] or 0),
            "album_id": r["album_id"],
            "album_name": r["album_name"] or "",
            "image_url": r["album_image_url"] or "",
            "spotify_url": r["spotify_url"] or f"https://open.spotify.com/track/{t_id}",
            "artist_names": r["artist_names"] or "Unknown Artist",
            "artist_priority": int(r["top_artist_listen_count"] or 0),
            "is_listened": False,
            "total_streams": 0,
        })

    latest_sync = recent_streams[0]["played_at"] if recent_streams else (
        top_tracks[0]["last_listened_at"] if top_tracks else None
    )

    snapshot_payload = {
        "data_source": "s3_gold_snapshot",
        "data_source_label": "AWS S3 Gold Serving Layer",
        "is_live": True,
        "warehouse_name": "AWS S3 Pre-computed Gold Snapshot",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "total_streams": total_streams,
        "unique_tracks": unique_tracks,
        "unique_artists": unique_artists,
        "total_hours": total_hours,
        "total_minutes": round(total_hours * 60, 1),
        "diversity_ratio": diversity_ratio,
        "persona": persona,
        "peak_slot": peak_slot,
        "time_schedule": time_schedule,
        "hourly_distribution": hourly_distribution,
        "top_tracks": top_tracks,
        "top_artists": top_artists,
        "all_tracks": heard_tracks + unheard_search_tracks,
        "all_artists": all_artists,
        "albums": albums_list,
        "unheard_recommendations": unheard_recommendations,
        "recent_streams": recent_streams,
        "latest_sync": latest_sync,
    }

    snapshot_json = json.dumps(snapshot_payload, ensure_ascii=False)
    dbutils.fs.put(S3_SERVING_SNAPSHOT_PATH, snapshot_json, overwrite=True)
    print(f"☁️ [SUCCESS] Đã xuất Serving Snapshot ({len(snapshot_json) // 1024} KB) lên: {S3_SERVING_SNAPSHOT_PATH}")
except Exception as e:
    print(f"⚠️ Lỗi khi xuất Serving Snapshot lên S3: {e}")

