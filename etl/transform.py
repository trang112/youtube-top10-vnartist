"""
Transforming data pulled: 
    1. Transform the video raws to dataframe
    2. Transform comment raws to dataframe
"""

import json
import os
import re
import logging
import pandas as pd

from etl.extract import parse_time

logger = logging.getLogger(__name__)

VIDEO_COLUMNS = [
    "artist_name", "channel_id", "channel_title", "video_id", "video_title",
    "description", "published_at", "duration", "duration_seconds", "content_type",
    "is_collab", "tags", "category_id",
    "view_count", "like_count", "comment_count", "_extracted_at",
]  # keep columns even when no video is returned
# Column types are cast in etl/load.py from schemas/*.json

# content_type rules, checked in this order on the video title (case-insensitive).
# A title-based guess: e.g. "MV Teaser" is a Teaser, "Behind the scenes MV" is Behind.
SHORTS_MAX_SECONDS = 60
CONTENT_RULES = [
    ("Teaser", r"\b(teaser|trailer|coming soon)\b"),
    ("Behind", r"\b(behind|bts|making|vlog)\b|hậu trường"),
    ("Live",   r"\b(live|concert|stage|acoustic)\b|biểu diễn|sân khấu"),
    ("Lyric",  r"\b(lyrics?|visualizer|audio|karaoke)\b"),
    ("MV",     r"\b(mv|m/v|music video|official video)\b"),
]
# "ft. X", "feat. X", "A x B": the video features another artist
COLLAB_PATTERN = r"\b(ft|feat|featuring)\b|\s[x×]\s"


def parse_duration(iso: str | None) -> int | None:
    """ISO 8601 duration -> seconds: 'PT3M45S' -> 225, 'PT1H2M' -> 3720, 'P0D' -> 0."""
    m = re.fullmatch(r"P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?", iso or "")
    if not m:
        return None
    days, hours, minutes, seconds = (int(x) if x else 0 for x in m.groups())
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


def content_type(title: str, duration_seconds: int | None) -> str:
    """Shorts / Teaser / Behind / Live / Lyric / MV / Other."""
    title = title or ""
    if "#short" in title.lower() or (duration_seconds is not None and 0 < duration_seconds <= SHORTS_MAX_SECONDS):
        return "Shorts"
    for label, pattern in CONTENT_RULES:
        if re.search(pattern, title, flags=re.IGNORECASE):
            return label
    return "Other"


def is_collab(title: str) -> bool:
    return bool(re.search(COLLAB_PATTERN, title or "", flags=re.IGNORECASE))


def build_video_table(video_raw: list[dict], artist_name:str) -> pd.DataFrame:
    """Build video table inlcude all requirement fields: 
          Identifier: artist_name, channel_id, channel_title, video_id
          Video details: video_title, description, published_at, duration, tags, category_id
          Statistics: view_count, like_count, comment_count
    """
    result_video = []
    for page in video_raw: 
        extracted_at = page.get("_extracted_at")
        for i in page.get("items",[]):
            dict_video_info = {}
            dict_video_info["artist_name"] = artist_name
            dict_video_info["channel_id"] = i["snippet"]["channelId"]
            dict_video_info["channel_title"] = i["snippet"]["channelTitle"]
            dict_video_info["video_id"] = i["id"]
            dict_video_info["video_title"] = i["snippet"]["title"]
            dict_video_info["description"] = i["snippet"]["description"]
            dict_video_info["published_at"] = i["snippet"]["publishedAt"]
            dict_video_info["duration"] = i["contentDetails"]["duration"]
            dict_video_info["duration_seconds"] = parse_duration(dict_video_info["duration"])
            dict_video_info["content_type"] = content_type(dict_video_info["video_title"],
                                                           dict_video_info["duration_seconds"])
            dict_video_info["is_collab"] = is_collab(dict_video_info["video_title"])
            tags = i["snippet"].get("tags")
            dict_video_info["tags"] = "|".join(tags) if tags else None
            dict_video_info["category_id"] = i["snippet"]["categoryId"]
            stats = i.get("statistics",{})
            dict_video_info["view_count"] = stats.get("viewCount")
            dict_video_info["like_count"] = stats.get("likeCount")
            dict_video_info["comment_count"] = stats.get("commentCount")
            dict_video_info["_extracted_at"] = extracted_at
            result_video.append(dict_video_info) 
    logger.info("Number of video = %d", len(result_video))
    df_video = pd.DataFrame(result_video, columns=VIDEO_COLUMNS)
    return df_video


def select_comment_videos(df: pd.DataFrame, top_views: int = 10, newest: int = 0) -> list:
    """Videos to read comments from: the top_views most viewed videos, plus
    the newest videos (recent releases) when newest > 0, without duplicates.

    The default (top 10 by views, all time) gives a stable list: a new video
    rarely enters it, so the same videos are followed run after run.
    """
    if df.empty:
        logger.warning("DataFrame is empty - no video to choose")
        return []

    df = df.copy()
    df["view_count"] = pd.to_numeric(df["view_count"], errors="coerce")
    df["published_at"] = pd.to_datetime(df["published_at"], utc=True, format="ISO8601")
    by_views = df.nlargest(top_views, "view_count")["video_id"].tolist()
    by_date = df.nlargest(newest, "published_at")["video_id"].tolist()
    selected = list(dict.fromkeys(by_views + by_date))  # keeps order, drops duplicates
    logger.info("Comment videos: %d most viewed + %d newest -> %d videos",
                len(by_views), len(by_date), len(selected))
    return selected


COMMENT_COLUMNS = [
    "artist_name", "channel_id", "video_id", "comment_id", "parent_id",
    "author_name", "author_channel_id", "is_channel_owner", "comment_text",
    "published_at", "updated_at", "like_count", "reply_count", "_extracted_at",
]  # make sure the DataFrame has its columns even when comments are turned off


def comment_row(c: dict, artist_name: str, channel_id: str, video_id: str, parent_id: str | None,
                reply_count: int | None, extracted_at: str) -> dict:
    """One row from a comment resource (top-level comment or reply)."""
    snippet = c["snippet"]
    author_channel_id = snippet.get("authorChannelId", {}).get("value")
    return {
        "artist_name": artist_name,
        "channel_id": channel_id,
        "video_id": video_id,
        "comment_id": c["id"],
        "parent_id": parent_id,
        "author_name": snippet["authorDisplayName"],
        "author_channel_id": author_channel_id,
        # Written by the artist's own channel (e.g. a pinned promo comment)
        "is_channel_owner": author_channel_id is not None and author_channel_id == channel_id,
        "comment_text": snippet["textDisplay"],
        "published_at": snippet["publishedAt"],
        "updated_at": snippet["updatedAt"],
        "like_count": snippet["likeCount"],
        "reply_count": reply_count,
        "_extracted_at": extracted_at,
    }


def build_comment_table(comment_raw: list[dict], artist_name: str,
                        watermarks: dict | None = None) -> pd.DataFrame:
    """One row per top-level comment and per reply returned with it.

    watermarks: {video_id: publish time of the newest top-level comment already
    stored}. Threads published before the watermark were loaded by an earlier
    run and are dropped with their replies. Threads at the watermark itself are
    kept so none is lost; the ones already stored are skipped by the MERGE on
    comment_id in etl/load.py.
    """
    watermarks = watermarks or {}
    comment, dropped = [], 0
    for page in comment_raw:
        extracted_at = page.get("_extracted_at")
        for thread in page["items"]:
            top = thread["snippet"]["topLevelComment"]
            channel_id = thread["snippet"]["channelId"]
            video_id = thread["snippet"]["videoId"]
            watermark = watermarks.get(video_id)
            if watermark is not None and parse_time(top["snippet"]["publishedAt"]) < watermark:
                dropped += 1
                continue

            comment.append(comment_row(top, artist_name, channel_id, video_id, None,
                                       thread["snippet"]["totalReplyCount"], extracted_at))
            for reply in thread.get("replies", {}).get("comments", []):
                comment.append(comment_row(reply, artist_name, channel_id, video_id,
                                           reply["snippet"]["parentId"], None, extracted_at))

    logger.info("Number of new comments = %d (%d older threads skipped)", len(comment), dropped)
    return pd.DataFrame(comment, columns=COMMENT_COLUMNS)


def save_json (result, path: str) -> None:
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(result, f, ensure_ascii=False, indent=2)
    logger.info("Saved %s", path)



def save_csv(df, path) -> None:
    folder = os.path.dirname(path)
    if folder:
        os.makedirs(folder, exist_ok=True)
    df.to_csv(path, index=False, encoding="utf-8-sig")
    logger.info("Saved %s: %d rows", path, len(df))
