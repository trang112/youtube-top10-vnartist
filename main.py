"""Run by order from extract -> transform -> load to bigquery

1. Extract + transform every artist in artists.json (nothing is loaded yet).
2. If any artist failed, stop with exit code 1 and load nothing, so BigQuery
   keeps the last complete run instead of a mix of old and new data.
3. Otherwise combine all artists and load each table once:
     - youtube_video_table   : WRITE_APPEND, one snapshot per run (history),
                               partitioned by day on ingested_at
     - youtube_comment_table : WRITE_TRUNCATE, latest run only
4. Refresh the views in sql/ (latest video snapshot, daily growth).
"""

import argparse
import logging
import os
import re
import sys
import json
import pandas as pd

from dotenv import load_dotenv

from etl.extract import setup_logging, get_playlist_id, get_video_id, get_videos_raw, get_comment_raw
from etl.transform import build_video_table, top_n_video, build_comment_table, save_json, save_csv
from etl.load import prepare, load, create_views


logger = logging.getLogger(__name__)
load_dotenv()

# Video statistics change every day -> keep every run to measure growth.
VIDEO_TABLE = "youtube_video_table"
VIDEO_WRITE = "WRITE_APPEND"
# Comment text rarely changes and the table is large -> keep the latest run only.
COMMENT_TABLE = "youtube_comment_table"
COMMENT_WRITE = "WRITE_TRUNCATE"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description = "ETL pipeline for Youtube channel")
    parser.add_argument("--artist-file", default = "artists.json", help = "Channel handle and artist information")
    parser.add_argument("--top-n", type = int, default = 10, help = "Number of videos to get comment")
    parser.add_argument("--log-level", default = "INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--max-pages",   type=int, default=20)
    parser.add_argument("--skip-load",   action="store_true")
    return parser.parse_args()


def handle_slug(handle: str) -> str:
    """'@Son-Tung.MTP' -> 'son_tung_mtp'"""
    return re.sub(r"[^a-z0-9]+", "_", handle.strip("@").lower()).strip("_")


def run(handle: str, artist_name: str, top_n: int, max_pages: int = 20) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Extract and transform one artist. Return (video_table, comment_table); load is done in main.
    Raises if the artist's data cannot be fetched completely.
    """
    api_key = os.getenv("api_key")
    base_url = os.getenv("base_url")
    slug = handle_slug(handle)

    #extract information
    video_count, uploads_id = get_playlist_id(handle, api_key, base_url)
    logger.info("[%s] video count = %s and upload id = %s", slug, video_count, uploads_id)
    video_id = get_video_id(uploads_id, api_key, base_url, 50)
    video_raw = get_videos_raw(video_id, base_url, api_key)

    #transform video table
    video_table = build_video_table(video_raw, artist_name)
    if video_table.empty:
        raise ValueError(f"[{slug}] no video returned")
    save_json(video_raw, f"data/raw/video_raw_{slug}.json")
    save_csv(video_table, f"data/staged/video_table_{slug}.csv")

    #choose top n videos with highest view_count
    top_videos = top_n_video(video_table, top_n)

    #extract comment information of top n videos
    comment_raw = get_comment_raw(top_videos, base_url, api_key, 100, max_pages)

    #transform comment table
    comment_table = build_comment_table(comment_raw, artist_name)
    save_json(comment_raw, f"data/raw/comment_raw_{slug}.json")
    save_csv(comment_table, f"data/staged/comment_table_{slug}.csv")

    return video_table, comment_table


def main() -> int:
    args = parse_args()
    setup_logging(args.log_level)
    with open(args.artist_file, encoding="utf-8") as f:
        artists = json.load(f)

    videos, comments, failed = [], [], []
    for artist in artists:
        slug = handle_slug(artist["handle"])
        try:
            video_table, comment_table = run(
                handle = artist["handle"],
                artist_name = artist["artist_name"],
                top_n = args.top_n,
                max_pages = args.max_pages,
            )
            videos.append(video_table)
            comments.append(comment_table)
        except Exception:
            logger.exception("[%s] FAILED", slug)
            failed.append(slug)

    if failed:
        # Load nothing: BigQuery keeps the previous complete run, no duplicates, no partial data
        logger.error("%d/%d artists failed: %s. Nothing loaded to BigQuery.",
                     len(failed), len(artists), ", ".join(failed))
        return 1

    # Combine all artists; one video / comment can only appear once
    video_all = pd.concat(videos, ignore_index=True).drop_duplicates(subset="video_id")
    comment_all = pd.concat(comments, ignore_index=True).drop_duplicates(subset="comment_id")
    logger.info("All %d artists done: %d videos, %d comments", len(artists), len(video_all), len(comment_all))

    if args.skip_load:
        logger.info("skip-load: %d videos, %d comments not loaded", len(video_all), len(comment_all))
        return 0

    # One timestamp for the whole run: identifies this snapshot in both tables.
    # Kept to the microsecond (BigQuery TIMESTAMP precision) so two runs never share a value.
    ingested_at = pd.Timestamp.now(tz="UTC").floor("us")

    # Cast and check BOTH tables before loading anything: bad data (wrong type,
    # NULL in a REQUIRED column, missing column) stops the run here, while
    # BigQuery still holds the previous complete run.
    try:
        video_ready = prepare(video_all, VIDEO_TABLE, ingested_at)
        comment_ready = prepare(comment_all, COMMENT_TABLE, ingested_at)
    except Exception:
        logger.exception("Data does not match schemas/*.json. Nothing loaded to BigQuery.")
        return 1

    # Each table is loaded once per run. A load job is all-or-nothing, so a
    # failed load leaves its table as it was.
    load(df = video_ready, table_name = VIDEO_TABLE, write_disposition = VIDEO_WRITE,
         partition_field = "ingested_at")
    try:
        load(df = comment_ready, table_name = COMMENT_TABLE, write_disposition = COMMENT_WRITE)
    except Exception:
        # Only a BigQuery / network problem can get here (the data was checked above).
        # The video snapshot is complete and correct, so it is kept; the comment
        # table still holds the previous run, with that run's ingested_at, so
        # joins on ingested_at stay correct. The next successful run refreshes it.
        logger.exception("Video snapshot %s loaded, but the comment load failed: "
                         "%s still holds the previous run.", ingested_at.isoformat(), COMMENT_TABLE)
        return 1

    try:
        create_views()
    except Exception:
        logger.exception("Data was loaded, but the views in sql/ could not be refreshed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
