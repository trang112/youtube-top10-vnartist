"""Run by order from extract -> transform -> load to bigquery

1. Read the comment watermarks from the comment table: newest comment
   already loaded per video.
2. Extract + transform every artist in artists.json (nothing is loaded yet).
   Comments: the --top-views (default 10) most viewed videos of each artist
   (plus the --newest newest ones, 0 by default),
   artist, only comments newer than the watermark.
3. If any artist failed, stop with exit code 1 and load nothing, so BigQuery
   keeps the last complete run instead of a mix of old and new data.
4. Otherwise combine all artists and load each table once:
     - youtube_video_table   : WRITE_APPEND, one snapshot per run (history),
                               partitioned by day on ingested_at
     - youtube_comment_table : MERGE on comment_id, only comments not stored yet,
                               partitioned by month on published_at
   The MERGE is all-or-nothing: if it fails, the watermarks do not move and the
   next run fetches the same comments again; a comment is never stored twice.
5. Refresh the views in sql/ (latest video snapshot, daily growth).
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
from etl.transform import (build_video_table, select_comment_videos, build_comment_table,
                           save_json, save_csv)
from etl.load import prepare, load, merge_comments, create_views, read_watermarks


logger = logging.getLogger(__name__)
load_dotenv()

# Video statistics change every day -> keep every run to measure growth.
VIDEO_TABLE = "youtube_video_table"
VIDEO_WRITE = "WRITE_APPEND"
# Only new comments are fetched each run; MERGE adds the ones not stored yet.
COMMENT_TABLE = "youtube_comment_table"
# Holds the new comments of the current run before the MERGE (replaced each run).
COMMENT_STAGING = "youtube_comment_staging"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description = "ETL pipeline for Youtube channel")
    parser.add_argument("--artist-file", default = "artists.json", help = "Channel handle and artist information")
    parser.add_argument("--top-views", type = int, default = 10, help = "Most viewed videos per artist to read comments from")
    parser.add_argument("--newest", type = int, default = 0, help = "Newest videos per artist to read comments from (0 = none)")
    parser.add_argument("--log-level", default = "INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--max-pages",   type=int, default=20)
    parser.add_argument("--skip-load",   action="store_true")
    return parser.parse_args()


def handle_slug(handle: str) -> str:
    """'@Son-Tung.MTP' -> 'son_tung_mtp'"""
    return re.sub(r"[^a-z0-9]+", "_", handle.strip("@").lower()).strip("_")


def run(handle: str, artist_name: str, top_views: int, newest: int, max_pages: int = 20,
        watermarks: dict | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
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

    #choose videos to read comments from: most viewed + newest
    comment_videos = select_comment_videos(video_table, top_views, newest)

    #extract comment information of top n videos
    comment_raw = get_comment_raw(comment_videos, base_url, api_key, 100, max_pages, watermarks)

    #transform comment table
    comment_table = build_comment_table(comment_raw, artist_name, watermarks)
    save_json(comment_raw, f"data/raw/comment_raw_{slug}.json")
    save_csv(comment_table, f"data/staged/comment_table_{slug}.csv")

    return video_table, comment_table


def main() -> int:
    args = parse_args()
    setup_logging(args.log_level)
    with open(args.artist_file, encoding="utf-8") as f:
        artists = json.load(f)

    # Without BigQuery (--skip-load) there is no watermark: read all pages.
    try:
        watermarks = {} if args.skip_load else read_watermarks(COMMENT_TABLE)
    except Exception:
        # Going on without watermarks would re-read every comment and spend the quota
        logger.exception("Could not read the watermarks from %s. Nothing extracted.", COMMENT_TABLE)
        return 1

    videos, comments, failed = [], [], []
    for artist in artists:
        slug = handle_slug(artist["handle"])
        try:
            video_table, comment_table = run(
                handle = artist["handle"],
                artist_name = artist["artist_name"],
                top_views = args.top_views,
                newest = args.newest,
                max_pages = args.max_pages,
                watermarks = watermarks,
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
    try:
        load(df = video_ready, table_name = VIDEO_TABLE, write_disposition = VIDEO_WRITE,
             partition_field = "ingested_at")
    except Exception:
        logger.exception("Video load failed. Nothing loaded to BigQuery.")
        return 1
    try:
        merge_comments(comment_ready, COMMENT_TABLE, COMMENT_STAGING)
    except Exception:
        # Only a BigQuery / network problem can get here (the data was checked above).
        # The video snapshot is complete and correct, so it is kept. The MERGE is
        # all-or-nothing and the watermarks come from the comment table, so the
        # next run fetches these comments again.
        logger.exception("Video snapshot %s loaded, but the comment MERGE failed: "
                         "the next run fetches these comments again.", ingested_at.isoformat())
        return 1

    try:
        create_views()
    except Exception:
        logger.exception("Data was loaded, but the views in sql/ could not be refreshed")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
