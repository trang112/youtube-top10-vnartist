"""
Pulling data from a YouTube channel:
    1. Extract playlist id of the channel through the end point /channels
    2. Extract video id of the channel through the end point /playlistItems
    3. Extract video information through the end point /videos
    4. Extract comment information of top videos through the end point /commentThreads

Error handling:
    - Temporary errors (network, 429 Too Many Requests, 5xx) are retried
      automatically with exponential backoff (see make_session).
    - If channel / video data still cannot be fetched after retries, the
      function raises instead of returning partial data, so main.py can stop
      before anything is loaded to BigQuery.
    - The API key is sent in the X-Goog-Api-Key header, not in the URL,
      so it never appears in error messages or log files.
"""

import logging
import math
import time
from datetime import datetime, timezone

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

# Comment errors that only concern one video: stop reading comments of that
# video, keep the pages already fetched, and continue with the next video.
#   commentsDisabled / videoNotFound / forbidden : the video has no readable comments
#   processingFailure / invalidPageToken         : the API refuses a deep page of a
#                                                  heavily-commented video (seen in logs)
# Any other error (e.g. quotaExceeded) stops the run.
SKIPPABLE_COMMENT_REASONS = {
    "commentsDisabled", "videoNotFound", "forbidden",
    "processingFailure", "invalidPageToken",
}

# 403 errors that mean "calls sent too fast": waiting fixes them, so api_get
# retries them. 403 quotaExceeded (daily quota used up) is NOT in this list.
RATE_LIMIT_REASONS = {"rateLimitExceeded", "userRateLimitExceeded"}
RATE_LIMIT_RETRIES = 3
RATE_LIMIT_WAIT = 10  # seconds before the first retry, doubled each time


def setup_logging(level: str = "INFO") -> None:
    logging.basicConfig(
        level=level.upper(),
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )


def make_session() -> requests.Session:
    """HTTP session that retries temporary errors.

    Retries up to 5 times on connection errors (e.g. DNS failure, timeout)
    and on HTTP 429 / 500 / 502 / 503 / 504, waiting longer each time
    (about 0s, 4s, 8s, 16s, 32s) and honouring the Retry-After header.
    403 quotaExceeded is not retried: waiting a few seconds does not fix it.
    """
    retry = Retry(
        total=5,
        backoff_factor=2, # exponential backoff: 0s, 4s, 8s, 16s, 32s
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
        respect_retry_after_header=True,
        raise_on_status=False,  # return the last response so raise_for_status shows the real error
    )
    session = requests.Session() #keep open connection between calling endpoints
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


SESSION = make_session()


def error_reason(http_error: requests.exceptions.HTTPError) -> str:
    """Read the YouTube error reason (e.g. commentsDisabled, quotaExceeded) from an HTTP error."""
    try:
        return http_error.response.json()["error"]["errors"][0]["reason"]
    except Exception:
        return "unknown"


def api_get(endpoint: str, params: dict, api_key: str, base_url: str) -> dict:
    """GET {base_url}/{endpoint} with retry; raise on errors that remain after retrying.

    Two layers of retry:
      - SESSION retries network errors, 429 and 5xx (decided by status code).
      - This function retries 403 rateLimitExceeded / userRateLimitExceeded
        (calls sent too fast). They share status 403 with quotaExceeded, which
        must not be retried, so the reason in the response body decides.

    The raised HTTPError message includes the YouTube reason, e.g.
    "channels failed: status=403 reason=quotaExceeded", so the log shows why
    a call failed, not only "403 Forbidden". The response stays attached
    (http_error.response), so callers can still use error_reason().
    """
    for attempt in range(RATE_LIMIT_RETRIES + 1):
        response = SESSION.get(
            f"{base_url}/{endpoint}",
            params=params,
            headers={"X-Goog-Api-Key": api_key},
            timeout=30,
        )
        try:
            response.raise_for_status()
            return response.json()
        except requests.exceptions.HTTPError as http_error:
            reason = error_reason(http_error)
            if reason in RATE_LIMIT_REASONS and attempt < RATE_LIMIT_RETRIES:
                wait = RATE_LIMIT_WAIT * 2 ** attempt      # 10s, 20s, 40s
                logger.warning("%s rate limited (%s), retry %d/%d in %ds",
                               endpoint, reason, attempt + 1, RATE_LIMIT_RETRIES, wait)
                time.sleep(wait)
                continue
            raise requests.exceptions.HTTPError(
                f"{endpoint} failed: status={response.status_code} reason={reason}",
                response=response,
            ) from http_error


def get_playlist_id(handle: str, api_key: str, base_url: str) -> tuple[str, str]:
    """
    Get video count and uploads playlist id of the channel through the end point /channels.
    Raises if the request fails or the handle does not match any channel.
    """
    data = api_get("channels", {
        "part": "id,snippet,contentDetails,statistics",
        "forHandle": handle,
    }, api_key, base_url)

    items = data.get("items") or []
    if not items:
        raise ValueError(f"No channel found for handle {handle}")
    video_count = items[0]["statistics"]["videoCount"]
    uploads_id = items[0]["contentDetails"]["relatedPlaylists"]["uploads"]
    return video_count, uploads_id


def get_video_id(uploads_id: str, api_key: str, base_url: str, maxResults: int = 50) -> list:
    """Get all video ids in the uploads playlist through the end point /playlistItems
       1. Call API with end point /playlistItems
       2. Loop over next page token till the last page
       3. Store video ids in a list
    Raises if a page cannot be fetched, so the list is never silently incomplete.
    """
    video_id = []
    page_token = None

    while True:
        data = api_get("playlistItems", {
            "part": "contentDetails",
            "playlistId": uploads_id,
            "maxResults": maxResults,
            "pageToken": page_token,
        }, api_key, base_url)
        video_id += [i["contentDetails"]["videoId"] for i in data["items"]]
        logger.info("Got %d video_id", len(video_id))

        page_token = data.get("nextPageToken")
        if not page_token:
            break
    return video_id


def get_videos_raw(video_id: list, base_url: str, api_key: str) -> list[dict]:
    """
    Call the end point /videos in batch of 50 ids. Return the raw payload per batch.
    Raises if a batch cannot be fetched, so no batch of 50 videos is silently dropped.
    """
    video_raw = []
    expected_batch = math.ceil(len(video_id) / 50)
    for start in range(0, len(video_id), 50):
        batch = video_id[start:start + 50]
        data = api_get("videos", {
            "part": "snippet,statistics,contentDetails",
            "id": ",".join(batch),
        }, api_key, base_url)
        data["_extracted_at"] = datetime.now(timezone.utc).isoformat()
        video_raw.append(data)
        logger.info("Got batch %d/%d (%d videos)",
                    len(video_raw), expected_batch, min(start + 50, len(video_id)))
    return video_raw


def parse_time(value: str) -> datetime:
    """'2026-12-19T10:00:00Z' -> timezone-aware datetime (UTC)."""
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def thread_published_at(thread: dict) -> datetime:
    """Publish time of the top-level comment of a /commentThreads item."""
    return parse_time(thread["snippet"]["topLevelComment"]["snippet"]["publishedAt"])


def page_reached_watermark(page: dict, watermark: datetime) -> bool:
    """True when the page already goes back past the watermark, i.e. the
    following pages only hold comments that were fetched in an earlier run.

    With order=time the threads come newest first, so the LAST thread of the
    page is the oldest one. The first thread cannot be used: a pinned comment
    is always shown first, whatever its date.
    """
    items = page.get("items", [])
    return not items or thread_published_at(items[-1]) < watermark


def get_comment_raw(video_id: list, base_url: str, api_key: str, maxResults: int = 100,
                    max_pages: int = 20, watermarks: dict | None = None) -> list[dict]:
    """
    Call the end point /commentThreads for each video, newest comments first,
    paginate up to max_pages. Return the raw payload per page.

    watermarks: {video_id: publish time of the newest top-level comment already
    stored}. For a video with a watermark, paging stops as soon as a page goes
    back past it, so a run usually costs 1 call (1 quota unit) per video.
    A video without a watermark (first time) is read up to max_pages.
    Comments older than the watermark are dropped later in build_comment_table.

    On an error in SKIPPABLE_COMMENT_REASONS (e.g. commentsDisabled, or
    processingFailure on a deep page) the pages already fetched for that video
    are kept and the loop moves on to the next video.
    Any other error (e.g. quotaExceeded) is raised.
    """
    watermarks = watermarks or {}
    comment_raw = []
    for vid in video_id:
        watermark = watermarks.get(vid)
        page_token = None
        page = 0
        while page < max_pages:
            try:
                data = api_get("commentThreads", {
                    "part": "snippet,replies",
                    "videoId": vid,
                    "maxResults": maxResults,
                    "order": "time",
                    "textFormat": "plainText",
                    "pageToken": page_token,
                }, api_key, base_url)
            except requests.exceptions.HTTPError as http_error:
                reason = error_reason(http_error)
                if reason in SKIPPABLE_COMMENT_REASONS:
                    logger.warning("Stop comments: video=%s after %d page(s) kept, reason=%s",
                                   vid, page, reason)
                    break
                raise

            data["_extracted_at"] = datetime.now(timezone.utc).isoformat()
            comment_raw.append(data)
            page += 1
            if watermark is not None and page_reached_watermark(data, watermark):
                logger.debug("video=%s reached watermark %s after %d page(s)", vid, watermark, page)
                break
            page_token = data.get("nextPageToken")
            if not page_token:
                break
    return comment_raw
