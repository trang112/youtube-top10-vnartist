-- One row per video per day (the last snapshot of that day, Vietnam time),
-- with the growth since the previous day that has a snapshot.
-- views_gained is NULL on the first day a video appears.
CREATE OR REPLACE VIEW `{project}.{dataset}.youtube_video_daily` AS
WITH last_of_day AS (
  SELECT
    artist_name,
    channel_id,
    video_id,
    video_title,
    published_at,
    DATE(ingested_at, "Asia/Ho_Chi_Minh") AS snapshot_date,
    view_count,
    like_count,
    comment_count,
    ingested_at
  FROM `{project}.{dataset}.youtube_video_table`
  WHERE TRUE
  QUALIFY ROW_NUMBER() OVER (
    PARTITION BY video_id, DATE(ingested_at, "Asia/Ho_Chi_Minh")
    ORDER BY ingested_at DESC
  ) = 1
)
SELECT
  *,
  view_count - LAG(view_count) OVER w AS views_gained,
  like_count - LAG(like_count) OVER w AS likes_gained,
  comment_count - LAG(comment_count) OVER w AS comments_gained
FROM last_of_day
WINDOW w AS (PARTITION BY video_id ORDER BY snapshot_date);
