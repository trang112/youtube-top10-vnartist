-- Current numbers of every video: the rows of the most recent run.
-- youtube_video_table keeps one snapshot per run (history), so summing it
-- directly counts each video once per run. Use this view for "now" numbers.
-- A run is only loaded when every artist succeeded, so the latest run is complete.
CREATE OR REPLACE VIEW `{project}.{dataset}.youtube_video_latest` AS
SELECT *
FROM `{project}.{dataset}.youtube_video_table`
WHERE ingested_at = (
  SELECT MAX(ingested_at) FROM `{project}.{dataset}.youtube_video_table`
);
