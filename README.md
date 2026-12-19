# YouTube Channel ETL Pipeline

An ETL pipeline that pulls video and comment data for a list of Vietnamese artists' YouTube channels via the YouTube Data API v3, stores the raw payloads as JSON, flattens them into tables, and loads them into BigQuery with an explicit schema.

## Data flow

```
artists.json           — list of channel handles + artist labels
      │
      ▼  extract.py    — call API (with retry), paginate, fail on incomplete data
  data/raw/*.json      — raw payload, verbatim
      │
      ▼  transform.py  — flatten JSON into one row per video / comment
  data/staged/*.csv    — processed tables, one file per artist
      │
      ▼  main.py       — wait until EVERY artist succeeded, then combine + de-duplicate
      │
      ▼  load.py       — add source + ingested_at, cast to schemas/*.json, load once
  BigQuery
    ├── youtube_video_table    — every run appended (history), partitioned by day
    ├── youtube_comment_table  — latest run only
    ├── youtube_video_latest   — view: video numbers of the latest run
    └── youtube_video_daily    — view: one row per video per day + growth
```

The raw payload is saved **before** any processing. If the transform logic turns out to be wrong, the JSON can be reloaded without calling the API again — this saves quota and avoids losing data that may no longer be available.

## The four API calls

| Step | Endpoint | Input | Output |
|---|---|---|---|
| 1 | `/channels` | handle | `uploads_id`, `video_count` |
| 2 | `/playlistItems` | `uploads_id` | list of `video_id` |
| 3 | `/videos` | `video_id` (batches of 50) | video details |
| 4 | `/commentThreads` | top N `video_id` | comments + replies |

Each step feeds the next. There is no endpoint that goes directly from a channel ID to comments.

## Project structure

```
youtube-top10-vnartist/
├── main.py                 # CLI entry point: runs every artist, then loads once
├── run.sh                  # wrapper script for cron, logs the exit code
├── artists.json            # channel handles and artist labels to pull
├── requirements.txt
├── .env                    # credentials (not committed)
├── example.env             # template, no real values
├── .gitignore
├── etl/
│   ├── __init__.py
│   ├── extract.py          # API calls with retry and error handling
│   ├── transform.py        # flatten JSON → DataFrame
│   └── load.py             # cast to schema, load DataFrame into BigQuery, refresh views
├── schemas/
│   ├── youtube_video_table.json     # column names, types, modes, descriptions
│   └── youtube_comment_table.json
├── sql/                    # BigQuery views, refreshed after every load
│   ├── youtube_video_latest.sql
│   └── youtube_video_daily.sql
├── data/                   # not committed
│   ├── raw/                # video_raw_<artist>.json, comment_raw_<artist>.json
│   └── staged/             # video_table_<artist>.csv, comment_table_<artist>.csv
└── logs/                   # not committed
    └── cron.log
```

## Setup

```bash
git clone https://github.com/trang112/youtube-top10-vnartist.git
cd youtube-top10-vnartist

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp example.env .env        # then fill it in — see below
python main.py --top-n 3 --max-pages 2 --skip-load
```

Requires **Python 3.11+** (`pandas` 3.x). `requirements.txt` lists only the packages the pipeline imports; pip installs their dependencies.

**Copying the project folder?** Do not copy `.venv`: a virtual environment keeps the absolute path of the folder it was created in, so `.venv/bin/pip` and `source .venv/bin/activate` in the copy still point to the original folder. Create a new `.venv` in the copy instead.

### Configuration

`.env` is **different on the VM than on a local machine**. This is the one file that is not managed by git.

### Local

```
api_key=<YouTube Data API v3 key>
base_url=https://www.googleapis.com/youtube/v3
BQ_DATASET=jde_k1
BQ_PROJECT=potent-cedar-502509-i1
BQ_JOB_PROJECT=potent-cedar-502509-i1
GOOGLE_APPLICATION_CREDENTIALS=/home/trang/keys/service-account.json
```

### On the VM

```
api_key=<YouTube Data API v3 key>
base_url=https://www.googleapis.com/youtube/v3
BQ_DATASET=jde_k1
BQ_PROJECT=potent-cedar-502509-i1
BQ_JOB_PROJECT=potent-cedar-502509-i1
```

`GOOGLE_APPLICATION_CREDENTIALS` **must be omitted on the VM.** The VM's own service account is used instead.

**Getting an API key:** Google Cloud Console → APIs & Services → enable *YouTube Data API v3* → Credentials → Create API key. Restrict the key to *YouTube Data API v3*.

**Keep the key out of git.** The key lives only in `.env`. Do not paste it into notebooks or code: `*.ipynb` is ignored, but anything committed stays in the git history even after it is deleted. If a key is ever committed, delete it in Cloud Console and create a new one.

### Which BigQuery project

| Variable | Meaning | Not set |
|---|---|---|
| `BQ_DATASET` | Dataset that holds the tables and views (required) | — |
| `BQ_PROJECT` | Project that holds `BQ_DATASET` | the project jobs run in |
| `BQ_JOB_PROJECT` | Project where load / query jobs run and are billed | the credentials' default project (the service account's own project, or the VM's project) |

The dataset and the jobs can live in **different projects**. Currently both are `potent-cedar-502509-i1`: the dataset is `potent-cedar-502509-i1.jde_k1` and `BQ_JOB_PROJECT=potent-cedar-502509-i1`, so jobs run and are billed there. If `BQ_JOB_PROJECT` is removed, jobs run in the service account's own project and still write to the dataset.

**Service account:** keep the JSON file **outside** the project directory and restrict it with `chmod 600`. Two IAM roles are required:

| Role | Where | Grants |
|---|---|---|
| `roles/bigquery.jobUser` | the job project (`BQ_JOB_PROJECT`) | run load jobs and queries |
| `roles/bigquery.dataEditor` | the dataset (`BQ_PROJECT.BQ_DATASET`) | create tables and views, write data |

To run the jobs in the dataset's project too, grant `roles/bigquery.jobUser` on `potent-cedar-502509-i1` to the service account and set `BQ_JOB_PROJECT=potent-cedar-502509-i1`. Jobs then follow that project's billing: without billing (BigQuery sandbox) DML is not available, which the pipeline does not use.

The dataset must exist before loading. The load job creates tables automatically (from `schemas/*.json`) but not datasets:

```bash
bq mk --location=asia-southeast1 potent-cedar-502509-i1:jde_k1
```

## Running

```bash
python main.py                                     # all artists in artists.json
python main.py --top-n 3 --max-pages 2 --skip-load # quick test, nothing loaded
python main.py --artist-file my_artists.json       # another list of artists
python main.py --help
```

Artists are configured in `artists.json`:

```json
[
  {"handle": "@sontungmtp", "artist_name": "Sơn Tùng M-TP"},
  {"handle": "@DenVau1305", "artist_name": "Đen Vâu"}
]
```

`handle` is the channel handle **with a single `@`**. A wrong handle now stops the run with `No channel found for handle ...` instead of silently loading 0 videos.

### Parameters

| Parameter | Default | Description |
|---|---|---|
| `--artist-file` | `artists.json` | JSON list of `handle` + `artist_name` |
| `--top-n` | `10` | Number of videos per artist to pull comments for (highest view count) |
| `--max-pages` | `20` | Max comment pages per video (100 comments per page) |
| `--skip-load` | off | Extract and transform only; nothing is sent to BigQuery |
| `--log-level` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` |

For a first run, use `--top-n 3 --max-pages 2 --skip-load` to exercise the extract and transform steps for a small amount of quota.

## Error handling

| Situation | What the pipeline does |
|---|---|
| Network error, timeout, DNS failure, HTTP 429 / 500 / 502 / 503 / 504 | Retries up to 5 times with exponential backoff (0s, 4s, 8s, 16s, 32s), honouring `Retry-After` |
| `403 rateLimitExceeded` / `userRateLimitExceeded` (calls sent too fast) | Retries up to 3 times after 10s, 20s, 40s. `403 quotaExceeded` is **not** retried: the daily quota does not come back after a few seconds |
| Error still there after the retries, or a non-retryable error (e.g. `403 quotaExceeded`, `400 keyInvalid`) on `/channels`, `/playlistItems`, `/videos` | Raises: the artist is marked as failed |
| Handle not found, or a channel returns 0 videos | Raises: the artist is marked as failed |
| `/commentThreads` returns `commentsDisabled`, `videoNotFound`, `forbidden`, `processingFailure` or `invalidPageToken` | Keeps the comment pages already fetched for that video, logs a warning, moves on to the next video |
| Any other `/commentThreads` error (e.g. `quotaExceeded`) | Raises: the artist is marked as failed |
| **At least one artist failed** | **Nothing is loaded.** BigQuery keeps the previous complete run; `main.py` exits with code `1` |
| All artists succeeded | Videos and comments of all artists are combined, de-duplicated on `video_id` / `comment_id`, then **both tables are cast and checked locally** against `schemas/*.json` |
| Data does not match the schema (value that cannot be converted, `NULL` in a `REQUIRED` column, missing column) | **Nothing is loaded**, exit code `1` |
| Data checked | Each table is loaded **once** (video first, then comments), then the views in `sql/` are refreshed |
| Video snapshot loaded, then the comment load fails (BigQuery / network problem) | The video snapshot is **kept**: it is complete and correct. `youtube_comment_table` still holds the previous run with that run's `ingested_at`, so joins on `ingested_at` stay correct. Exit code `1`; the next successful run refreshes the comments |
| Data loaded but a view could not be refreshed | The error is logged, `main.py` exits with code `1`; the tables already hold the new run |

Loading once, only after every artist succeeded and the data was checked, prevents a failed run from adding a partial snapshot to the history or leaving the comment table half-replaced. Each load job is all-or-nothing: a failed load leaves its table as it was.

**BigQuery sandbox (no billing):** the pipeline only uses load jobs and `CREATE OR REPLACE VIEW`, which the sandbox allows. DML statements (`DELETE`, `INSERT`, `UPDATE`) are not available without billing, so the pipeline does not rely on them.

Error messages include the YouTube reason, e.g. `playlistItems failed: status=403 reason=quotaExceeded`, so the log shows *why* a call failed, not only `403 Forbidden`.

The API key is sent in the `X-Goog-Api-Key` header, not in the URL, so it never appears in error messages or log files.

## Quota

The default limit is **10,000 units per day**, resetting at midnight Pacific time (around 14:00–15:00 Vietnam time).

| Step | Calls per artist |
|---|---|
| `/channels` | 1 |
| `/playlistItems` | ~5 (50 ids per page) |
| `/videos` | ~5 (50 ids per batch) |
| `/commentThreads` | up to 200 (10 videos × 20 pages) |
| **Total** | **~210** |

**Ten artists is roughly 2,100 units, so about 4 full runs per day.** Retried calls also count towards the quota.

## Output tables

Column names, types, modes and descriptions are declared in `schemas/*.json`, which is the single place where types are defined. `load.py` casts the DataFrame to these types before loading:

- `INT64` columns → pandas nullable `Int64` (keeps `NULL`)
- `TIMESTAMP` columns → UTC datetime
- other columns stay `STRING`

A value that cannot be converted (e.g. `"abc"` in `view_count`) or a missing column makes the load fail instead of silently becoming `NULL`. Columns with mode `REQUIRED` cannot be `NULL`.

### History and write mode

| Table / view | Write mode | Content |
|---|---|---|
| `youtube_video_table` | `WRITE_APPEND`, partitioned by day on `ingested_at` | **One snapshot per successful run.** Every video appears once per run, so the table grows by ~2,000 rows per run |
| `youtube_comment_table` | `WRITE_TRUNCATE` | **Latest run only.** Comment text rarely changes and the table is large (~136,000 rows), so keeping every run would mostly duplicate the same rows |
| `youtube_video_latest` (view) | — | The rows of the most recent run: current numbers per video |
| `youtube_video_daily` (view) | — | One row per video per day (last snapshot of the day, Vietnam time) with `views_gained`, `likes_gained`, `comments_gained` since the previous snapshot day |

`ingested_at` is set **once per run** and shared by both tables, so it identifies a run: the comments of a run can be joined to the video snapshot of the same run.

**Do not sum `youtube_video_table` directly** for current numbers — it holds one copy of each video per run. Use `youtube_video_latest`, or filter on one `ingested_at`. Queries that filter on `ingested_at` only scan the matching daily partitions.

Example — artists by views gained over the last 7 days:

```sql
SELECT artist_name, SUM(views_gained) AS views_gained_7d
FROM `<project>.jde_k1.youtube_video_daily`
WHERE snapshot_date >= DATE_SUB(CURRENT_DATE("Asia/Ho_Chi_Minh"), INTERVAL 7 DAY)
GROUP BY artist_name
ORDER BY views_gained_7d DESC;
```

### `youtube_video_table`

| Group | Columns | Type |
|---|---|---|
| Identifiers | `artist_name`, `channel_id`, `video_id` (REQUIRED), `channel_title` | STRING |
| Content | `video_title`, `description`, `duration` (ISO 8601, e.g. `PT3M45S`), `tags`, `category_id` | STRING |
| Content | `published_at` | TIMESTAMP |
| Statistics | `view_count`, `like_count`, `comment_count` | INT64 |
| Pipeline | `_extracted_at`, `ingested_at` | TIMESTAMP |
| Pipeline | `source` | STRING |

### `youtube_comment_table`

| Group | Columns | Type |
|---|---|---|
| Identifiers | `artist_name`, `video_id`, `comment_id` (REQUIRED), `channel_id`, `parent_id` | STRING |
| Content | `author_name`, `comment_text` | STRING |
| Content | `published_at`, `updated_at` | TIMESTAMP |
| Engagement | `like_count`, `reply_count` | INT64 |
| Pipeline | `_extracted_at`, `ingested_at` | TIMESTAMP |
| Pipeline | `source` | STRING |

Top-level comments and replies live in the **same table**, distinguished by `parent_id`:

| Type | `parent_id` | `reply_count` |
|---|---|---|
| Top-level comment | `NULL` | actual reply count |
| Reply | parent's `comment_id` | `NULL` |

**Changing a schema:** edit `schemas/<table>.json`. Adding a `NULLABLE` column is fine. If a column type changes, `WRITE_APPEND` on `youtube_video_table` fails on the old schema: migrate the history in BigQuery (e.g. `CREATE TABLE ... AS SELECT` with `CAST`) instead of dropping the table, otherwise the history is lost.

**First run after upgrading from the old version:** the old tables have `STRING` columns and no partitioning. Drop `youtube_video_table` and `youtube_comment_table` once; the next run recreates them from `schemas/*.json`, with `youtube_video_table` partitioned by day.

## Data notes

**`artist_name` is a label we set ourselves**, not an API field. `channel_title` can be changed by the channel owner at any time, so it is not safe to use as a grouping key.

**`tags` are joined with `|`**, not `,`, because YouTube tags can contain commas.

**`NULL` is not `0`.** When a channel owner hides likes, the `likeCount` field is **absent** from the response — the pipeline writes `NULL`, not `0`. Same for `reply_count` on replies, which is `NULL` because a reply cannot have child replies.

**The `uploads` playlist only contains public and unlisted videos.** If the number of videos retrieved is lower than the channel's `video_count`, the difference is private videos — not a pipeline bug.

**`replies` returns at most 5 replies per comment.** Getting all of them requires the `/comments` endpoint with `parentId`, one request per top-level comment, which is not viable within the quota. This is a known limitation, not a bug.

**Comment counts are incomplete for some videos.** For a heavily-commented video, pagination can stop before the end when the API rejects a deep page with `400 processingFailure` or `invalidPageToken`, or when the `--max-pages` cap is reached. The pages fetched before that point are kept.

## Logging

Logs go to the terminal, and under `run.sh` to `logs/cron.log`:

```
07:00:05 [INFO] [sontungmtp] video count = 232 and upload id = UU...
07:00:09 [INFO] Saved data/staged/video_table_sontungmtp.csv: 230 rows
07:03:12 [WARNING] Stop comments: video=FN7ALfpGxiI after 11 page(s) kept, reason=processingFailure
07:21:40 [INFO] All 10 artists done: 2145 videos, 136296 comments
07:21:52 [INFO] [load] ingested 2145 rows to ...youtube_video_table (WRITE_APPEND)
07:22:30 [INFO] [load] ingested 136296 rows to ...youtube_comment_table (WRITE_TRUNCATE)
07:22:31 [INFO] [view] refreshed youtube_video_daily
07:22:32 [INFO] [view] refreshed youtube_video_latest
```

A failed run looks like this (the last line of the traceback gives the reason):

```
07:00:06 [ERROR] [sontungmtp] FAILED
Traceback (most recent call last):
  ...
requests.exceptions.HTTPError: playlistItems failed: status=403 reason=quotaExceeded
07:20:10 [ERROR] 1/10 artists failed: sontungmtp. Nothing loaded to BigQuery.
=== Run finished at 2026-12-19 07:20:10 with code 1 ===
```

## Scheduling with cron

```bash
chmod +x run.sh
./run.sh                              # always test manually first
tail -50 logs/cron.log

# Schedule for 07:00 and 23:00 daily:
crontab -e

0 7,23 * * * "/path/to/youtube-top10-vnartist/run.sh"
```

`run.sh` moves into its own folder before running, so it works wherever cron starts it. It writes a start line and a finish line with the real exit code of `main.py` (`0` = loaded and views refreshed, `1` = something failed — an artist, the schema check, the comment load or the views; the log says which) to `logs/cron.log`, and returns the same code.

Run the schedule in **one place only** (the VM or a local machine). Two schedules writing to the same dataset can overwrite each other's runs.

**Limitation:** cron on a local machine skips runs while the machine is off or suspended — cron does not catch up. The VM below avoids this. For catch-up behaviour without a VM, move the job to Cloud Run Jobs with Cloud Scheduler.

## Deployment on Google Cloud

1. Connect to the VM from a terminal
2. Check `python3 --version` is 3.11 or newer
3. Clone the repo onto the VM and create `.venv` (see [Setup](#setup))
4. Put `.env` on the VM (three lines, see above)
5. Grant the VM's service account access to datasets
6. Reserve a static external IP (optional)
7. Run `./run.sh` once by hand, then schedule with cron

```bash
chmod +x run.sh
export EDITOR=nano
crontab -e
# add at the end
0 7,23 * * * /home/trangbui112huyen/youtube-top10-vnartist/run.sh
```

**Updating the VM:** `git pull` inside `youtube-top10-vnartist`, then `.venv/bin/python -m pip install -r requirements.txt` if requirements changed. `.env`, `data/` and `logs/` are not touched by git.

## To do

- [x] Declare the BigQuery schema explicitly instead of relying on pandas type inference
- [x] Retry temporary API errors and stop instead of loading partial data
- [x] Keep the history of video statistics (one snapshot per run) and a daily growth view
- [ ] Add a quota counter in `get_comment_raw` so the script stops before hitting the daily limit
- [ ] Continue to transform data in BigQuery to create ready data for Data Analyst
- [ ] Connect with PBI to analyze data crawl

## Results
<img width="971" height="765" alt="image" src="https://github.com/user-attachments/assets/ef27076a-d2ad-4c7b-bcf3-de7bbd2d59ff" />
