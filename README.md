# YouTube Channel ETL Pipeline

An ETL pipeline that pulls video and comment data for a list of Vietnamese artists' YouTube channels via the YouTube Data API v3, stores the raw payloads as JSON, flattens them into tables, and loads them into BigQuery with an explicit schema.

## Data flow

```
artists.json           — list of channel handles + artist labels
      │
      ▼  load.py       — read the watermarks: newest comment already stored per video
      │
      ▼  extract.py    — call API (with retry), paginate, only new comments, fail on incomplete data
  data/raw/*.json      — raw payload, verbatim
      │
      ▼  transform.py  — flatten JSON into one row per video / comment
  data/staged/*.csv    — processed tables, one file per artist
      │
      ▼  main.py       — wait until EVERY artist succeeded, then combine + de-duplicate
      │
      ▼  load.py       — add source + ingested_at, cast to schemas/*.json, load videos, MERGE comments
  BigQuery
    ├── youtube_video_table        — every run appended (history), partitioned by day
    ├── youtube_comment_table      — every comment once (MERGE on comment_id), partitioned by month
    ├── youtube_comment_staging    — new comments of the current run, before the MERGE
    ├── youtube_video_latest       — view: video numbers of the latest run
    └── youtube_video_daily        — view: one row per video per day + growth
```

The raw payload is saved **before** any processing. If the transform logic turns out to be wrong, the JSON can be reloaded without calling the API again — this saves quota and avoids losing data that may no longer be available.

## Artist selection

The 10 artists in `artists.json` are chosen by **personal preference**. They are not a ranking by views or subscribers, so the list does not claim to be the 10 biggest Vietnamese artists on YouTube.

| Artist | Handle |
|---|---|
| Sơn Tùng M-TP | `@sontungmtp` |
| Mỹ Tâm | `@MyTam` |
| Đen Vâu | `@DenVau1305` |
| Hòa Minzy | `@hoaminzy3105` |
| Quang Hùng MasterD | `@quanghung.masterd` |
| Bích Phương | `@bichphuongofficial` |
| HIEUTHUHAI | `@HieuthuhaiOfficial` |
| Anh Tú Atus | `@anhtuatus8279` |
| Erik | `@ERIKOfficial` |
| Binz | `@BinzDaPoet` |

- Each artist is tracked through their **official channel** only. Videos released on label, distributor or fan channels are not counted, so artists who release mainly through a label look smaller than they are.
- To track other artists, edit `artists.json` (see [Running](#running)). Nothing else in the code needs to change.

## The four API calls

| Step | Endpoint | Input | Output |
|---|---|---|---|
| 1 | `/channels` | handle | `uploads_id`, `video_count` |
| 2 | `/playlistItems` | `uploads_id` | list of `video_id` |
| 3 | `/videos` | `video_id` (batches of 50) | video details |
| 4 | `/commentThreads` | 10 most viewed `video_id` | new comments + replies |

Each step feeds the next. There is no endpoint that goes directly from a channel ID to comments.

## Project structure

```
youtube-top10-vnartist/
├── main.py                 # CLI entry point: runs every artist, then loads once
├── classify.py             # labels comments with Claude (run after main.py)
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
│   ├── load.py             # cast to schema, load videos, MERGE comments and labels, refresh views
│   └── classify.py         # Claude prompt, output schema, realtime and batch calls
├── schemas/
│   ├── youtube_video_table.json     # column names, types, modes, descriptions
│   ├── youtube_comment_table.json
│   └── youtube_comment_label.json   # one Claude label per comment
├── sql/                    # BigQuery views, refreshed after every load
│   ├── youtube_video_latest.sql
│   └── youtube_video_daily.sql
├── data/                   # not committed
│   ├── raw/                # video_raw_<artist>.json, comment_raw_<artist>.json
│   ├── staged/             # video_table_<artist>.csv, comment_table_<artist>.csv
│   ├── batches/            # <batch_id>.json: comments of each Claude batch request
│   └── eval/               # hand-labeled sample to check Claude's labels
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
python main.py --top-views 2 --newest 1 --max-pages 2 --skip-load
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

To run the jobs in the dataset's project too, grant `roles/bigquery.jobUser` on `potent-cedar-502509-i1` to the service account and set `BQ_JOB_PROJECT=potent-cedar-502509-i1`. Jobs then follow that project's billing. **The job project needs billing:** the comment `MERGE` is a DML statement, which the BigQuery sandbox does not allow.

The dataset must exist before loading. The load job creates tables automatically (from `schemas/*.json`) but not datasets:

```bash
bq mk --location=asia-southeast1 potent-cedar-502509-i1:jde_k1
```

## Running

```bash
python main.py                                     # all artists in artists.json
python main.py --top-views 2 --newest 1 --max-pages 2 --skip-load # quick test, nothing loaded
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
| `--top-views` | `10` | Most viewed videos per artist (all time) to read comments from |
| `--newest` | `0` | Also read the N newest videos per artist (recent releases); a video in both lists is read once |

**Why the top 10 by views:** the list is stable (a new video rarely enters an artist's all-time top 10), so the same videos are followed run after run and their comment history has no gaps. The trade-off: comments of brand-new releases are not collected until they reach the top 10. Video statistics are collected for **every** video, whatever this setting.
| `--max-pages` | `20` | Max comment pages per video (100 comments per page). Only reached the first time a video is read; after that, paging stops at the watermark |
| `--skip-load` | off | Extract and transform only; nothing is sent to BigQuery |
| `--log-level` | `INFO` | `DEBUG` / `INFO` / `WARNING` / `ERROR` |

For a first run, use `--top-views 2 --newest 1 --max-pages 2 --skip-load` to exercise the extract and transform steps for a small amount of quota.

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
| Watermark table cannot be read (BigQuery / network problem) | Nothing is extracted, exit code `1`: going on would re-read every comment (quota) and load them again |
| Data checked | Videos are loaded **once**, then the new comments are merged, then the views in `sql/` are refreshed |
| The video load fails | Nothing is loaded, exit code `1` |
| Video snapshot loaded, then the comment MERGE fails (BigQuery / network problem) | The video snapshot is **kept**: it is complete and correct. The MERGE is all-or-nothing and the watermarks are read from the comment table, so they did not move: the next run fetches these comments again. Exit code `1` |
| Data loaded but a view could not be refreshed | The error is logged, `main.py` exits with code `1`; the tables already hold the new run |

Loading once, only after every artist succeeded and the data was checked, prevents a failed run from adding a partial snapshot to the history. Load jobs and the MERGE are all-or-nothing: a failed one leaves its table as it was.

**Billing required:** the comment `MERGE` is DML, which the BigQuery sandbox does not allow. Everything else (load jobs, `SELECT`, `CREATE OR REPLACE VIEW`) works in the sandbox.

Error messages include the YouTube reason, e.g. `playlistItems failed: status=403 reason=quotaExceeded`, so the log shows *why* a call failed, not only `403 Forbidden`.

The API key is sent in the `X-Goog-Api-Key` header, not in the URL, so it never appears in error messages or log files.

## Quota

The default limit is **10,000 units per day**, resetting at midnight Pacific time (around 14:00–15:00 Vietnam time).

| Step | Calls per artist |
|---|---|
| `/channels` | 1 |
| `/playlistItems` | ~5 (50 ids per page) |
| `/videos` | ~5 (50 ids per batch) |
| `/commentThreads`, first run | up to 200 (10 videos × 20 pages) |
| `/commentThreads`, later runs | ~10 (10 videos × usually 1 page: paging stops at the watermark) |
| **Total** | **~210 on the first run, ~20 after that** |

**Ten artists cost roughly 2,100 units on the first run, then about 200 units per run.** A video that enters the selection later (a new release) is read up to `--max-pages` the first time. Retried calls also count towards the quota.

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
| `youtube_comment_table` | `MERGE` on `comment_id`, partitioned by **month** on `published_at`, clustered by `video_id` | **Every comment once.** Only comments newer than the watermark are fetched; the MERGE inserts the ones not stored yet (see below) |
| `youtube_comment_staging` | `WRITE_TRUNCATE` | The new comments of the current run, loaded just before the MERGE. Not meant for analysis |
| `youtube_video_latest` (view) | — | The rows of the most recent run: current numbers per video |
| `youtube_video_daily` (view) | — | One row per video per day (last snapshot of the day, Vietnam time) with `views_gained`, `likes_gained`, `comments_gained` since the previous snapshot day |

`ingested_at` is set **once per run** and shared by all tables, so it identifies a run: the comments of a run can be joined to the video snapshot of the same run.

### How new comments are fetched

`/commentThreads` is called with `order=time`, so comments come newest first.

1. Before extracting, `load.py` reads the watermarks from `youtube_comment_table`: for each video, `MAX(published_at)` of its top-level comments. No separate table is needed: the comment table is the source of truth.
2. For a video **with** a watermark, paging stops once a page goes back past it, usually after 1 page. The check uses the **last** (oldest) thread of the page: a pinned comment is always shown first, whatever its date.
3. Threads older than the watermark are dropped with their replies. Threads at the watermark itself are kept.
4. For a video **without** a watermark (first run, or a newly selected video), up to `--max-pages` pages are read.
5. The new comments are loaded into `youtube_comment_staging`, then merged: a `comment_id` that is not in `youtube_comment_table` yet is inserted, a known one is skipped. Rows published before the oldest comment of the run are not compared (a comment keeps its `published_at`), so the MERGE only reads the latest monthly partitions instead of the whole table.
6. The watermarks move forward by themselves on the next run, since they are read from the comment table.

**No duplicates:** a comment published at the watermark second, or a rerun after a failure, brings back comments already stored; the MERGE skips them.

**Known limits:** a new reply to an old thread is not fetched, and `like_count` / `reply_count` of a comment are the values at the time it was first loaded. Comments deleted on YouTube stay in the table.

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
| Derived | `duration_seconds` (from `duration`) | INT64 |
| Derived | `content_type`: `Shorts` (≤ 60 s or `#short`), `Teaser`, `Behind`, `Live`, `Lyric`, `MV`, `Other`, guessed from the title by rules in `etl/transform.py` | STRING |
| Derived | `is_collab`: title names a featured artist (`ft.`, `feat.`, ` x `) | BOOL |
| Statistics | `view_count`, `like_count`, `comment_count` | INT64 |
| Pipeline | `_extracted_at`, `ingested_at` | TIMESTAMP |
| Pipeline | `source` | STRING |

### `youtube_comment_table`

| Group | Columns | Type |
|---|---|---|
| Identifiers | `artist_name`, `video_id`, `comment_id` (REQUIRED), `channel_id`, `parent_id` | STRING |
| Content | `author_name`, `author_channel_id`, `comment_text` | STRING |
| Content | `is_channel_owner`: written by the video's own channel, e.g. a pinned promo comment (exclude it from fan analyses) | BOOL |
| Content | `published_at`, `updated_at` | TIMESTAMP |
| Engagement | `like_count`, `reply_count` | INT64 |
| Pipeline | `_extracted_at`, `ingested_at` | TIMESTAMP |
| Pipeline | `source` | STRING |

Top-level comments and replies live in the **same table**, distinguished by `parent_id`:

| Type | `parent_id` | `reply_count` |
|---|---|---|
| Top-level comment | `NULL` | actual reply count |
| Reply | parent's `comment_id` | `NULL` |

**Changing a schema:** edit `schemas/<table>.json`. Adding a `NULLABLE` column is fine: on `WRITE_APPEND` the column is added to the existing table and older rows get `NULL`. If a column type changes, `WRITE_APPEND` on `youtube_video_table` fails on the old schema: migrate the history in BigQuery (e.g. `CREATE TABLE ... AS SELECT` with `CAST`) instead of dropping the table, otherwise the history is lost.

**First run after upgrading from the old version:** the old tables have `STRING` columns and no partitioning. Drop `youtube_video_table` and `youtube_comment_table` once; the next run recreates them from `schemas/*.json`, with `youtube_video_table` partitioned by day.

## Comment classification (Claude)

`classify.py` labels every comment with **Claude Haiku 5.5** (`claude-haiku-5-5`, default) or **Claude Opus 5.5** (`--model claude-opus-5-5`) and stores the result in `youtube_comment_label`. It runs as a separate script after `main.py`, so a Claude problem never blocks the YouTube load.

| Column | Values |
|---|---|
| `topic` | `praise`, `criticism`, `nostalgia`, `personal_story`, `lyrics`, `call_to_action`, `tag_friend`, `question`, `spam_promo`, `other` |
| `sentiment` | `positive`, `neutral`, `negative` |
| `language` | `vi`, `en`, `ko`, `ja`, `zh`, `th`, `id`, `other`, `none` (emoji or symbols only) |
| `comment_id`, `video_id` | join `youtube_comment_table` |
| `model`, `prompt_version`, `labeled_at` | which model and prompt produced the label, and when |

How it works:

1. Read the comments that have text and no label for the current `PROMPT_VERSION` (`etl/classify.py`).
2. Send them in groups of 50 per request. The answer is constrained by a JSON schema (structured output), so it is always valid JSON with allowed values only. The comment texts are passed as data; the prompt tells Claude not to follow instructions written inside a comment.
3. MERGE the labels on `(comment_id, prompt_version)`: a comment is never labeled twice. Labels are merged every 2,000 comments, so a crash does not lose what is already done.
4. A group that fails (API error after the SDK's retries, refusal, truncated answer) stays unlabeled and is retried by the next run.

**Which model:** Haiku 5.5 costs ~40x less than Opus 5.5 and is good enough for short comments; Opus 5.5 is more accurate on hard ones (irony, slang, comments that mix topics). Compare both on the hand-labeled sample with `--eval` (add `--model claude-opus-5-5` for Opus). Quicker: `--review` lets Claude label first and you only check its labels (write `ok`, or the right label, in the `*_check` columns); `--score` counts the result. Checking a label you can already see tends to agree with it more than labeling from scratch, so `--review` reads a little higher than `--eval`.

Settings: effort `low`, `max_tokens` 8,000, the system prompt is cached. With Opus 5.5, realtime requests use **server-side fallbacks** (`fallbacks="default"`): if Opus 5.5 declines a group, the API answers it with its default fallback model, and `model` records which model answered. Haiku 5.5 and the Batches API have no fallback: a declined group stays unlabeled.

```bash
python classify.py --dry-run                 # count unlabeled comments, rough cost; no Claude call
python classify.py --export-eval 200         # 200 comments to data/eval/ to label by hand (free)
python classify.py --eval data/eval/comment_label_eval.csv   # agreement Claude vs hand labels
python classify.py --review 100              # Claude labels 100 of them, you check its labels in a CSV
python classify.py --score data/eval/comment_label_review_claude-haiku-5-5.csv   # accuracy of your checks (free)
python classify.py --limit 100               # small paid test, logs the real tokens and cost
python classify.py --batch                   # backfill with the Batches API (50% cheaper, < 24 h)
python classify.py --batch-id msgbatch_...   # collect a batch if the script stopped while waiting
python classify.py                           # realtime: the new comments since the last run
```

**Credentials:** on your own machine, `ant auth login` (no key to copy); on the VM, `ANTHROPIC_API_KEY` in `.env` (see `example.env`).

**Cost** (per million input / output tokens: Haiku 5.5 $0.10 / $0.50, Opus 5.5 $4 / $20; output, including thinking, is most of it): `--dry-run` gives a rough estimate; `--limit 100` measures the real cost per comment. Rough estimate for the first run on ~200,000 comments: ~$5 with Haiku (~$2.6 with `--batch`), ~$200 with Opus (~$100 with `--batch`). After that only new comments are labeled (~300 per day: under 1 cent with Haiku, ~$0.30 with Opus).

**Billing:** the cost goes to the Anthropic organization of the key or the `ant auth login` account. Use your own account for a personal project.

**Changing the prompt or the topics:** bump `PROMPT_VERSION` in `etl/classify.py`. Every comment is then labeled again (and billed again) under the new version; old labels stay, so filter on `prompt_version`.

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
07:00:09 [INFO] Comment videos: 10 most viewed + 0 newest -> 10 videos
07:00:12 [INFO] Number of new comments = 214 (1876 older threads skipped)
07:03:12 [WARNING] Stop comments: video=FN7ALfpGxiI after 11 page(s) kept, reason=processingFailure
07:04:40 [INFO] All 10 artists done: 2145 videos, 2390 comments
07:04:52 [INFO] [load] ingested 2145 rows to ...youtube_video_table (WRITE_APPEND)
07:04:55 [INFO] [load] ingested 2390 rows to ...youtube_comment_staging (WRITE_TRUNCATE)
07:04:58 [INFO] [merge] 2310 new rows inserted into ...youtube_comment_table (2390 in staging, 1.2 MB processed)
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

Two runs never overlap: `run.sh` takes a lock (`logs/run.lock`) and a second run that starts meanwhile is skipped. Two MERGEs at the same time could otherwise insert the same new comments twice. Each successful run touches `logs/last_success`.

### Catching up missed runs (local machine)

cron does not catch up: a run is skipped when the machine is off or asleep at 07:00 / 23:00. On a laptop, a user-level **anacron** (no root needed) runs a catch-up once per day:

```bash
mkdir -p ~/.anacron/etc ~/.anacron/spool
cat > ~/.anacron/etc/anacrontab <<'TAB'
SHELL=/bin/bash
PATH=/usr/local/bin:/usr/bin:/bin
START_HOURS_RANGE=8-22
# period(days)  delay(min)  job-id       command
1               5           youtube_etl  "/path/to/youtube-top10-vnartist/run.sh" --catch-up
TAB

crontab -e   # add, next to the 07:00 / 23:00 line:
@reboot    /usr/sbin/anacron -s -t "$HOME/.anacron/etc/anacrontab" -S "$HOME/.anacron/spool"
15 * * * * /usr/sbin/anacron -s -t "$HOME/.anacron/etc/anacrontab" -S "$HOME/.anacron/spool"
```

cron starts anacron at boot and every hour. Between 08:00 and 22:00, once a day, anacron runs `run.sh --catch-up`, which exits at once if a run already succeeded today (`logs/last_success`), and otherwise runs the pipeline. Comments are not lost by a missed day (the next run fetches everything newer than the watermark), but **video snapshots are**: the API only gives today's numbers, so a day without a run has no row in `youtube_video_daily`, and the next day's `views_gained` covers the whole gap.

Test it without waiting: `/usr/sbin/anacron -d -n -s -t ~/.anacron/etc/anacrontab -S ~/.anacron/spool`.

On the VM (always on) plain cron is enough.

## Deployment on Google Cloud

1. Connect to the VM from a terminal
2. Check `python3 --version` is 3.11 or newer
3. Clone the repo onto the VM and create `.venv` (see [Setup](#setup))
4. Put `.env` on the VM (see [On the VM](#on-the-vm); no `GOOGLE_APPLICATION_CREDENTIALS`)
5. Grant the VM's service account access to datasets (*BigQuery Job User* and *BigQuery Data Editor*), and give the VM the BigQuery access scope (VM stopped → Edit → Access scopes → *Allow full access to all Cloud APIs*); without the scope, calls fail with 403 insufficient scopes even when the roles are granted
6. Reserve a static external IP (optional)
7. Set the VM to Vietnam time, so cron's 07:00 / 23:00 are Vietnam time (VMs default to UTC)
8. Run `./run.sh` once by hand, then schedule with cron, and remove the schedule from any other machine (run it in one place only)

```bash
sudo timedatectl set-timezone Asia/Ho_Chi_Minh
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
- [x] Label comments with Claude (topic, sentiment, language)
- [ ] Continue to transform data in BigQuery to create ready data for Data Analyst
- [ ] Connect with PBI to analyze data crawl

## Results
<img width="971" height="765" alt="image" src="https://github.com/user-attachments/assets/ef27076a-d2ad-4c7b-bcf3-de7bbd2d59ff" />
