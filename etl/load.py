"""LOADING STEPS — Ingested dataframe to Bigquery.

1. prepare(): add source + ingested_at, cast to schemas/<table>.json and check
   it locally. Called for every table BEFORE any load, so bad data stops the
   run before BigQuery is touched.
2. load(): one load job per table. A load job is all-or-nothing: if it fails,
   the table stays as it was.
3. merge_comments(): load the new comments into a staging table, then MERGE
   them into the comment table on comment_id, so a comment is never stored twice.
4. create_views(): refresh the views in sql/.
5. read_watermarks(): newest comment already loaded per video, read from the
   comment table, so the extract step only fetches new comments.
6. read_unlabeled() / merge_labels(): comments without a Claude label, and
   MERGE of the new labels on (comment_id, prompt_version). Used by classify.py.

Needs billing on the job project: MERGE is a DML statement, which the
BigQuery sandbox does not allow. Everything else is load jobs, SELECT and
CREATE OR REPLACE VIEW.
"""
import json
import os
from pathlib import Path

import pandas as pd
import logging
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery


logger = logging.getLogger(__name__)
load_dotenv()

# schemas/<table_name>.json, resolved from this file so it works from any working directory
SCHEMA_DIR = Path(__file__).resolve().parent.parent / "schemas"
# sql/<view_name>.sql: views built on top of the loaded tables
SQL_DIR = Path(__file__).resolve().parent.parent / "sql"


def read_schema(table_name: str) -> list[bigquery.SchemaField]:
  """Read schemas/<table_name>.json (no BigQuery connection needed)."""
  with open(SCHEMA_DIR / f"{table_name}.json", encoding="utf-8") as f:
      return [bigquery.SchemaField.from_api_repr(field) for field in json.load(f)]


def cast_to_schema(df: pd.DataFrame, schema: list[bigquery.SchemaField]) -> pd.DataFrame:
  """Select the schema columns in schema order, cast them to the schema types
  and check REQUIRED columns.

  schemas/*.json is the single place where column types are declared:
    - INT64     -> nullable Int64 (keeps NULL, e.g. hidden like_count)
    - TIMESTAMP -> UTC datetime
    - others    -> left as they are (STRING)
  Raises on missing columns, on values that cannot be converted and on NULL in
  a REQUIRED column, instead of silently turning them into NULL or failing
  later inside BigQuery.
  """
  missing = [field.name for field in schema if field.name not in df.columns]
  if missing:
      raise ValueError(f"DataFrame is missing columns: {missing}")

  df = df[[field.name for field in schema]].copy()
  for field in schema:
      if field.field_type in ("INT64", "INTEGER"):
          df[field.name] = pd.to_numeric(df[field.name]).astype("Int64")
      elif field.field_type == "TIMESTAMP":
          df[field.name] = pd.to_datetime(df[field.name], utc=True, format="ISO8601")

  null_required = {field.name: int(df[field.name].isna().sum())
                   for field in schema if field.mode == "REQUIRED" and df[field.name].isna().any()}
  if null_required:
      raise ValueError(f"NULL in REQUIRED columns (column: rows): {null_required}")
  return df


def get_dataset() -> str:
  dataset = os.getenv("BQ_DATASET")
  if not dataset:
      raise RuntimeError("BQ_DATASET is missing in .env")
  return dataset


def get_client() -> bigquery.Client:
  """BigQuery client that runs the jobs (load jobs, CREATE VIEW).

  BQ_JOB_PROJECT: project where jobs run and are billed. The credentials need
  roles/bigquery.jobUser there. Not set -> the default project of the
  credentials (the service account's own project, or the VM's project).
  """
  return bigquery.Client(project=os.getenv("BQ_JOB_PROJECT") or None)


def get_project(client: bigquery.Client) -> str:
  """Project that holds BQ_DATASET, i.e. where tables and views are written.

  BQ_PROJECT: set it when the dataset is in another project than the one jobs
  run in; the credentials need roles/bigquery.dataEditor on the dataset.
  Not set -> the project jobs run in.
  """
  return os.getenv("BQ_PROJECT") or client.project


def prepare(df: pd.DataFrame, table_name: str, ingested_at: pd.Timestamp,
            source: str = "youtube_api_v3") -> pd.DataFrame:
  """Return the DataFrame ready to load into table_name: pipeline columns added,
  cast to the schema and checked. Raises on bad data; nothing is sent to BigQuery.

  ingested_at:
    one timestamp for the whole run, shared by every table, so a run can be
    identified and joined across tables.
  """
  df = df.copy()
  df["source"] = source
  df["ingested_at"] = ingested_at
  return cast_to_schema(df, read_schema(table_name))


def load(df: pd.DataFrame, table_name: str, write_disposition: str,
         partition_field: str | None = None, schema_name: str | None = None) -> None:
  """Load a DataFrame returned by prepare() into a BigQuery table.

  write_disposition:
    - WRITE_APPEND   : add this run to the table (history). Columns added to
                       schemas/<table>.json are added to the existing table
                       (older rows get NULL).
    - WRITE_TRUNCATE : replace the table with this run (latest only)
  partition_field:
    TIMESTAMP column to partition the table by day. Only used when the table
    is created; an existing table keeps its partitioning.
  schema_name:
    schemas/<schema_name>.json to use; defaults to table_name (the staging
    table uses the comment table's schema).
  """
  if df.empty:
      logger.info("[load] %s: 0 rows, nothing to load", table_name)
      return
  client = get_client()
  table_id = f"{get_project(client)}.{get_dataset()}.{table_name}"

  job_config = bigquery.LoadJobConfig(write_disposition=write_disposition,
                                      schema=read_schema(schema_name or table_name))
  if write_disposition == "WRITE_APPEND":
      job_config.schema_update_options = [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
  if partition_field:
      job_config.time_partitioning = bigquery.TimePartitioning(
          type_=bigquery.TimePartitioningType.DAY, field=partition_field)
  job = client.load_table_from_dataframe(df, table_id, job_config=job_config)
  job.result()  # chặn tới khi job nạp xong
  logger.info("[load] ingested %d rows to %s (%s)", len(df), table_id, write_disposition)


def create_views() -> None:
  """Create or replace the BigQuery views defined in sql/*.sql.

  The files use {project} and {dataset} placeholders so the same SQL runs in
  any project. CREATE OR REPLACE VIEW is safe to run on every pipeline run.
  """
  client = get_client()
  project, dataset = get_project(client), get_dataset()
  for path in sorted(SQL_DIR.glob("*.sql")):
      sql = path.read_text(encoding="utf-8")
      sql = sql.replace("{project}", project).replace("{dataset}", dataset)
      client.query(sql).result()
      logger.info("[view] refreshed %s", path.stem)


def table_id(client: bigquery.Client, table_name: str) -> str:
  return f"{get_project(client)}.{get_dataset()}.{table_name}"


def ensure_comment_table(client: bigquery.Client, table_name: str) -> None:
  """Create the comment table if it does not exist yet.

  Partitioned by MONTH on published_at (comments span many years; DAY would
  pass BigQuery's 4,000-partition limit) and clustered by video_id, so the
  MERGE and queries on recent comments only read the latest partitions.
  An existing table keeps its partitioning.
  """
  table = bigquery.Table(table_id(client, table_name), schema=read_schema(table_name))
  table.time_partitioning = bigquery.TimePartitioning(
      type_=bigquery.TimePartitioningType.MONTH, field="published_at")
  table.clustering_fields = ["video_id"]
  client.create_table(table, exists_ok=True)


def merge_comments(df: pd.DataFrame, table_name: str, staging_name: str) -> None:
  """Add the comments of df that are not in table_name yet (matched on comment_id).

  1. Load df into staging_name (WRITE_TRUNCATE: the staging table only ever
     holds the current run).
  2. MERGE staging into the comment table: new comment_id -> INSERT, known
     comment_id -> nothing. The MERGE is all-or-nothing.

  Only target rows published on or after the oldest comment of this run are
  compared: a comment_id always keeps its published_at, so older rows cannot
  match. With the MONTH partitioning this filter limits the MERGE to the
  latest partitions instead of the whole table.
  """
  if df.empty:
      logger.info("[merge] %s: 0 new comments, nothing to merge", table_name)
      return
  client = get_client()
  ensure_comment_table(client, table_name)
  load(df, staging_name, "WRITE_TRUNCATE", schema_name=table_name)

  columns = [field.name for field in read_schema(table_name)]
  sql = f"""
MERGE `{table_id(client, table_name)}` AS t
USING `{table_id(client, staging_name)}` AS s
ON t.comment_id = s.comment_id
   AND t.published_at >= @min_published_at
WHEN NOT MATCHED THEN
  INSERT ({", ".join(columns)})
  VALUES ({", ".join("s." + c for c in columns)})
"""
  min_published_at = pd.to_datetime(df["published_at"], utc=True).min()
  job_config = bigquery.QueryJobConfig(query_parameters=[
      bigquery.ScalarQueryParameter("min_published_at", "TIMESTAMP", min_published_at.to_pydatetime())])
  job = client.query(sql, job_config=job_config)
  job.result()
  logger.info("[merge] %d new rows inserted into %s (%d in staging, %.1f MB processed)",
              job.num_dml_affected_rows or 0, table_id(client, table_name), len(df),
              (job.total_bytes_processed or 0) / 1e6)


def read_watermarks(table_name: str) -> dict:
  """{video_id: publish time of the newest top-level comment} from the comment table.

  Empty dict when the table does not exist yet (first run): every video is
  then read up to --max-pages. Reads 3 small columns, a few MB at most.
  """
  client = get_client()
  full_id = table_id(client, table_name)
  try:
      client.get_table(full_id)
  except NotFound:
      logger.info("[watermark] %s does not exist yet: first run, all comments are new", full_id)
      return {}
  rows = client.query(f"""
      SELECT video_id, MAX(published_at) AS last_comment_at
      FROM `{full_id}`
      WHERE parent_id IS NULL
      GROUP BY video_id""").result()
  watermarks = {row.video_id: row.last_comment_at for row in rows}
  logger.info("[watermark] %d videos already have comments in %s", len(watermarks), full_id)
  return watermarks


def ensure_label_table(client: bigquery.Client, table_name: str) -> None:
  """Create the comment label table if it does not exist yet (clustered by video_id)."""
  table = bigquery.Table(table_id(client, table_name), schema=read_schema(table_name))
  table.clustering_fields = ["video_id"]
  client.create_table(table, exists_ok=True)


def read_unlabeled(comment_table: str, label_table: str, prompt_version: str,
                   limit: int | None = None, count_only: bool = False) -> pd.DataFrame | int:
  """Comments with text that have no label for prompt_version yet, newest first.

  Columns: comment_id, video_id, comment_text. Empty comments are skipped
  (nothing to classify). count_only: return only how many there are
  (counted in BigQuery, nothing downloaded).
  """
  client = get_client()
  ensure_label_table(client, label_table)
  if count_only:
      params = [bigquery.ScalarQueryParameter("prompt_version", "STRING", prompt_version)]
      n = list(client.query(f"""
SELECT COUNT(*) AS n
FROM `{table_id(client, comment_table)}` AS c
LEFT JOIN `{table_id(client, label_table)}` AS l
  ON l.comment_id = c.comment_id AND l.prompt_version = @prompt_version
WHERE l.comment_id IS NULL
  AND TRIM(COALESCE(c.comment_text, '')) != ''""",
          job_config=bigquery.QueryJobConfig(query_parameters=params)).result())[0].n
      return min(n, limit) if limit else n
  sql = f"""
SELECT c.comment_id, c.video_id, c.comment_text
FROM `{table_id(client, comment_table)}` AS c
LEFT JOIN `{table_id(client, label_table)}` AS l
  ON l.comment_id = c.comment_id AND l.prompt_version = @prompt_version
WHERE l.comment_id IS NULL
  AND TRIM(COALESCE(c.comment_text, '')) != ''
ORDER BY c.published_at DESC
{"LIMIT @limit" if limit else ""}"""
  params = [bigquery.ScalarQueryParameter("prompt_version", "STRING", prompt_version)]
  if limit:
      params.append(bigquery.ScalarQueryParameter("limit", "INT64", limit))
  df = client.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=params)).to_dataframe(create_bqstorage_client=False)
  logger.info("[label] %d comments without a %s label", len(df), prompt_version)
  return df


def merge_labels(df: pd.DataFrame, table_name: str, staging_name: str) -> None:
  """Add the labels of df that are not in table_name yet, matched on
  (comment_id, prompt_version): a comment is never labeled twice for one
  prompt version. Same staging + MERGE steps as merge_comments()."""
  if df.empty:
      logger.info("[merge] %s: 0 labels, nothing to merge", table_name)
      return
  client = get_client()
  ensure_label_table(client, table_name)
  load(cast_to_schema(df, read_schema(table_name)), staging_name, "WRITE_TRUNCATE",
       schema_name=table_name)

  columns = [field.name for field in read_schema(table_name)]
  job = client.query(f"""
MERGE `{table_id(client, table_name)}` AS t
USING `{table_id(client, staging_name)}` AS s
ON t.comment_id = s.comment_id AND t.prompt_version = s.prompt_version
WHEN NOT MATCHED THEN
  INSERT ({", ".join(columns)})
  VALUES ({", ".join("s." + c for c in columns)})
""")
  job.result()
  logger.info("[merge] %d new labels inserted into %s (%d in staging)",
              job.num_dml_affected_rows or 0, table_id(client, table_name), len(df))


def read_comment_sample(comment_table: str, n: int) -> pd.DataFrame:
  """n comments with text, picked at random but always the same ones
  (ordered by a hash of comment_id). Used to build the hand-labeled eval set."""
  client = get_client()
  sql = f"""
SELECT comment_id, video_id, artist_name, comment_text
FROM `{table_id(client, comment_table)}`
WHERE TRIM(COALESCE(comment_text, '')) != ''
ORDER BY FARM_FINGERPRINT(comment_id)
LIMIT @n"""
  job_config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter("n", "INT64", n)])
  return client.query(sql, job_config=job_config).to_dataframe(create_bqstorage_client=False)
