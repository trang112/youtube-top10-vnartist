"""LOADING STEPS — Ingested dataframe to Bigquery.

1. prepare(): add source + ingested_at, cast to schemas/<table>.json and check
   it locally. Called for every table BEFORE any load, so bad data stops the
   run before BigQuery is touched.
2. load(): one load job per table. A load job is all-or-nothing: if it fails,
   the table stays as it was.
3. create_views(): refresh the views in sql/.

Works in the BigQuery sandbox (no billing): only load jobs and
CREATE OR REPLACE VIEW are used, no DML (DELETE / INSERT / UPDATE).
"""
import json
import os
from pathlib import Path

import pandas as pd
import logging
from dotenv import load_dotenv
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
         partition_field: str | None = None) -> None:
  """Load a DataFrame returned by prepare() into a BigQuery table.

  write_disposition:
    - WRITE_APPEND   : add this run to the table (history)
    - WRITE_TRUNCATE : replace the table with this run (latest only)
  partition_field:
    TIMESTAMP column to partition the table by day. Only used when the table
    is created; an existing table keeps its partitioning.
  """
  client = get_client()
  table_id = f"{get_project(client)}.{get_dataset()}.{table_name}"

  job_config = bigquery.LoadJobConfig(write_disposition=write_disposition, schema=read_schema(table_name))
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
