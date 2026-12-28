"""Label the comments in BigQuery with Claude (see etl/classify.py).
Haiku 5.5 by default; --model claude-opus-5-5 for Opus 5.5 (~40x the price).

Run it after main.py. Every mode except --dry-run, --export-eval and --score
calls the Claude API and is billed.

  python classify.py --dry-run                # count unlabeled comments, rough cost; no Claude call
  python classify.py --limit 100              # realtime, at most 100 comments (small paid test)
  python classify.py                          # realtime, every unlabeled comment (new comments of each run)
  python classify.py --batch                  # Message Batches API (50% cheaper), waits for the results
  python classify.py --batch-id msgbatch_...  # collect a batch submitted earlier
  python classify.py --export-eval 200        # write 200 comments to data/eval/ to label by hand
  python classify.py --eval data/eval/comment_label_eval.csv   # compare Claude with the hand labels
  python classify.py --review 100             # Claude labels 100 eval comments, you check them in a CSV
  python classify.py --score data/eval/comment_label_review_claude-haiku-5-5.csv   # accuracy of your checks
  add --model claude-opus-5-5 to any of these to use Opus 5.5 instead of Haiku 5.5

Credentials: `ant auth login` on your own machine, or ANTHROPIC_API_KEY in .env.
"""
import argparse
import logging
import sys
from pathlib import Path

import anthropic
import pandas as pd
from dotenv import load_dotenv

from etl.classify import (PROMPT_VERSION, MODEL, MODELS, PRICES, FATAL_ERRORS, TOPICS, SENTIMENTS, LANGUAGES,
                          Usage, classify_realtime, submit_batch, wait_batch, collect_batch, now)
from etl.extract import setup_logging
from etl.load import read_unlabeled, merge_labels, read_comment_sample


logger = logging.getLogger(__name__)
load_dotenv()

COMMENT_TABLE = "youtube_comment_table"
LABEL_TABLE = "youtube_comment_label"
LABEL_STAGING = "youtube_comment_label_staging"
EVAL_FILE = Path("data/eval/comment_label_eval.csv")
FIELDS = {"topic": TOPICS, "sentiment": SENTIMENTS, "language": LANGUAGES}
# In a review CSV, any of these in a *_check column means "Claude's label is right";
# anything else is read as the right label.
CORRECT_MARKS = {"ok", "1", "y", "yes", "x", "đúng", "dung"}
# Realtime: write labels to BigQuery after every chunk, so a crash late in a
# long run does not lose (and re-bill) the labels already made.
CHUNK = 2000
# Rough tokens per comment for --dry-run, from short comments (median ~20 chars):
# ~60 input tokens incl. JSON overhead, ~40 output tokens (label + thinking).
# Measure the real figure with --limit 100 before a large run.
EST_INPUT_TOKENS, EST_OUTPUT_TOKENS = 60, 40


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Label YouTube comments with Claude")
    parser.add_argument("--limit", type=int, help="Label at most this many comments (newest first)")
    parser.add_argument("--model", default=MODEL, choices=MODELS, help=f"Claude model (default {MODEL})")
    parser.add_argument("--workers", type=int, default=4, help="Parallel realtime requests")
    parser.add_argument("--batch", action="store_true", help="Use the Message Batches API (50%% cheaper, slower)")
    parser.add_argument("--batch-id", help="Collect the results of a batch submitted earlier")
    parser.add_argument("--dry-run", action="store_true", help="Count unlabeled comments; no Claude call")
    parser.add_argument("--export-eval", type=int, metavar="N", help=f"Write N comments to {EVAL_FILE} to label by hand")
    parser.add_argument("--eval", type=Path, metavar="CSV", help="Compare Claude's labels with the hand labels in CSV")
    parser.add_argument("--review", type=int, metavar="N",
                        help=f"Claude labels the first N comments of {EVAL_FILE}; you check them in a CSV")
    parser.add_argument("--score", type=Path, metavar="CSV", help="Accuracy from a checked --review CSV; no Claude call")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser.parse_args()


def export_eval(n: int) -> int:
    sample = read_comment_sample(COMMENT_TABLE, n)
    for column in ("topic", "sentiment", "language"):
        sample[column] = ""
    EVAL_FILE.parent.mkdir(parents=True, exist_ok=True)
    sample.to_csv(EVAL_FILE, index=False, encoding="utf-8-sig")
    logger.info("Wrote %d comments to %s: fill topic, sentiment, language by hand", len(sample), EVAL_FILE)
    return 0


def run_eval(path: Path, client: anthropic.Anthropic, workers: int, model: str) -> int:
    """Label the hand-labeled comments with Claude (nothing written to BigQuery)
    and print the agreement per field."""
    truth = pd.read_csv(path, dtype=str, encoding="utf-8-sig")
    truth = truth.dropna(subset=["topic", "sentiment", "language"])
    if truth.empty:
        logger.error("%s has no hand-labeled rows (topic, sentiment, language all filled)", path)
        return 1
    usage = Usage()
    labels, failed = classify_realtime(truth[["comment_id", "video_id", "comment_text"]],
                                       client, usage, workers, model)
    result = truth.merge(labels[["comment_id", "topic", "sentiment", "language"]],
                         on="comment_id", how="left", suffixes=("", "_claude"))
    out = path.with_name(f"{path.stem}_result_{model}.csv")
    result.to_csv(out, index=False, encoding="utf-8-sig")

    print(f"\n{len(truth)} hand-labeled comments, {len(labels)} labeled by {model}, {usage.summary()}")
    for field in ("topic", "sentiment", "language"):
        agree = (result[field].str.strip() == result[f"{field}_claude"]).mean()
        print(f"  {field:<10} agreement {agree:.0%}")
    print("\nTopic: hand label (rows) vs Claude (columns)")
    print(pd.crosstab(result["topic"], result["topic_claude"].fillna("(none)")))
    print(f"\nEvery row with both labels: {out}")
    return 0 if not failed else 1


def run_review(n: int, client: anthropic.Anthropic, workers: int, model: str) -> int:
    """Label the first n comments of EVAL_FILE with Claude (nothing written to
    BigQuery) and write them with empty *_check columns for a person to fill."""
    out = EVAL_FILE.with_name(f"comment_label_review_{model}.csv")
    if out.exists():
        logger.error("%s already exists (it may hold your checks): rename or delete it first", out)
        return 1
    comments = pd.read_csv(EVAL_FILE, dtype=str, encoding="utf-8-sig").head(n)
    comments = comments.drop(columns=list(FIELDS), errors="ignore")
    usage = Usage()
    labels, failed = classify_realtime(comments[["comment_id", "video_id", "comment_text"]],
                                       client, usage, workers, model)
    review = comments.merge(labels[["comment_id", *FIELDS]], on="comment_id", how="left")
    for field in FIELDS:
        review[f"{field}_check"] = ""
    review.to_csv(out, index=False, encoding="utf-8-sig")
    print(f"\n{len(review)} comments, {len(labels)} labeled by {model}, {usage.summary()}")
    print(f"Check them in {out}: in topic_check, sentiment_check, language_check write ok when the label is")
    print("right, or the right label when it is wrong. Then: python classify.py --score", out)
    return 0 if not failed else 1


def run_score(path: Path) -> int:
    """Accuracy of Claude's labels from the checks a person wrote in a --review CSV."""
    review = pd.read_csv(path, dtype=str, encoding="utf-8-sig").fillna("")
    for field, allowed in FIELDS.items():
        check = review[f"{field}_check"].str.strip().str.lower()
        claude = review[field].str.strip()
        checked = check != ""
        right = checked & (check.isin(CORRECT_MARKS) | (check == claude.str.lower()))
        n = int(checked.sum())
        if not n:
            print(f"{field:<10} not checked yet")
            continue
        print(f"{field:<10} {int(right.sum())}/{n} right = {right.sum() / n:.0%}"
              f"  ({int((claude == '').sum())} comments without a Claude label)")
        wrong = review[checked & ~right]
        unknown = sorted(set(wrong[f"{field}_check"].str.strip().str.lower()) - set(allowed))
        if unknown:
            print(f"  not a {field} label, check for typos: {', '.join(unknown)}")
        if len(wrong):
            mistakes = (wrong[field].replace("", "(none)") + " -> " + wrong[f"{field}_check"].str.strip().str.lower())
            for mistake, count in mistakes.value_counts().items():
                print(f"  {count:>3}  {mistake}")
    return 0


def label_realtime(df: pd.DataFrame, client: anthropic.Anthropic, workers: int, model: str) -> int:
    usage, failed = Usage(), 0
    for start in range(0, len(df), CHUNK):
        labels, chunk_failed = classify_realtime(df.iloc[start:start + CHUNK], client, usage, workers, model)
        failed += chunk_failed
        merge_labels(labels, LABEL_TABLE, LABEL_STAGING)
    logger.info("[classify] done: %d comments, %d groups without labels, %s", len(df), failed, usage.summary())
    return 0 if not failed else 1


def label_batch(batch_id: str, client: anthropic.Anthropic) -> int:
    wait_batch(client, batch_id)
    labels, failed = collect_batch(client, batch_id, Usage())
    merge_labels(labels, LABEL_TABLE, LABEL_STAGING)
    return 0 if not failed else 1


def main() -> int:
    args = parse_args()
    setup_logging(args.log_level)

    if args.export_eval:
        return export_eval(args.export_eval)
    if args.score:
        return run_score(args.score)

    try:
        if args.dry_run:
            n = read_unlabeled(COMMENT_TABLE, LABEL_TABLE, PROMPT_VERSION, args.limit, count_only=True)
            p_in, p_out = PRICES[args.model][:2]
            cost = n * (EST_INPUT_TOKENS * p_in + EST_OUTPUT_TOKENS * p_out) / 1e6
            logger.info("dry-run: %d comments to label with %s, roughly $%.2f realtime / $%.2f batch "
                        "(estimate; measure with --limit 100)", n, args.model, cost, cost / 2)
            return 0

        # Reads ANTHROPIC_API_KEY, or the `ant auth login` profile
        client = anthropic.Anthropic()
        if args.eval:
            return run_eval(args.eval, client, args.workers, args.model)
        if args.review:
            return run_review(args.review, client, args.workers, args.model)
        if args.batch_id:
            return label_batch(args.batch_id, client)

        df = read_unlabeled(COMMENT_TABLE, LABEL_TABLE, PROMPT_VERSION, args.limit)
        if df.empty:
            logger.info("Every comment already has a %s label", PROMPT_VERSION)
            return 0
        if args.batch:
            return label_batch(submit_batch(df, client, args.model), client)
        return label_realtime(df, client, args.workers, args.model)
    except FATAL_ERRORS:
        logger.exception("Claude API refused the request (credentials, model or request). Nothing more sent.")
        return 1
    except Exception:
        logger.exception("Classification stopped. Labels already merged stay; the rest is retried next run.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
