"""Short-burst 1-minute polling loop designed for GitHub Actions `*/5` schedules.

Polls Kaggle's public leaderboard every `--interval` seconds for `--ticks` iterations
(capped by `--max-seconds`) so a 5-minute scheduled workflow achieves 1-minute
runtime resolution while pushing to the orphan `data` branch only once per run.
"""

from __future__ import annotations

import argparse
import json
import time
from pathlib import Path

from kaggle_fetcher import fetch_leaderboard_zip
from tracker import (
    COMPETITION_SLUG,
    ingest_snapshot,
    load_state,
    parse_leaderboard_zip_bytes,
    save_all_artifacts,
    utc_now,
)


def main() -> None:
    parser = argparse.ArgumentParser(description="Poll Kaggle leaderboard on a short 1-min loop.")
    parser.add_argument("--data", required=True, help="Directory holding state.json.gz & outputs")
    parser.add_argument("--ticks", type=int, default=4, help="Number of 1-min polls per run")
    parser.add_argument("--interval", type=int, default=60, help="Seconds between polls")
    parser.add_argument("--max-seconds", type=int, default=220, help="Hard wall-clock budget")
    parser.add_argument("--token-cache", default="/tmp/kaggle_token_cache.json")
    parser.add_argument("--competition", default=COMPETITION_SLUG)
    args = parser.parse_args()

    data_dir = Path(args.data)
    token_cache = Path(args.token_cache) if args.token_cache else None
    state = load_state(data_dir)

    start_mono = time.monotonic()
    successes = 0
    total_new_subs = 0

    for tick in range(1, args.ticks + 1):
        tick_start = time.monotonic()
        if tick > 1 and (tick_start - start_mono) >= args.max_seconds:
            print(f"[loop] Stopping before tick {tick}: exceeded max_seconds={args.max_seconds}")
            break

        try:
            zip_bytes = fetch_leaderboard_zip(args.competition, token_cache_path=token_cache)
            poll_dt = utc_now()
            rows, inner_name = parse_leaderboard_zip_bytes(zip_bytes)
            stats = ingest_snapshot(state, rows, poll_dt, live=True, is_full_snapshot=True)
            successes += 1
            total_new_subs += stats["new_submissions"]
            print(
                f"[tick {tick}/{args.ticks}] {poll_dt.isoformat()} | {inner_name} | "
                f"teams={stats['teams_seen']} new_subs={stats['new_submissions']} "
                f"score_chg={stats['score_changes']} cont={stats['continuous_runtime_tracking']}"
            )
        except Exception as exc:
            print(f"[tick {tick}/{args.ticks}] ERROR: {exc}")

        if tick < args.ticks:
            elapsed_tick = time.monotonic() - tick_start
            remaining_budget = args.max_seconds - (time.monotonic() - start_mono)
            sleep_sec = min(max(0.0, args.interval - elapsed_tick), max(0.0, remaining_budget))
            if sleep_sec > 1.0:
                time.sleep(sleep_sec)

    if successes == 0:
        raise SystemExit("All leaderboard poll ticks failed!")

    meta = save_all_artifacts(
        state,
        data_dir,
        write_uncompressed_json=True,
        write_state_gz=True,
    )
    print(f"[done] successes={successes}/{args.ticks} total_new_subs={total_new_subs} meta={json.dumps(meta)}")


if __name__ == "__main__":
    main()
