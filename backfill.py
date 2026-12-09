"""Backfill initial leaderboard tracker state from historical CSV/JSON snapshots.

Usage:
    python backfill.py --out ./local_data [--fetch-live] snapshot1.csv snapshot2.json ...

Snapshots are sorted chronologically by filename/embedded timestamp and ingested
with live=False (so historical scores are populated without fabricating runtimes).
Optionally pass --fetch-live to append a live snapshot from the Kaggle API as
the initial seed baseline.
"""

from __future__ import annotations

import argparse
import json
import re
from datetime import datetime, timezone
from pathlib import Path

from tracker import (
    COMPETITION_SLUG,
    ingest_snapshot,
    make_empty_state,
    parse_leaderboard_csv_text,
    parse_leaderboard_zip_bytes,
    parse_skill_json_snapshot,
    parse_utc,
    save_all_artifacts,
    utc_now,
)

TS_RE = re.compile(r"(\d{4})-?(\d{2})-?(\d{2})T(\d{2})[_:]?(\d{2})[_:]?(\d{2})")


def infer_snapshot_time(path: Path) -> datetime:
    m = TS_RE.search(path.name)
    if m:
        y, mo, d, h, mi, s = (int(x) for x in m.groups())
        return datetime(y, mo, d, h, mi, s, tzinfo=timezone.utc)
    if path.suffix.lower() == ".json":
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("time"):
            return parse_utc(data["time"])
    return datetime.fromtimestamp(path.stat().st_mtime, tz=timezone.utc)


def main() -> None:
    parser = argparse.ArgumentParser(description="Backfill leaderboard state from snapshots.")
    parser.add_argument("snapshots", nargs="*", help="Historical CSV, ZIP, or JSON snapshot paths")
    parser.add_argument("--out", required=True, help="Output directory for state.json & leaderboard.json.gz")
    parser.add_argument(
        "--fetch-live",
        action="store_true",
        help="Also fetch the current live leaderboard from Kaggle as the baseline snapshot",
    )
    parser.add_argument("--competition", default=COMPETITION_SLUG)
    args = parser.parse_args()

    state = make_empty_state()
    items = [(infer_snapshot_time(Path(p)), Path(p)) for p in args.snapshots]
    items.sort(key=lambda x: x[0])

    for snap_dt, path in items:
        suf = path.suffix.lower()
        if suf == ".csv":
            rows = parse_leaderboard_csv_text(path.read_text(encoding="utf-8-sig"))
            stats = ingest_snapshot(state, rows, snap_dt, live=False, is_full_snapshot=True)
            print(f"[CSV ] {snap_dt.isoformat()} | {path.name}: {stats['teams_seen']} teams")
        elif suf == ".zip":
            rows, inner = parse_leaderboard_zip_bytes(path.read_bytes())
            stats = ingest_snapshot(state, rows, snap_dt, live=False, is_full_snapshot=True)
            print(f"[ZIP ] {snap_dt.isoformat()} | {path.name} ({inner}): {stats['teams_seen']} teams")
        elif suf == ".json":
            data = json.loads(path.read_text(encoding="utf-8"))
            rows, json_dt = parse_skill_json_snapshot(data)
            dt = json_dt or snap_dt
            stats = ingest_snapshot(state, rows, dt, live=False, is_full_snapshot=False)
            print(f"[JSON] {dt.isoformat()} | {path.name}: {stats['teams_seen']} rows (partial)")
        else:
            raise ValueError(f"Unsupported snapshot format: {path}")

    if args.fetch_live:
        from kaggle_fetcher import fetch_leaderboard_zip

        now = utc_now()
        zip_bytes = fetch_leaderboard_zip(args.competition)
        rows, inner = parse_leaderboard_zip_bytes(zip_bytes)
        stats = ingest_snapshot(state, rows, now, live=True, is_full_snapshot=True)
        print(
            f"[LIVE] {now.isoformat()} | {inner}: {stats['teams_seen']} teams "
            f"(continuous={stats['continuous_runtime_tracking']})"
        )

    out_dir = Path(args.out)
    meta = save_all_artifacts(state, out_dir)
    print(
        f"Saved artifacts to {out_dir}: {meta['team_count']} teams, "
        f"raw={meta['raw_bytes']:,}B, gz={meta['gz_bytes']:,}B, etag={meta['etag']}"
    )


if __name__ == "__main__":
    main()
