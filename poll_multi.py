"""Multi-competition 1-minute burst poller with automatic Kaggle discovery.

Tracks all active Featured, Research, and Playground competitions with scored
leaderboards in parallel (`ThreadPoolExecutor`), automatically picks up newly
launched competitions, archives ended competitions after a 48h grace period,
and preserves full backwards compatibility for `name-that-llm`.
"""

from __future__ import annotations

import argparse
import json
import shutil
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

from kaggle_fetcher import (
    discover_active_competitions,
    ensure_auth_token,
    fetch_leaderboard_zip,
    fetch_own_submissions,
)
from tracker import (
    COMPETITION_SLUG,
    atomic_write_bytes,
    fmt_utc,
    ingest_own_submissions,
    ingest_snapshot,
    is_past_grace_period,
    load_state,
    parse_leaderboard_zip_bytes,
    save_all_artifacts,
    sync_competition_meta,
    utc_now,
)


def _migrate_legacy_root_state(data_dir: Path) -> None:
    """Seamlessly migrate legacy root state.json.gz into comps/name-that-llm/."""
    legacy_gz = data_dir / "state.json.gz"
    target_dir = data_dir / "comps" / COMPETITION_SLUG
    target_gz = target_dir / "state.json.gz"
    if legacy_gz.exists() and not target_gz.exists():
        target_dir.mkdir(parents=True, exist_ok=True)
        shutil.copy2(legacy_gz, target_gz)
        print(f"[migrate] Copied legacy {legacy_gz} -> {target_gz}")


def _sort_index_key(item: dict[str, Any]) -> tuple:
    slug = item.get("slug", "")
    is_default = 0 if slug == COMPETITION_SLUG else 1
    ended = 1 if item.get("ended") else 0
    medal_rank = 0 if item.get("awards_medals") else 1
    teams = -(int(item.get("team_count") or 0))
    return (ended, is_default, medal_rank, teams, slug)


def main() -> None:
    parser = argparse.ArgumentParser(description="Multi-competition Kaggle leaderboard burst poller.")
    parser.add_argument("--data", required=True, help="Root work directory (contains comps/ & index.json)")
    parser.add_argument("--ticks", type=int, default=4, help="Number of 1-minute polling ticks per run")
    parser.add_argument("--interval", type=int, default=60, help="Seconds between ticks")
    parser.add_argument("--max-seconds", type=int, default=220, help="Hard wall-clock budget")
    parser.add_argument("--workers", type=int, default=4, help="Parallel Kaggle download workers")
    parser.add_argument("--token-cache", default="/tmp/kaggle_token_cache.json")
    parser.add_argument("--no-discover", action="store_true", help="Only poll competitions already in comps/")
    args = parser.parse_args()

    data_dir = Path(args.data)
    comps_root = data_dir / "comps"
    comps_root.mkdir(parents=True, exist_ok=True)
    token_cache = Path(args.token_cache) if args.token_cache else None

    _migrate_legacy_root_state(data_dir)
    ensure_auth_token(token_cache)

    # 1. Load previously tracked states from comps/<slug>/
    states: dict[str, dict[str, Any]] = {}
    for sub in sorted(comps_root.iterdir()):
        if not sub.is_dir():
            continue
        if (sub / "state.json.gz").exists() or (sub / "state.json").exists():
            st = load_state(sub)
            slug = st["meta"].get("competition") or sub.name
            states[slug] = st

    # 2. Discover active competitions on Kaggle and merge metadata
    discovered: dict[str, dict[str, Any]] = {}
    if not args.no_discover:
        try:
            for cfg in discover_active_competitions(token_cache_path=token_cache):
                discovered[cfg["slug"]] = cfg
            print(f"[discover] Found {len(discovered)} active Kaggle competitions")
        except Exception as exc:
            print(f"[discover] WARNING: discovery failed ({exc}); continuing with {len(states)} known comps")

    for slug, cfg in discovered.items():
        if slug in states:
            sync_competition_meta(states[slug], cfg)
        else:
            states[slug] = load_state(comps_root / slug, comp_cfg=cfg)

    # 3. Determine which competitions to actively poll (skip settled ended comps)
    now = utc_now()
    active_slugs: list[str] = []
    skipped_empty: set[str] = set()
    for slug, st in sorted(states.items()):
        if is_past_grace_period(st["meta"], now):
            st["meta"]["ended"] = True
            print(f"[archive] Skipping settled competition: {slug} (deadline={st['meta'].get('deadline')})")
            continue
        active_slugs.append(slug)

    if not active_slugs:
        raise SystemExit("No active competitions to poll!")

    print(f"[plan] Polling {len(active_slugs)} competitions x {args.ticks} ticks: {', '.join(active_slugs)}")

    # 4. Run 1-minute burst loop
    start_mono = time.monotonic()
    total_ok_polls = 0
    total_new_subs = 0
    touched_slugs: set[str] = set()

    for tick in range(1, args.ticks + 1):
        tick_start = time.monotonic()
        if tick > 1 and (tick_start - start_mono) >= args.max_seconds:
            print(f"[loop] Stopping before tick {tick}: exceeded max_seconds={args.max_seconds}")
            break

        poll_slugs = [s for s in active_slugs if s not in skipped_empty]
        tick_results: dict[str, tuple[bytes, Any]] = {}
        tick_errors: list[str] = []

        with ThreadPoolExecutor(max_workers=max(1, args.workers)) as pool:
            futs = {
                pool.submit(fetch_leaderboard_zip, slug, token_cache_path=token_cache): slug
                for slug in poll_slugs
            }
            for fut in as_completed(futs):
                slug = futs[fut]
                try:
                    zbytes = fut.result()
                    tick_results[slug] = (zbytes, utc_now())
                except Exception as exc:
                    tick_errors.append(f"{slug}:{exc}")

        tick_new_subs = 0
        tick_ok = 0
        for slug in poll_slugs:
            if slug not in tick_results:
                continue
            zbytes, poll_dt = tick_results[slug]
            try:
                rows, _ = parse_leaderboard_zip_bytes(zbytes)
            except Exception as exc:
                tick_errors.append(f"{slug}:parse:{exc}")
                continue
            if not rows:
                # Analytics / writeup competition with no scored leaderboard rows
                skipped_empty.add(slug)
                if not states[slug]["positions"]:
                    states.pop(slug, None)
                continue
            stats = ingest_snapshot(states[slug], rows, poll_dt, live=True, is_full_snapshot=True)
            touched_slugs.add(slug)
            tick_ok += 1
            total_ok_polls += 1
            tick_new_subs += stats["new_submissions"]
            total_new_subs += stats["new_submissions"]

        elapsed_tick = time.monotonic() - tick_start
        err_note = f" errors={tick_errors[:3]}" if tick_errors else ""
        print(
            f"[tick {tick}/{args.ticks}] {utc_now().isoformat()} | "
            f"ok={tick_ok}/{len(poll_slugs)} new_subs={tick_new_subs} ({elapsed_tick:.1f}s){err_note}"
        )

        if tick < args.ticks:
            remaining_budget = args.max_seconds - (time.monotonic() - start_mono)
            sleep_sec = min(max(0.0, args.interval - elapsed_tick), max(0.0, remaining_budget))
            if sleep_sec > 1.0:
                time.sleep(sleep_sec)

    if total_ok_polls == 0:
        raise SystemExit("All leaderboard polls failed across all competitions!")

    # 4b. Sync full team submission history for competitions the user has entered
    #     (only calls Kaggle list_submissions when never synced or when SubmissionCount changes)
    for slug in active_slugs:
        st = states.get(slug)
        if not st or not st.get("positions"):
            continue
        meta = st["meta"]
        if not meta.get("user_has_entered") and slug != COMPETITION_SLUG:
            continue
        own_tid = meta.get("own_team_id")
        synced_cnt = meta.get("own_subs_synced_count")
        need_sync = own_tid is None or synced_cnt is None
        if not need_sync and own_tid is not None:
            for p in st["positions"]:
                if str(p["team_id"]) == str(own_tid):
                    if int(p.get("submission_count") or 0) != int(synced_cnt):
                        need_sync = True
                    break
        if not need_sync:
            continue
        try:
            subs = fetch_own_submissions(slug, token_cache_path=token_cache)
            if subs:
                res = ingest_own_submissions(st, subs)
                if res.get("matched"):
                    touched_slugs.add(slug)
                    print(
                        f"[own-sync] {slug}: team={res['team_id']} "
                        f"scored_subs={res['scored_subs']} days={res['days']}"
                    )
        except Exception as exc:
            print(f"[own-sync] {slug}: skipped ({exc})")

    # 5. Save per-competition artifacts & build unified index.json
    index_items: list[dict[str, Any]] = []
    for slug, st in sorted(states.items()):
        if not st.get("positions"):
            continue
        comp_dir = comps_root / slug
        if slug in touched_slugs or not (comp_dir / "leaderboard.json").exists():
            meta_doc = save_all_artifacts(
                st,
                comp_dir,
                write_uncompressed_json=True,
                write_state_gz=True,
            )
        else:
            meta_path = comp_dir / "leaderboard.meta.json"
            meta_doc = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}

        index_items.append(
            {
                "slug": slug,
                "title": meta_doc.get("title") or st["meta"].get("title", slug),
                "short_name": meta_doc.get("short_name") or st["meta"].get("short_name", slug),
                "category": meta_doc.get("category") or st["meta"].get("category", "Featured"),
                "reward": meta_doc.get("reward", st["meta"].get("reward", "")),
                "deadline": meta_doc.get("deadline") or st["meta"].get("deadline"),
                "is_kernels_only": bool(meta_doc.get("is_kernels_only", st["meta"].get("is_kernels_only"))),
                "awards_medals": bool(meta_doc.get("awards_medals", st["meta"].get("awards_medals"))),
                "higher_is_better": bool(meta_doc.get("higher_is_better", st["meta"].get("higher_is_better", True))),
                "ended": bool(meta_doc.get("ended", st["meta"].get("ended", False))),
                "team_count": int(meta_doc.get("team_count", st["meta"].get("team_count", 0))),
                "poll_count": int(meta_doc.get("poll_count", st["meta"].get("poll_count", 0))),
                "live_runtimes_count": int(meta_doc.get("live_runtimes_count", 0)),
                "updated_at": meta_doc.get("updated_at") or st["meta"].get("last_poll_at"),
                "data_path": f"comps/{slug}/leaderboard.json",
            }
        )

    index_items.sort(key=_sort_index_key)
    index_doc = {
        "updated_at": fmt_utc(utc_now()),
        "default_competition": COMPETITION_SLUG,
        "count": len(index_items),
        "competitions": index_items,
    }
    atomic_write_bytes(
        data_dir / "index.json",
        json.dumps(index_doc, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
    )

    # 6. Maintain root backwards-compatibility copies for name-that-llm
    ntl_dir = comps_root / COMPETITION_SLUG
    if (ntl_dir / "leaderboard.json").exists():
        for fname in ("leaderboard.json", "leaderboard.meta.json", "state.json.gz"):
            src = ntl_dir / fname
            if src.exists():
                shutil.copy2(src, data_dir / fname)

    print(
        f"[done] tracked={len(index_items)} comps, ok_polls={total_ok_polls}, "
        f"total_new_subs={total_new_subs}"
    )


if __name__ == "__main__":
    main()
