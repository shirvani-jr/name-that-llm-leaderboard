"""Core state engine for the Multi-Competition Kaggle Historical Leaderboard Tracker.

Pure Python standard library — supports any Kaggle competition (higher-is-better
or lower-is-better, code or CSV/optimization, arbitrary score precision) while
preserving full backwards compatibility with existing `name-that-llm` state.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
import math
import os
import tempfile
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

COMPETITION_SLUG = "name-that-llm"
COMPETITION_TITLE = "Name That LLM"
COMPETITION_START_DATE = "2026-10-14"
COMPETITION_DEADLINE = "2027-01-14T23:59:00Z"

# Default runtime limits (minutes) + 30m Kaggle obfuscation variance
RUNTIME_LIMIT_MINUTES = 540
RUNTIME_OBFUSCATION_MINUTES = 30
MAX_DISPLAY_RUNTIME_MINUTES = RUNTIME_LIMIT_MINUTES + RUNTIME_OBFUSCATION_MINUTES  # 570 = 9h 30m

# Known competition-specific overrides (short display names & exact notebook runtime caps)
KNOWN_COMPETITION_OVERRIDES: dict[str, dict[str, Any]] = {
    "name-that-llm": {
        "short_name": "Name That LLM",
        "runtime_limit_minutes": 540,
        "max_display_runtime_minutes": 570,
    },
    "enveda-CASMI26-molecule-id-mass-spectra": {
        "short_name": "Enveda CASMI26",
        "runtime_limit_minutes": 540,
        "max_display_runtime_minutes": 570,
    },
    "generalist-gaming-agent": {
        "short_name": "Generalist Gaming",
        "runtime_limit_minutes": 540,
        "max_display_runtime_minutes": 570,
    },
    "santa-2026": {
        "short_name": "Santa 2026",
        "runtime_limit_minutes": 180,
        "max_display_runtime_minutes": 210,
    },
    "google-verifiable-quantum-circuit-compilation": {
        "short_name": "Quantum Compilation",
        "runtime_limit_minutes": 180,
        "max_display_runtime_minutes": 210,
    },
    "squares-in-squares": {
        "short_name": "Squares in Squares",
        "runtime_limit_minutes": 180,
        "max_display_runtime_minutes": 210,
    },
    "playground-series-s6e12": {
        "short_name": "Playground S6E12",
        "runtime_limit_minutes": 180,
        "max_display_runtime_minutes": 210,
    },
    "the-pokemon-company-ptcg-ai-battle-challenge-playground": {
        "short_name": "PTCG Playground",
        "runtime_limit_minutes": 360,
        "max_display_runtime_minutes": 390,
    },
}

# Only infer live runtimes when consecutive polls are within 30 minutes so that
# long outages never produce inflated runtimes, while tolerating cloud cron jitter.
MAX_POLL_GAP_SECONDS = 1800
MIDPOINT_GAP_THRESHOLD_SECONDS = 90
MAX_NEW_TEAM_RUNTIME_MINUTES = 1440
MAX_EVENTS_PER_DAY = 12
MAX_RECENT_SUB_DATES = 12
POST_DEADLINE_GRACE_HOURS = 48


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def fmt_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_utc(ts: str) -> datetime:
    """Parse Kaggle CSV/JSON UTC timestamps including >6-digit fractional seconds."""
    s = ts.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    if " " in s and "T" not in s:
        s = s.replace(" ", "T", 1)
    if "." in s:
        head, tail = s.split(".", 1)
        tz_part = ""
        for sep in ("+", "-"):
            if sep in tail:
                frac, rest = tail.split(sep, 1)
                tz_part = sep + rest
                tail = frac
                break
        tail = tail[:6].ljust(6, "0")
        s = f"{head}.{tail}{tz_part}"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def norm_sub_ts(ts: str) -> str:
    """Normalize a submission timestamp to canonical 'YYYY-MM-DD HH:MM:SS' UTC."""
    return parse_utc(ts).strftime("%Y-%m-%d %H:%M:%S")


def norm_score(raw: Any) -> str:
    """Validate and preserve Kaggle's exact numeric score string (arbitrary precision)."""
    s = str(raw).strip()
    if not s:
        return ""
    try:
        val = float(s)
        if math.isnan(val) or math.isinf(val):
            return ""
        return s
    except ValueError:
        return s


def score_val(s: str | None) -> float | None:
    if not s:
        return None
    try:
        return float(s)
    except ValueError:
        return None


def make_short_name(slug: str, title: str) -> str:
    if slug in KNOWN_COMPETITION_OVERRIDES:
        return KNOWN_COMPETITION_OVERRIDES[slug]["short_name"]
    t = (title or slug).strip()
    if " - " in t:
        left, right = t.split(" - ", 1)
        t = left if 4 <= len(left) <= 24 else right
    if len(t) > 24:
        t = t[:22].rstrip() + "…"
    return t


def detect_score_properties(rows: list[dict[str, Any]]) -> tuple[bool, int]:
    """Infer (higher_is_better, decimals) directly from ranked leaderboard rows."""
    higher_is_better = True
    vals = [score_val(r.get("score")) for r in rows]
    valid = [v for v in vals if v is not None]
    if len(valid) >= 2:
        # Compare rank #1 against the 90th-percentile / last score
        top = valid[0]
        tail = valid[int(len(valid) * 0.9)]
        if top < tail:
            higher_is_better = False
        elif top > tail:
            higher_is_better = True
        elif top < valid[-1]:
            higher_is_better = False

    decimals = 0
    for r in rows[:50]:
        s = (r.get("score") or "").strip()
        if "." in s and "e" not in s.lower():
            decimals = max(decimals, len(s.split(".", 1)[1]))
    return higher_is_better, min(decimals, 10)


def make_empty_state(comp_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    cfg = comp_cfg or {}
    slug = cfg.get("slug") or COMPETITION_SLUG
    title = cfg.get("title") or COMPETITION_TITLE
    overrides = KNOWN_COMPETITION_OVERRIDES.get(slug, {})
    is_kernels = bool(cfg.get("is_kernels_only", slug == COMPETITION_SLUG))
    default_rt_limit = 720 if is_kernels else 180
    rt_limit = int(overrides.get("runtime_limit_minutes", cfg.get("runtime_limit_minutes", default_rt_limit)))
    max_disp_rt = int(
        overrides.get(
            "max_display_runtime_minutes",
            cfg.get("max_display_runtime_minutes", rt_limit + RUNTIME_OBFUSCATION_MINUTES),
        )
    )
    return {
        "meta": {
            "competition": slug,
            "title": title,
            "short_name": cfg.get("short_name") or make_short_name(slug, title),
            "category": cfg.get("category") or "Featured",
            "reward": cfg.get("reward") or "",
            "start_date": cfg.get("start_date") or COMPETITION_START_DATE,
            "deadline": cfg.get("deadline") or COMPETITION_DEADLINE,
            "is_kernels_only": is_kernels,
            "awards_medals": bool(cfg.get("awards_medals", True)),
            "higher_is_better": bool(cfg.get("higher_is_better", True)),
            "score_decimals": int(cfg.get("score_decimals", 3)),
            "live_tracking_started_at": None,
            "runtime_limit_minutes": rt_limit,
            "runtime_obfuscation_minutes": RUNTIME_OBFUSCATION_MINUTES,
            "max_display_runtime_minutes": max_disp_rt,
            "last_poll_at": None,
            "last_change_at": None,
            "poll_count": 0,
            "team_count": 0,
            "ended": False,
            "has_private": False,
        },
        "positions": [],
        "last_seen": {},
        "history": {},
    }


def sync_competition_meta(state: dict[str, Any], comp_cfg: dict[str, Any]) -> None:
    """Merge freshly discovered Kaggle competition metadata into existing state."""
    meta = state["meta"]
    slug = comp_cfg.get("slug") or meta.get("competition") or COMPETITION_SLUG
    overrides = KNOWN_COMPETITION_OVERRIDES.get(slug, {})
    meta["competition"] = slug
    if comp_cfg.get("title"):
        meta["title"] = comp_cfg["title"]
    meta["short_name"] = comp_cfg.get("short_name") or make_short_name(slug, meta.get("title", slug))
    if comp_cfg.get("category"):
        meta["category"] = comp_cfg["category"]
    if comp_cfg.get("reward") is not None:
        meta["reward"] = comp_cfg["reward"]
    if comp_cfg.get("start_date"):
        # Keep earliest known start date
        cur_start = meta.get("start_date")
        if not cur_start or comp_cfg["start_date"] < cur_start:
            meta["start_date"] = comp_cfg["start_date"]
    if comp_cfg.get("deadline"):
        meta["deadline"] = comp_cfg["deadline"]
    if "is_kernels_only" in comp_cfg:
        meta["is_kernels_only"] = bool(comp_cfg["is_kernels_only"])
    if "awards_medals" in comp_cfg:
        meta["awards_medals"] = bool(comp_cfg["awards_medals"])
    if "user_has_entered" in comp_cfg:
        meta["user_has_entered"] = bool(comp_cfg["user_has_entered"])
    if overrides:
        meta["runtime_limit_minutes"] = overrides["runtime_limit_minutes"]
        meta["max_display_runtime_minutes"] = overrides["max_display_runtime_minutes"]
    elif "runtime_limit_minutes" not in meta:
        rt = 720 if meta.get("is_kernels_only") else 180
        meta["runtime_limit_minutes"] = rt
        meta["max_display_runtime_minutes"] = rt + RUNTIME_OBFUSCATION_MINUTES


def parse_leaderboard_csv_text(csv_text: str) -> list[dict[str, Any]]:
    """Parse Kaggle's downloaded public (or final) leaderboard CSV."""
    rows: list[dict[str, Any]] = []
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    for r in reader:
        tid = (r.get("TeamId") or "").strip()
        if not tid:
            continue
        rank_raw = (r.get("Rank") or "").strip()
        try:
            rank = int(rank_raw)
        except ValueError:
            continue
        # Kaggle includes unranked sample/benchmark rows with Rank == 0
        if rank <= 0:
            continue
        subs_raw = (r.get("SubmissionCount") or "").strip()
        try:
            subs = int(subs_raw)
        except ValueError:
            subs = 0
        sub_date_raw = (r.get("LastSubmissionDate") or "").strip()
        if not sub_date_raw:
            continue
        row: dict[str, Any] = {
            "rank": rank,
            "team_id": tid,
            "team_name": (r.get("TeamName") or "").strip(),
            "last_submission_date": norm_sub_ts(sub_date_raw),
            "score": norm_score(r.get("Score", "")),
            "submission_count": subs,
            "members": (r.get("TeamMemberUserNames") or "").strip(),
        }
        if r.get("PrivateScore") not in (None, ""):
            row["private_score"] = norm_score(r["PrivateScore"])
        if r.get("PrivateRank") not in (None, ""):
            try:
                row["private_rank"] = int(r["PrivateRank"])
            except ValueError:
                pass
        rows.append(row)
    rows.sort(key=lambda x: x["rank"])
    return rows


def parse_leaderboard_zip_bytes(zip_bytes: bytes) -> tuple[list[dict[str, Any]], str | None]:
    """Extract and parse the CSV from Kaggle's leaderboard download ZIP."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if not csv_names:
            raise ValueError("Leaderboard ZIP contains no CSV file")
        name = csv_names[0]
        raw = zf.read(name).decode("utf-8-sig")
    return parse_leaderboard_csv_text(raw), name


def parse_skill_json_snapshot(data: dict[str, Any]) -> tuple[list[dict[str, Any]], datetime | None]:
    """Parse partial top-N JSON snapshots saved by .kaggle-skill/leaderboard."""
    snap_dt = parse_utc(data["time"]) if data.get("time") else None
    rows: list[dict[str, Any]] = []
    for r in data.get("rows", []):
        tid = str(r.get("team_id") or "").strip()
        if not tid or not r.get("date"):
            continue
        rows.append(
            {
                "rank": int(r["rank"]),
                "team_id": tid,
                "team_name": str(r.get("team") or "").strip(),
                "last_submission_date": norm_sub_ts(r["date"]),
                "score": norm_score(r.get("score", "")),
                "submission_count": None,
                "members": "",
            }
        )
    return rows, snap_dt


def compute_medal_lines(positions: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Compute Kaggle official medal cutoffs for Featured/Research competitions."""
    n = len(positions)
    if n == 0:
        return {}
    if n >= 1000:
        gold_rank = 10 + (n // 500)
        silver_rank = int(n * 0.05)
        bronze_rank = int(n * 0.10)
    elif n >= 250:
        gold_rank = 10 + (n // 500)
        silver_rank = 50
        bronze_rank = 100
    elif n >= 100:
        gold_rank = 10
        silver_rank = int(n * 0.20)
        bronze_rank = int(n * 0.40)
    else:
        gold_rank = max(1, int(n * 0.10))
        silver_rank = max(1, int(n * 0.20))
        bronze_rank = max(1, int(n * 0.40))

    def cutoff(rank_idx: int) -> dict[str, Any]:
        idx = min(max(rank_idx - 1, 0), n - 1)
        entry = positions[idx]
        return {"rank": rank_idx, "score": entry["score"]}

    return {
        "gold": cutoff(gold_rank),
        "silver": cutoff(silver_rank),
        "bronze": cutoff(bronze_rank),
    }


def is_past_grace_period(meta: dict[str, Any], now: datetime | None = None) -> bool:
    """Return True if a competition's deadline + post-deadline grace window has elapsed."""
    dl_str = meta.get("deadline")
    if not dl_str:
        return False
    now = now or utc_now()
    try:
        dl = parse_utc(dl_str)
    except Exception:
        return False
    return now > dl + timedelta(hours=POST_DEADLINE_GRACE_HOURS)


def ingest_snapshot(
    state: dict[str, Any],
    rows: list[dict[str, Any]],
    poll_dt: datetime,
    *,
    live: bool = True,
    is_full_snapshot: bool = True,
) -> dict[str, Any]:
    """Update persistent tracker state from a parsed leaderboard snapshot."""
    poll_dt = poll_dt.astimezone(timezone.utc)
    meta = state["meta"]
    last_seen: dict[str, dict[str, Any]] = state["last_seen"]
    history: dict[str, dict[str, dict[str, Any]]] = state["history"]

    if is_full_snapshot and len(rows) >= 2:
        hib, dec = detect_score_properties(rows)
        meta["higher_is_better"] = hib
        meta["score_decimals"] = dec

    prev_poll_iso = meta.get("last_poll_at")
    prev_poll_dt = parse_utc(prev_poll_iso) if prev_poll_iso else None
    is_continuous = False
    gap_sec = 0.0
    if live and prev_poll_dt is not None:
        gap_sec = (poll_dt - prev_poll_dt).total_seconds()
        is_continuous = 0 <= gap_sec <= MAX_POLL_GAP_SECONDS

    if live and not meta.get("live_tracking_started_at"):
        meta["live_tracking_started_at"] = fmt_utc(poll_dt)

    new_submissions = 0
    score_changes = 0
    has_private = bool(meta.get("has_private"))

    for row in rows:
        tid = row["team_id"]
        sub_ts = row["last_submission_date"]
        day = sub_ts[:10]
        score = row["score"]
        subs = row["submission_count"]
        prev = last_seen.get(tid)

        if "private_score" in row:
            has_private = True

        team_hist = history.setdefault(tid, {})

        if not live or not is_continuous:
            cell = team_hist.get(day)
            if cell is None:
                team_hist[day] = {"s": score, "r": None, "n": 0, "e": []}
            else:
                if score:
                    cell["s"] = score
        else:
            sub_dt = parse_utc(sub_ts)
            if prev_poll_dt is not None and gap_sec > MIDPOINT_GAP_THRESHOLD_SECONDS:
                lower_dt = max(prev_poll_dt, sub_dt)
                est_finish_dt = lower_dt + (poll_dt - lower_dt) / 2
            else:
                est_finish_dt = poll_dt

            elapsed_min_float = (est_finish_dt - sub_dt).total_seconds() / 60.0
            if -3.0 <= elapsed_min_float < 0.0:
                elapsed_min_float = 0.0

            is_new_sub = False
            if prev is None:
                if 0.0 <= elapsed_min_float <= MAX_NEW_TEAM_RUNTIME_MINUTES:
                    is_new_sub = True
            else:
                prev_sub = prev.get("sub_date")
                recent = prev.get("recent_subs") or ([prev_sub] if prev_sub else [])
                if sub_ts != prev_sub and sub_ts not in recent:
                    is_new_sub = True

            if is_new_sub:
                new_submissions += 1
                runtime_min: int | None = (
                    int(round(elapsed_min_float)) if elapsed_min_float >= 0.0 else None
                )
                prev_score = prev.get("score") if prev else None
                prev_sv = score_val(prev_score)
                cur_sv = score_val(score)
                improved_score: str | None = None
                if prev is None or (cur_sv is not None and prev_sv != cur_sv):
                    improved_score = score
                    score_changes += 1

                cell = team_hist.get(day)
                if cell is None:
                    cell = {"s": score, "r": runtime_min, "n": 0, "e": []}
                    team_hist[day] = cell
                else:
                    if score:
                        cell["s"] = score
                    if runtime_min is not None:
                        cell["r"] = runtime_min

                cell["n"] = int(cell.get("n") or 0) + 1
                events: list[list[Any]] = cell.setdefault("e", [])
                hhmm = sub_ts[11:16]
                if not events or events[-1][0] != hhmm or events[-1][1] != runtime_min:
                    events.append([hhmm, runtime_min, improved_score])
                    if len(events) > MAX_EVENTS_PER_DAY:
                        del events[:-MAX_EVENTS_PER_DAY]
            else:
                prev_score = prev.get("score") if prev else None
                if prev is not None and score and score != prev_score:
                    score_changes += 1
                    cell = team_hist.setdefault(day, {"s": score, "r": None, "n": 0, "e": []})
                    cell["s"] = score

        if prev is None:
            recent_subs = [sub_ts]
        else:
            recent_subs = list(prev.get("recent_subs") or [])
            if sub_ts not in recent_subs:
                recent_subs.append(sub_ts)
                if len(recent_subs) > MAX_RECENT_SUB_DATES:
                    recent_subs = recent_subs[-MAX_RECENT_SUB_DATES:]

        last_seen[tid] = {
            "sub_date": sub_ts,
            "recent_subs": recent_subs,
            "subs": subs if subs is not None else (prev.get("subs", 0) if prev else 0),
            "score": score or (prev.get("score", "") if prev else ""),
            "rank": row["rank"],
            "team": row["team_name"] or (prev.get("team", "") if prev else ""),
            "members": row["members"] or (prev.get("members", "") if prev else ""),
        }

    if is_full_snapshot:
        state["positions"] = [
            {
                "rank": r["rank"],
                "team_id": r["team_id"],
                "team_name": r["team_name"],
                "score": r["score"],
                "submission_count": r["submission_count"],
                "members": r["members"],
                "last_submission_date": r["last_submission_date"],
                **(
                    {"private_rank": r["private_rank"], "private_score": r["private_score"]}
                    if "private_score" in r
                    else {}
                ),
            }
            for r in rows
        ]
        meta["team_count"] = len(rows)

    meta["has_private"] = has_private
    if meta.get("deadline"):
        try:
            meta["ended"] = poll_dt > parse_utc(meta["deadline"])
        except Exception:
            pass

    if live:
        meta["last_poll_at"] = fmt_utc(poll_dt)
        meta["poll_count"] = int(meta.get("poll_count") or 0) + 1
        if new_submissions > 0 or score_changes > 0 or not meta.get("last_change_at"):
            meta["last_change_at"] = fmt_utc(poll_dt)

    return {
        "teams_seen": len(rows),
        "new_submissions": new_submissions,
        "score_changes": score_changes,
        "continuous_runtime_tracking": is_continuous,
    }


def _find_own_team_id(
    state: dict[str, Any],
    submissions: list[dict[str, Any]],
) -> str | None:
    """Locate the authenticated user's team_id in state['positions']."""
    usernames = {
        str(s.get("submitted_by") or "").strip().lower()
        for s in submissions
        if s.get("submitted_by")
    }
    team_names = {
        str(s.get("team_name") or "").strip()
        for s in submissions
        if s.get("team_name")
    }
    # Prefer exact username match in TeamMemberUserNames (immune to team renames)
    if usernames:
        for p in state.get("positions", []):
            members = {m.strip().lower() for m in str(p.get("members") or "").split(",") if m.strip()}
            if members & usernames:
                return str(p["team_id"])
    # Fallback to exact TeamName match
    if team_names:
        for p in state.get("positions", []):
            if str(p.get("team_name") or "").strip() in team_names:
                return str(p["team_id"])
    return None


def ingest_own_submissions(
    state: dict[str, Any],
    submissions: list[dict[str, Any]],
) -> dict[str, Any]:
    """Backfill/enrich the authenticated user's own team history from Kaggle submissions.

    Uses strictly public score + UTC timestamp (never descriptions/URLs), replaces
    incomplete pre-merge snapshots with the team's authoritative chronological
    submission record, and preserves any live-inferred runtimes already captured.
    """
    if not submissions:
        return {"matched": False, "scored_subs": 0, "days": 0}

    own_tid = _find_own_team_id(state, submissions)
    if not own_tid:
        return {"matched": False, "scored_subs": 0, "days": 0}

    scored: list[tuple[datetime, str, str]] = []
    for s in submissions:
        status = str(s.get("status") or "").upper()
        if "COMPLETE" not in status:
            continue
        score = norm_score(s.get("public_score", ""))
        if not score or score_val(score) is None:
            continue
        raw_date = s.get("date")
        if not raw_date:
            continue
        try:
            dt = parse_utc(str(raw_date))
        except Exception:
            continue
        scored.append((dt, dt.strftime("%Y-%m-%d %H:%M:%S"), score))

    if not scored:
        return {"matched": True, "team_id": own_tid, "scored_subs": 0, "days": 0}

    scored.sort(key=lambda x: x[0])

    meta = state["meta"]
    hib = bool(meta.get("higher_is_better", True))
    old_hist: dict[str, dict[str, Any]] = state.get("history", {}).get(own_tid, {})

    by_day: dict[str, list[tuple[str, str]]] = {}
    for _, ts_str, score in scored:
        day = ts_str[:10]
        hhmm = ts_str[11:16]
        by_day.setdefault(day, []).append((hhmm, score))

    new_hist: dict[str, dict[str, Any]] = {}
    running_best_val: float | None = None
    running_best_str: str = ""

    for day in sorted(by_day):
        day_subs = by_day[day]
        existing_cell = old_hist.get(day) or {}
        rt_by_hhmm: dict[str, int] = {}
        for ev in existing_cell.get("e") or []:
            if isinstance(ev, list) and len(ev) >= 2 and ev[0] and ev[1] is not None:
                rt_by_hhmm[str(ev[0])] = int(ev[1])

        events: list[list[Any]] = []
        latest_rt: int | None = None
        for hhmm, sc in day_subs:
            sv = score_val(sc)
            if sv is not None:
                if running_best_val is None or (hib and sv > running_best_val) or (not hib and sv < running_best_val):
                    running_best_val = sv
                    running_best_str = sc
            ev_rt = rt_by_hhmm.get(hhmm)
            if ev_rt is not None:
                latest_rt = ev_rt
            events.append([hhmm, ev_rt, sc])

        if latest_rt is None and existing_cell.get("r") is not None:
            latest_rt = int(existing_cell["r"])

        if len(events) > MAX_EVENTS_PER_DAY:
            events = events[-MAX_EVENTS_PER_DAY:]

        new_hist[day] = {
            "s": running_best_str,
            "r": latest_rt,
            "n": len(day_subs),
            "e": events,
        }

    # Keep any live-polled days strictly newer than the latest submission returned by API
    latest_api_day = max(by_day)
    for day, cell in old_hist.items():
        if day > latest_api_day:
            new_hist[day] = cell

    state.setdefault("history", {})[own_tid] = new_hist
    meta["own_team_id"] = own_tid
    # Record the current leaderboard SubmissionCount so we only re-sync on new subs
    for p in state.get("positions", []):
        if str(p["team_id"]) == own_tid:
            meta["own_subs_synced_count"] = int(p.get("submission_count") or 0)
            break

    return {
        "matched": True,
        "team_id": own_tid,
        "scored_subs": len(scored),
        "days": len(new_hist),
    }


def build_public_payload(state: dict[str, Any]) -> dict[str, Any]:
    """Build compact JSON payload served to the static GitHub Pages frontend."""
    meta = state["meta"]
    start_date = meta.get("start_date") or COMPETITION_START_DATE
    positions_raw: list[dict[str, Any]] = state.get("positions", [])
    has_private = bool(meta.get("has_private"))
    awards_medals = bool(meta.get("awards_medals", True))

    positions: list[list[Any]] = []
    active_ids: set[str] = set()
    for p in positions_raw:
        tid = p["team_id"]
        active_ids.add(tid)
        entry: list[Any] = [
            tid,
            p["team_name"],
            p["rank"],
            p["submission_count"],
            p["score"],
            p.get("members", ""),
            p.get("last_submission_date", ""),
        ]
        if has_private:
            entry.append(p.get("private_rank"))
            entry.append(p.get("private_score"))
        positions.append(entry)

    compact_history: dict[str, dict[str, list[Any]]] = {}
    raw_history: dict[str, dict[str, dict[str, Any]]] = state.get("history", {})
    live_runtimes_count = 0
    for tid in active_ids:
        th = raw_history.get(tid)
        if not th:
            continue
        out_days: dict[str, list[Any]] = {}
        for day, cell in sorted(th.items()):
            if day < start_date:
                continue
            s = cell.get("s") or ""
            r = cell.get("r")
            if r is not None:
                live_runtimes_count += 1
            n = int(cell.get("n") or 0)
            e = cell.get("e") or []
            if e:
                out_days[day] = [s, r, n, e]
            elif n > 0 or r is not None:
                out_days[day] = [s, r, n]
            else:
                out_days[day] = [s, None]
        if out_days:
            compact_history[tid] = out_days

    slug = meta.get("competition") or COMPETITION_SLUG
    title = meta.get("title") or COMPETITION_TITLE
    return {
        "meta": {
            "competition": slug,
            "title": title,
            "short_name": meta.get("short_name") or make_short_name(slug, title),
            "category": meta.get("category") or "Featured",
            "reward": meta.get("reward") or "",
            "start_date": start_date,
            "deadline": meta.get("deadline"),
            "is_kernels_only": bool(meta.get("is_kernels_only", True)),
            "awards_medals": awards_medals,
            "higher_is_better": bool(meta.get("higher_is_better", True)),
            "score_decimals": int(meta.get("score_decimals", 3)),
            "live_since": meta.get("live_tracking_started_at"),
            "updated_at": meta.get("last_poll_at"),
            "last_change_at": meta.get("last_change_at"),
            "poll_count": meta.get("poll_count", 0),
            "team_count": len(positions),
            "live_runtimes_count": live_runtimes_count,
            "runtime_limit_min": meta.get("runtime_limit_minutes", RUNTIME_LIMIT_MINUTES),
            "max_runtime_min": meta.get("max_display_runtime_minutes", MAX_DISPLAY_RUNTIME_MINUTES),
            "ended": bool(meta.get("ended")),
            "has_private": has_private,
            "medal_lines": compute_medal_lines(positions_raw) if awards_medals else {},
        },
        "positions": positions,
        "history": compact_history,
    }


def atomic_write_bytes(path: Path, data: bytes) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(dir=str(path.parent), prefix=f".{path.name}.", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def save_all_artifacts(
    state: dict[str, Any],
    data_dir: Path,
    *,
    write_uncompressed_json: bool = True,
    write_state_gz: bool = True,
) -> dict[str, Any]:
    """Persist state, public leaderboard JSON/gzip, and metadata atomically."""
    data_dir.mkdir(parents=True, exist_ok=True)
    state_bytes = json.dumps(state, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if write_state_gz:
        atomic_write_bytes(data_dir / "state.json.gz", gzip.compress(state_bytes, compresslevel=6))
    else:
        atomic_write_bytes(data_dir / "state.json", state_bytes)

    payload = build_public_payload(state)
    payload_bytes = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    gz_bytes = gzip.compress(payload_bytes, compresslevel=6)
    etag = f'"{hashlib.sha256(payload_bytes).hexdigest()[:16]}"'

    if write_uncompressed_json:
        atomic_write_bytes(data_dir / "leaderboard.json", payload_bytes)
    atomic_write_bytes(data_dir / "leaderboard.json.gz", gz_bytes)
    pm = payload["meta"]
    meta_doc = {
        "competition": pm["competition"],
        "title": pm["title"],
        "short_name": pm["short_name"],
        "category": pm["category"],
        "reward": pm["reward"],
        "deadline": pm["deadline"],
        "is_kernels_only": pm["is_kernels_only"],
        "awards_medals": pm["awards_medals"],
        "higher_is_better": pm["higher_is_better"],
        "ended": pm["ended"],
        "etag": etag,
        "updated_at": pm["updated_at"],
        "last_change_at": pm["last_change_at"],
        "team_count": pm["team_count"],
        "poll_count": pm["poll_count"],
        "live_runtimes_count": pm["live_runtimes_count"],
        "raw_bytes": len(payload_bytes),
        "gz_bytes": len(gz_bytes),
    }
    atomic_write_bytes(
        data_dir / "leaderboard.meta.json",
        json.dumps(meta_doc, separators=(",", ":")).encode("utf-8"),
    )
    return meta_doc


def load_state(data_dir: Path, comp_cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    gz_path = data_dir / "state.json.gz"
    if gz_path.exists():
        state = json.loads(gzip.decompress(gz_path.read_bytes()).decode("utf-8"))
        if comp_cfg:
            sync_competition_meta(state, comp_cfg)
        return state
    state_path = data_dir / "state.json"
    if state_path.exists():
        with open(state_path, "r", encoding="utf-8") as f:
            state = json.load(f)
        if comp_cfg:
            sync_competition_meta(state, comp_cfg)
        return state
    return make_empty_state(comp_cfg)
