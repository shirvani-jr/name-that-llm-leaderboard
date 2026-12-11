"""Kaggle leaderboard fetcher & active competition discovery with proactive OAuth refresh.

Thread-safe for parallel multi-competition downloads: call `ensure_auth_token()`
once before fanning out concurrent `fetch_leaderboard_zip()` requests.
"""

from __future__ import annotations

import json
import os
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from kagglesdk import KaggleClient
from kagglesdk.competitions.types.competition_api_service import (
    ApiDownloadLeaderboardRequest,
    ApiListCompetitionsRequest,
    ApiListSubmissionsRequest,
)
from kagglesdk.competitions.types.competition_enums import CompetitionListTab, CompetitionSortBy
from kagglesdk.users.types.account_service import ApiVersion, GenerateAccessTokenRequest

from tracker import COMPETITION_SLUG, atomic_write_bytes, fmt_utc, make_short_name, parse_utc

REFRESH_MARGIN = timedelta(minutes=45)
TOKEN_LIFETIME = timedelta(hours=12)
EXCLUDED_CATEGORIES = {"Getting Started", "InClass", "Community"}

_auth_lock = threading.Lock()


def _load_oauth_creds(cache_path: Path | None) -> dict[str, Any] | None:
    """Load OAuth credentials preferring the freshest cached token with a valid refresh_token."""
    candidates: list[dict[str, Any]] = []

    if cache_path and cache_path.exists():
        try:
            d = json.loads(cache_path.read_text(encoding="utf-8"))
            if d.get("refresh_token"):
                candidates.append(d)
        except Exception:
            pass

    env_json = os.environ.get("KAGGLE_CREDENTIALS_JSON")
    if env_json:
        try:
            d = json.loads(env_json)
            if d.get("refresh_token"):
                candidates.append(d)
        except Exception:
            pass

    local_creds = Path.home() / ".kaggle" / "credentials.json"
    if local_creds.exists():
        try:
            d = json.loads(local_creds.read_text(encoding="utf-8"))
            if d.get("refresh_token"):
                candidates.append(d)
        except Exception:
            pass

    if not candidates:
        return None

    def exp_key(c: dict[str, Any]) -> datetime:
        exp = c.get("access_token_expiration")
        if not exp:
            return datetime.min.replace(tzinfo=timezone.utc)
        try:
            return parse_utc(exp)
        except Exception:
            return datetime.min.replace(tzinfo=timezone.utc)

    candidates.sort(key=exp_key, reverse=True)
    return candidates[0]


def _needs_refresh(creds: dict[str, Any]) -> bool:
    if not creds.get("access_token") or not creds.get("access_token_expiration"):
        return True
    try:
        exp = parse_utc(creds["access_token_expiration"])
    except Exception:
        return True
    return exp <= datetime.now(timezone.utc) + REFRESH_MARGIN


def _refresh_oauth_token(creds: dict[str, Any], cache_path: Path | None) -> dict[str, Any]:
    with KaggleClient() as client:
        req = GenerateAccessTokenRequest()
        req.refresh_token = creds["refresh_token"]
        req.api_version = ApiVersion.API_VERSION_V1
        req.expiration_duration = TOKEN_LIFETIME
        resp = client.users.account_client.generate_access_token(req)

    new_exp = datetime.now(timezone.utc) + timedelta(seconds=int(resp.expires_in or 43200))
    updated = {
        **creds,
        "access_token": resp.token,
        "access_token_expiration": new_exp.isoformat(),
    }
    if cache_path:
        atomic_write_bytes(cache_path, json.dumps(updated, indent=2).encode("utf-8"))
    return updated


def _build_client_kwargs(token_cache_path: Path | None, *, force_refresh: bool = False) -> dict[str, Any]:
    static_token = os.environ.get("KAGGLE_API_TOKEN")
    if static_token:
        return {"api_token": static_token}

    with _auth_lock:
        oauth_creds = _load_oauth_creds(token_cache_path)
        if oauth_creds:
            if force_refresh or _needs_refresh(oauth_creds):
                oauth_creds = _refresh_oauth_token(oauth_creds, token_cache_path)
            return {"api_token": oauth_creds["access_token"]}

    username = os.environ.get("KAGGLE_USERNAME")
    key = os.environ.get("KAGGLE_KEY")
    if not (username and key):
        legacy_file = Path.home() / ".kaggle" / "kaggle.json"
        if legacy_file.exists():
            d = json.loads(legacy_file.read_text(encoding="utf-8"))
            username, key = d.get("username"), d.get("key")
    if username and key:
        return {"username": username, "password": key}

    raise RuntimeError(
        "No Kaggle credentials found. Provide KAGGLE_CREDENTIALS_JSON, KAGGLE_API_TOKEN, "
        "KAGGLE_USERNAME+KAGGLE_KEY, or ~/.kaggle/credentials.json."
    )


def ensure_auth_token(token_cache_path: Path | None = None) -> None:
    """Warm/refresh OAuth token once before concurrent downloads."""
    _build_client_kwargs(token_cache_path, force_refresh=False)


def _download_with_client(client: KaggleClient, competition: str) -> bytes:
    req = ApiDownloadLeaderboardRequest()
    req.competition_name = competition
    resp = client.competitions.competition_api_client.download_leaderboard(req)
    resp.raise_for_status()
    content = resp.content
    if not content or len(content) < 50:
        raise RuntimeError(f"Empty or malformed leaderboard response ({len(content)} bytes)")
    return content


def fetch_leaderboard_zip(
    competition: str = COMPETITION_SLUG,
    *,
    token_cache_path: Path | None = None,
) -> bytes:
    """Download a competition's full public leaderboard ZIP into memory."""
    kwargs = _build_client_kwargs(token_cache_path, force_refresh=False)
    try:
        with KaggleClient(**kwargs) as client:
            return _download_with_client(client, competition)
    except Exception as exc:
        status = getattr(getattr(exc, "response", None), "status_code", None)
        if status in (401, 403) and "api_token" in kwargs and not os.environ.get("KAGGLE_API_TOKEN"):
            kwargs = _build_client_kwargs(token_cache_path, force_refresh=True)
            with KaggleClient(**kwargs) as client:
                return _download_with_client(client, competition)
        raise


def discover_active_competitions(
    *,
    token_cache_path: Path | None = None,
    max_pages: int = 4,
) -> list[dict[str, Any]]:
    """Discover all currently active Featured, Research, and Playground competitions."""
    kwargs = _build_client_kwargs(token_cache_path, force_refresh=False)
    now = datetime.now(timezone.utc)
    found: dict[str, dict[str, Any]] = {}

    with KaggleClient(**kwargs) as client:
        for sort_by in (
            CompetitionSortBy.COMPETITION_SORT_BY_LATEST_DEADLINE,
            CompetitionSortBy.COMPETITION_SORT_BY_RECENTLY_CREATED,
        ):
            for page in range(1, max_pages + 1):
                req = ApiListCompetitionsRequest()
                req.group = CompetitionListTab.COMPETITION_LIST_TAB_GENERAL
                req.sort_by = sort_by
                req.page = page
                resp = client.competitions.competition_api_client.list_competitions(req)
                items = resp.competitions or []
                if not items:
                    break
                for c in items:
                    dl = c.deadline
                    if not dl:
                        continue
                    if dl.tzinfo is None:
                        dl = dl.replace(tzinfo=timezone.utc)
                    if dl <= now:
                        continue
                    category = str(c.category or "")
                    if category in EXCLUDED_CATEGORIES:
                        continue
                    slug = (c.ref or "").rstrip("/").split("/")[-1]
                    if not slug:
                        continue
                    teams = int(c.team_count or 0)
                    if teams <= 0:
                        continue
                    title = (c.title or slug).strip()
                    start_date = (
                        c.enabled_date.strftime("%Y-%m-%d")
                        if c.enabled_date
                        else now.strftime("%Y-%m-%d")
                    )
                    found[slug] = {
                        "slug": slug,
                        "title": title,
                        "short_name": make_short_name(slug, title),
                        "category": category,
                        "reward": (c.reward or "").strip(),
                        "start_date": start_date,
                        "deadline": fmt_utc(dl),
                        "team_count_hint": teams,
                        "is_kernels_only": bool(getattr(c, "is_kernels_submissions_only", False)),
                        "awards_medals": bool(getattr(c, "awards_points", False)),
                        "user_has_entered": bool(getattr(c, "user_has_entered", False)),
                    }

    return list(found.values())


def fetch_own_submissions(
    competition: str,
    *,
    token_cache_path: Path | None = None,
    max_pages: int = 40,
) -> list[dict[str, Any]]:
    """Fetch the authenticated user's team submissions for a joined competition.

    Intentionally strips descriptions, error messages, and notebook URLs — returns
    strictly public score, UTC timestamp, status, submitter handle, and team name.
    """
    kwargs = _build_client_kwargs(token_cache_path, force_refresh=False)
    out: list[dict[str, Any]] = []
    page_token: str | None = None

    with KaggleClient(**kwargs) as client:
        for page in range(1, max_pages + 1):
            req = ApiListSubmissionsRequest()
            req.competition_name = competition
            req.page = page
            if page_token:
                req.page_token = page_token
            resp = client.competitions.competition_api_client.list_submissions(req)
            subs = resp.submissions or []
            if not subs:
                break
            for s in subs:
                d = getattr(s, "date", None)
                if d is not None and hasattr(d, "isoformat"):
                    date_str = d.isoformat()
                else:
                    date_str = str(d or "")
                out.append(
                    {
                        "date": date_str,
                        "public_score": str(getattr(s, "public_score", "") or "").strip(),
                        "status": str(getattr(s, "status", "") or ""),
                        "submitted_by": str(getattr(s, "submitted_by", "") or "").strip(),
                        "team_name": str(getattr(s, "team_name", "") or "").strip(),
                    }
                )
            nxt = getattr(resp, "next_page_token", None)
            if not nxt or nxt == page_token:
                break
            page_token = nxt

    return out
