"""Kaggle leaderboard fetcher with proactive OAuth token refresh.

Supports:
1. OAuth credentials JSON via env var `KAGGLE_CREDENTIALS_JSON` (Modal Secret)
   with persistent token cache on disk/Volume so access tokens auto-refresh
   proactively before their 12h expiry.
2. Direct `KAGGLE_API_TOKEN` env var.
3. Legacy `KAGGLE_USERNAME` + `KAGGLE_KEY` env vars.
4. Local `~/.kaggle/credentials.json` or `~/.kaggle/kaggle.json`.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from kagglesdk import KaggleClient
from kagglesdk.competitions.types.competition_api_service import ApiDownloadLeaderboardRequest
from kagglesdk.users.types.account_service import ApiVersion, GenerateAccessTokenRequest

from tracker import COMPETITION_SLUG, atomic_write_bytes, parse_utc

REFRESH_MARGIN = timedelta(minutes=45)
TOKEN_LIFETIME = timedelta(hours=12)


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

    # Prefer whichever candidate has the latest access_token_expiration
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
    """Download the full competition public leaderboard ZIP into memory."""
    # 1. Explicit static API token
    static_token = os.environ.get("KAGGLE_API_TOKEN")
    if static_token:
        with KaggleClient(api_token=static_token) as client:
            return _download_with_client(client, competition)

    # 2. OAuth credentials with proactive refresh (Kaggle CLI v2 format)
    oauth_creds = _load_oauth_creds(token_cache_path)
    if oauth_creds:
        if _needs_refresh(oauth_creds):
            oauth_creds = _refresh_oauth_token(oauth_creds, token_cache_path)
        try:
            with KaggleClient(api_token=oauth_creds["access_token"]) as client:
                return _download_with_client(client, competition)
        except Exception as exc:
            status = getattr(getattr(exc, "response", None), "status_code", None)
            if status in (401, 403):
                oauth_creds = _refresh_oauth_token(oauth_creds, token_cache_path)
                with KaggleClient(api_token=oauth_creds["access_token"]) as client:
                    return _download_with_client(client, competition)
            raise

    # 3. Legacy username + key
    username = os.environ.get("KAGGLE_USERNAME")
    key = os.environ.get("KAGGLE_KEY")
    if not (username and key):
        legacy_file = Path.home() / ".kaggle" / "kaggle.json"
        if legacy_file.exists():
            d = json.loads(legacy_file.read_text(encoding="utf-8"))
            username, key = d.get("username"), d.get("key")
    if username and key:
        with KaggleClient(username=username, password=key) as client:
            return _download_with_client(client, competition)

    raise RuntimeError(
        "No Kaggle credentials found. Provide KAGGLE_CREDENTIALS_JSON, KAGGLE_API_TOKEN, "
        "KAGGLE_USERNAME+KAGGLE_KEY, or ~/.kaggle/credentials.json."
    )
