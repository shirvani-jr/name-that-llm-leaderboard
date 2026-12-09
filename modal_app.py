"""Modal 24/7 backend for the Name That LLM Historical Leaderboard Tracker.

Components:
1. `poll_leaderboard`: Runs every 1 minute (`modal.Period(minutes=1)`), fetches
   the public leaderboard ZIP from Kaggle, updates persistent state on a
   Modal Volume, and writes pre-compressed `leaderboard.json.gz`.
2. `api`: Lightweight FastAPI ASGI endpoint serving `/leaderboard.json`
   (with CORS, gzip, ETag/304, and short in-RAM caching) and `/health`.

Deploy:
    modal deploy modal_app.py

Trigger an immediate poll:
    modal run modal_app.py::poll_once
"""

from __future__ import annotations

import gzip
import json
import time
from pathlib import Path
from typing import Any

import modal

APP_NAME = "name-that-llm-leaderboard"
VOLUME_NAME = "name-that-llm-lb-vol"
SECRET_NAME = "kaggle-auth"
DATA_DIR = Path("/data")
TOKEN_CACHE_PATH = DATA_DIR / "kaggle_token_cache.json"

BASE_DIR = Path(__file__).resolve().parent

image = (
    modal.Image.debian_slim(python_version="3.12")
    .pip_install("kagglesdk>=0.1.35", "fastapi[standard]>=0.115.0", "requests>=2.31.0")
    .add_local_file(BASE_DIR / "tracker.py", "/root/tracker.py")
    .add_local_file(BASE_DIR / "kaggle_fetcher.py", "/root/kaggle_fetcher.py")
)

app = modal.App(APP_NAME)
vol = modal.Volume.from_name(VOLUME_NAME, create_if_missing=True)
kaggle_secret = modal.Secret.from_name(SECRET_NAME)


def _run_poll() -> dict[str, Any]:
    from kaggle_fetcher import fetch_leaderboard_zip
    from tracker import (
        COMPETITION_SLUG,
        ingest_snapshot,
        load_state,
        parse_leaderboard_zip_bytes,
        save_all_artifacts,
        utc_now,
    )

    vol.reload()
    state = load_state(DATA_DIR)

    t0 = time.monotonic()
    zip_bytes = fetch_leaderboard_zip(COMPETITION_SLUG, token_cache_path=TOKEN_CACHE_PATH)
    poll_dt = utc_now()
    rows, inner_name = parse_leaderboard_zip_bytes(zip_bytes)

    stats = ingest_snapshot(state, rows, poll_dt, live=True, is_full_snapshot=True)
    meta = save_all_artifacts(state, DATA_DIR)
    vol.commit()
    elapsed = time.monotonic() - t0

    summary = {
        "file": inner_name,
        "elapsed_sec": round(elapsed, 2),
        **stats,
        "gz_bytes": meta["gz_bytes"],
        "etag": meta["etag"],
        "updated_at": meta["updated_at"],
    }
    print(f"[poll] {json.dumps(summary)}")
    return summary


@app.function(
    image=image,
    volumes={str(DATA_DIR): vol},
    secrets=[kaggle_secret],
    schedule=modal.Period(minutes=1),
    cpu=0.125,
    memory=256,
    scaledown_window=2,
    timeout=50,
    max_containers=1,
)
def poll_leaderboard() -> dict[str, Any]:
    return _run_poll()


@app.local_entrypoint()
def poll_once() -> None:
    """Manually trigger one poll on Modal to verify credentials and state."""
    res = poll_leaderboard.remote()
    print("Poll result:", json.dumps(res, indent=2))


@app.function(
    image=image,
    volumes={str(DATA_DIR): vol},
    cpu=0.125,
    memory=256,
    scaledown_window=15,
    max_containers=2,
)
@modal.concurrent(max_inputs=100)
@modal.asgi_app()
def api():
    from fastapi import FastAPI, Request, Response
    from fastapi.middleware.cors import CORSMiddleware
    from fastapi.responses import JSONResponse

    web = FastAPI(title="Name That LLM Historical Leaderboard API")
    web.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["GET", "HEAD", "OPTIONS"],
        allow_headers=["*"],
        expose_headers=["ETag", "X-Updated-At", "X-Team-Count"],
    )

    # Lightweight per-container RAM cache so dozens of concurrent Kagglers share
    # one in-memory gzip buffer and reload the Volume at most every 20 seconds.
    cache: dict[str, Any] = {
        "checked_at": 0.0,
        "etag": None,
        "meta": None,
        "gz_bytes": None,
    }
    RELOAD_TTL_SEC = 20.0

    def _get_cached() -> tuple[bytes | None, dict[str, Any] | None]:
        now = time.monotonic()
        if cache["gz_bytes"] is not None and (now - cache["checked_at"]) < RELOAD_TTL_SEC:
            return cache["gz_bytes"], cache["meta"]

        vol.reload()
        gz_path = DATA_DIR / "leaderboard.json.gz"
        meta_path = DATA_DIR / "leaderboard.meta.json"
        if not gz_path.exists() or not meta_path.exists():
            cache["checked_at"] = now
            return None, None

        meta_doc = json.loads(meta_path.read_text(encoding="utf-8"))
        if meta_doc.get("etag") != cache["etag"] or cache["gz_bytes"] is None:
            cache["gz_bytes"] = gz_path.read_bytes()
            cache["etag"] = meta_doc.get("etag")
        cache["meta"] = meta_doc
        cache["checked_at"] = now
        return cache["gz_bytes"], cache["meta"]

    @web.get("/leaderboard.json")
    def get_leaderboard(request: Request) -> Response:
        gz_bytes, meta_doc = _get_cached()
        if gz_bytes is None or meta_doc is None:
            return JSONResponse(
                {"error": "Leaderboard data not yet initialized"},
                status_code=503,
            )

        etag = meta_doc.get("etag", "")
        inm = request.headers.get("if-none-match", "")
        common_headers = {
            "ETag": etag,
            "Cache-Control": "public, max-age=50, stale-while-revalidate=30",
            "Vary": "Accept-Encoding",
            "X-Updated-At": str(meta_doc.get("updated_at") or ""),
            "X-Team-Count": str(meta_doc.get("team_count") or 0),
        }

        if etag and inm == etag:
            return Response(status_code=304, headers=common_headers)

        accept_enc = request.headers.get("accept-encoding", "").lower()
        if "gzip" in accept_enc:
            return Response(
                content=gz_bytes,
                media_type="application/json",
                headers={**common_headers, "Content-Encoding": "gzip"},
            )
        return Response(
            content=gzip.decompress(gz_bytes),
            media_type="application/json",
            headers=common_headers,
        )

    @web.get("/health")
    def health() -> dict[str, Any]:
        _, meta_doc = _get_cached()
        if not meta_doc:
            return {"status": "initializing"}
        return {"status": "ok", **meta_doc}

    @web.get("/")
    def root() -> dict[str, Any]:
        _, meta_doc = _get_cached()
        return {
            "service": "Name That LLM Historical Leaderboard API",
            "endpoints": {"data": "/leaderboard.json", "health": "/health"},
            "status": "ok" if meta_doc else "initializing",
            "updated_at": meta_doc.get("updated_at") if meta_doc else None,
            "team_count": meta_doc.get("team_count") if meta_doc else 0,
        }

    return web
