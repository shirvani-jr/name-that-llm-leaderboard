"""Local development & self-hosted server for the Name That LLM leaderboard tracker.

Serves the static frontend (`docs/index.html`) AND `/leaderboard.json` from a local
data directory, with optional `--poll-seconds 60` background polling.

Usage:
    python local_server.py --data ./local_data --port 8765
    python local_server.py --data ./local_data --port 8765 --poll-seconds 60
"""

from __future__ import annotations

import argparse
import gzip
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import urlparse

from tracker import COMPETITION_SLUG, ingest_snapshot, load_state, parse_leaderboard_zip_bytes, save_all_artifacts, utc_now


def _poll_loop(data_dir: Path, interval: int, competition: str) -> None:
    from kaggle_fetcher import fetch_leaderboard_zip

    token_cache = data_dir / "kaggle_token_cache.json"
    while True:
        try:
            state = load_state(data_dir)
            zip_bytes = fetch_leaderboard_zip(competition, token_cache_path=token_cache)
            now = utc_now()
            rows, inner = parse_leaderboard_zip_bytes(zip_bytes)
            stats = ingest_snapshot(state, rows, now, live=True, is_full_snapshot=True)
            meta = save_all_artifacts(state, data_dir)
            print(f"[local poll] {now.isoformat()} | {inner} | {stats} | gz={meta['gz_bytes']}B")
        except Exception as exc:
            print(f"[local poll error] {exc}")
        time.sleep(interval)


def main() -> None:
    parser = argparse.ArgumentParser(description="Local preview/dev server for leaderboard tracker")
    parser.add_argument("--data", default="./local_data", help="Directory containing leaderboard.json.gz")
    parser.add_argument("--docs", default="./docs", help="Directory containing index.html")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--poll-seconds", type=int, default=0, help="Enable local polling every N seconds (0=off)")
    parser.add_argument("--competition", default=COMPETITION_SLUG)
    args = parser.parse_args()

    data_dir = Path(args.data).resolve()
    docs_dir = Path(args.docs).resolve()

    if args.poll_seconds > 0:
        t = threading.Thread(
            target=_poll_loop,
            args=(data_dir, args.poll_seconds, args.competition),
            daemon=True,
        )
        t.start()

    class Handler(BaseHTTPRequestHandler):
        def _send_cors(self) -> None:
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Expose-Headers", "ETag")

        def do_GET(self) -> None:
            path = urlparse(self.path).path
            if path in ("/", "/index.html"):
                html_path = docs_dir / "index.html"
                body = html_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self._send_cors()
                self.end_headers()
                self.wfile.write(body)
                return

            if path == "/index.json":
                idx_path = data_dir / "index.json"
                if not idx_path.exists():
                    self.send_response(404)
                    self.end_headers()
                    return
                raw = idx_path.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(raw)))
                self._send_cors()
                self.end_headers()
                self.wfile.write(raw)
                return

            if path == "/leaderboard.json" or (path.startswith("/comps/") and path.endswith("/leaderboard.json")):
                rel_dir = data_dir if path == "/leaderboard.json" else (data_dir / path.lstrip("/")).parent
                gz_path = rel_dir / "leaderboard.json.gz"
                json_path = rel_dir / "leaderboard.json"
                meta_path = rel_dir / "leaderboard.meta.json"
                if not gz_path.exists() and not json_path.exists():
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'{"error":"no data"}')
                    return
                meta_doc = json.loads(meta_path.read_text(encoding="utf-8")) if meta_path.exists() else {}
                etag = meta_doc.get("etag", "")
                if etag and self.headers.get("If-None-Match") == etag:
                    self.send_response(304)
                    self.send_header("ETag", etag)
                    self._send_cors()
                    self.end_headers()
                    return
                accept_enc = (self.headers.get("Accept-Encoding") or "").lower()
                if "gzip" in accept_enc and gz_path.exists():
                    gz_bytes = gz_path.read_bytes()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Encoding", "gzip")
                    self.send_header("Content-Length", str(len(gz_bytes)))
                    if etag:
                        self.send_header("ETag", etag)
                    self._send_cors()
                    self.end_headers()
                    self.wfile.write(gz_bytes)
                else:
                    raw = json_path.read_bytes() if json_path.exists() else gzip.decompress(gz_path.read_bytes())
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(len(raw)))
                    if etag:
                        self.send_header("ETag", etag)
                    self._send_cors()
                    self.end_headers()
                    self.wfile.write(raw)
                return

            self.send_response(404)
            self.end_headers()

        def log_message(self, fmt: str, *msg_args) -> None:
            print(f"[http] {self.address_string()} - {fmt % msg_args}")

    server = ThreadingHTTPServer((args.host, args.port), Handler)
    print(f"Serving Name That LLM Leaderboard at http://{args.host}:{args.port}/ (data={data_dir})")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
