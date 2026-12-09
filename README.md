# Kaggle Active Competitions — Historical Leaderboard & Runtimes

A live historical Kaggle leaderboard and inferred submission runtime tracker across **all active Kaggle competitions** (Featured, Research, and Playground — with automatic discovery of newly launched competitions), defaulting to **[Name That LLM](https://www.kaggle.com/competitions/name-that-llm)** and inspired by Tong Hui Kang's historical leaderboards for [ARC-AGI-2](https://www.kaggle.com/competitions/arc-prize-2026-arc-agi-2/discussion/709522) and AIMO3.

## Live Dashboard

- **Dashboard:** [https://shirvani-jr.github.io/name-that-llm-leaderboard/](https://shirvani-jr.github.io/name-that-llm-leaderboard/) (switch competitions via top pills or `?comp=<slug>`)
- **Competitions Manifest:** `https://raw.githubusercontent.com/shirvani-jr/name-that-llm-leaderboard/data/index.json`
- **Per-Competition JSON:** `https://raw.githubusercontent.com/shirvani-jr/name-that-llm-leaderboard/data/comps/<slug>/leaderboard.json`

## How It Works

1. **Reliable Multi-Competition 1-Minute Polling (`cf_cron/` + `.github/workflows/poll.yml` + `poll_multi.py`)**: A lightweight Cloudflare Worker on the free tier (`*/4 * * * *`, <1ms CPU/run) triggers GitHub Actions `poll.yml` every 4 minutes via `workflow_dispatch`. Each run auto-discovers active Kaggle competitions, executes a parallel **4 × 60s** polling burst across all active scored leaderboards, archives finished competitions after a 48h post-deadline grace period, and force-pushes a single-commit orphan `data` branch.
2. **Runtime Inference (`tracker.py`)**: Kaggle's leaderboard CSV reports each team's `LastSubmissionDate` (the UTC timestamp when their most recently completed submission started). When a team's `LastSubmissionDate` advances during continuous live polling, elapsed time estimates how long the notebook took to score (using midpoint estimation across inter-run gaps >90s to halve worst-case cron jitter).
   - Runtimes above **9h 30m** (Name That LLM's 9-hour notebook limit + 30-minute Kaggle obfuscation variance) are redacted as `-` on the grid (raw duration is noted in the hover tooltip).
   - Gaps >30 minutes still update scores cleanly without fabricating inflated runtimes.
3. **Static Frontend (`docs/index.html`)**: Zero-dependency dark-navy UI hosted on GitHub Pages with two views:
   - **Leaderboard Table**: Sticky headers & left columns, team/username search across all 8,800+ teams, medal cutoffs, Top-N & Active-24h filters, sortable columns, hover tooltips for multi-submission days, and visibility-aware auto-refresh.
   - **Score Progression Chart** (`?tab=chart`): Interactive SVG step/linear trajectories for Top 5/10/15 teams, #1 competition frontier envelope, current Gold/Silver/Bronze cutoff lines, compare-any-team search/pinning, date-range zooms (`All / 30d / 14d / 7d`), legend hover/click isolation, and snapped date crosshairs.
4. **Optional Modal Backend (`modal_app.py`)**: A standalone Modal 1-minute serverless backend is also included for anyone who prefers deploying on Modal.

## Self-Hosting / Local Dev

```bash
# Run unit tests
python3 -m unittest discover -s tests -v

# Backfill from any saved leaderboard CSVs + fetch live baseline
python3 backfill.py --out ./local_data --fetch-live path/to/snapshots/*.csv

# Start local preview server (optionally with --poll-seconds 60)
python3 local_server.py --data ./local_data --port 8765

# Deploy 24/7 backend on Modal
modal deploy modal_app.py
```
