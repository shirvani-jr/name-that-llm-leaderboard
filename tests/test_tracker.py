"""Unit tests for the Name That LLM historical leaderboard tracker engine."""

from __future__ import annotations

import gzip
import io
import json
import sys
import tempfile
import unittest
import zipfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tracker import (
    build_public_payload,
    compute_medal_lines,
    ingest_own_submissions,
    ingest_snapshot,
    load_state,
    make_empty_state,
    parse_leaderboard_csv_text,
    parse_leaderboard_zip_bytes,
    parse_skill_json_snapshot,
    save_all_artifacts,
)


def _make_csv(rows: list[tuple]) -> str:
    lines = ["Rank,TeamId,TeamName,LastSubmissionDate,Score,SubmissionCount,TeamMemberUserNames"]
    for rank, tid, name, dt, score, subs, members in rows:
        lines.append(f'{rank},{tid},"{name}","{dt}",{score},{subs},"{members}"')
    return "\n".join(lines) + "\n"


class TestTracker(unittest.TestCase):
    def test_backfill_then_live_runtime_and_multi_subs(self) -> None:
        state = make_empty_state()

        # 1. Historical backfill CSV (Nov 17) — must NOT fabricate runtimes
        csv_nov17 = _make_csv([
            (1, "100", "Alpha", "2026-11-17 02:00:00", "0.770", 10, "alice"),
            (2, "200", "Beta", "2026-11-16 14:30:00", "0.760", 5, "bob"),
        ])
        s1 = ingest_snapshot(
            state,
            parse_leaderboard_csv_text(csv_nov17),
            datetime(2026, 11, 17, 12, 0, 0, tzinfo=timezone.utc),
            live=False,
        )
        self.assertFalse(s1["continuous_runtime_tracking"])
        self.assertIsNone(state["history"]["100"]["2026-11-17"]["r"])
        self.assertEqual(state["history"]["100"]["2026-11-17"]["s"], "0.770")

        # 2. Partial skill JSON snapshot (Nov 24) with 7-digit fractional seconds
        skill_json = {
            "time": "2026-11-24T11:21:43Z",
            "rows": [
                {"rank": 1, "team_id": 100, "team": "Alpha Renamed", "score": "0.805", "date": "2026-11-24T05:21:32.936666700Z"},
            ],
        }
        rows_json, json_dt = parse_skill_json_snapshot(skill_json)
        ingest_snapshot(state, rows_json, json_dt, live=False, is_full_snapshot=False)
        self.assertEqual(state["history"]["100"]["2026-11-24"]["s"], "0.805")
        self.assertIsNone(state["history"]["100"]["2026-11-24"]["r"])

        # 3. First live poll (seed) at Dec 9 19:00 UTC — NOT continuous yet -> no fake runtime
        t0 = datetime(2026, 12, 9, 19, 0, 0, tzinfo=timezone.utc)
        csv_seed = _make_csv([
            (1, "100", "Alpha Renamed", "2026-12-09 10:00:00", "0.835", 50, "alice,carol"),
            (2, "200", "Beta", "2026-12-08 20:00:00", "0.810", 20, "bob"),
        ])
        s_seed = ingest_snapshot(state, parse_leaderboard_csv_text(csv_seed), t0, live=True)
        self.assertFalse(s_seed["continuous_runtime_tracking"])
        self.assertIsNone(state["history"]["100"]["2026-12-09"]["r"])

        # 4. Next live poll 1 minute later (19:01 UTC): Alpha completes a 3h 15m run that improves score!
        #    Submitted at 15:46 UTC -> finishes at 19:01 UTC => 195 minutes.
        t1 = t0 + timedelta(minutes=1)
        csv_t1 = _make_csv([
            (1, "100", "Alpha Renamed", "2026-12-09 15:46:00", "0.841", 51, "alice,carol"),
            (2, "200", "Beta", "2026-12-08 20:00:00", "0.810", 20, "bob"),
        ])
        s_t1 = ingest_snapshot(state, parse_leaderboard_csv_text(csv_t1), t1, live=True)
        self.assertTrue(s_t1["continuous_runtime_tracking"])
        self.assertEqual(s_t1["new_submissions"], 1)
        self.assertEqual(s_t1["score_changes"], 1)
        cell = state["history"]["100"]["2026-12-09"]
        self.assertEqual(cell["s"], "0.841")
        self.assertEqual(cell["r"], 195)
        self.assertEqual(cell["n"], 1)
        self.assertEqual(cell["e"], [["15:46", 195, "0.841"]])

        # 5. Another minute later (19:02 UTC): Alpha finishes a 2nd sub (did NOT beat best score)
        #    AND a brand-new team Gamma appears with a 42-minute submission!
        t2 = t1 + timedelta(minutes=1)
        csv_t2 = _make_csv([
            (1, "100", "Alpha Renamed", "2026-12-09 17:02:00", "0.841", 52, "alice,carol"),
            (2, "200", "Beta", "2026-12-08 20:00:00", "0.810", 20, "bob"),
            (3, "300", "Gamma New", "2026-12-09 18:20:00", "0.700", 1, "gamma"),
        ])
        s_t2 = ingest_snapshot(state, parse_leaderboard_csv_text(csv_t2), t2, live=True)
        self.assertEqual(s_t2["new_submissions"], 2)
        cell = state["history"]["100"]["2026-12-09"]
        self.assertEqual(cell["r"], 120)
        self.assertEqual(cell["n"], 2)
        self.assertEqual(cell["e"], [["15:46", 195, "0.841"], ["17:02", 120, None]])
        self.assertEqual(state["history"]["300"]["2026-12-09"]["r"], 42)

        # 6. Simulate a 6-minute inter-run cron gap: Beta finishes during the 6-min window
        #    Started 18:00, prev_poll 19:02, cur_poll 19:08 => midpoint finish 19:05 => 65 min!
        t_cron = t2 + timedelta(minutes=6)
        csv_cron = _make_csv([
            (1, "100", "Alpha Renamed", "2026-12-09 17:02:00", "0.841", 52, "alice,carol"),
            (2, "200", "Beta", "2026-12-09 18:00:00", "0.820", 21, "bob"),
            (3, "300", "Gamma New", "2026-12-09 18:20:00", "0.700", 1, "gamma"),
        ])
        s_cron = ingest_snapshot(state, parse_leaderboard_csv_text(csv_cron), t_cron, live=True)
        self.assertTrue(s_cron["continuous_runtime_tracking"])
        self.assertEqual(state["history"]["200"]["2026-12-09"]["s"], "0.820")
        self.assertEqual(state["history"]["200"]["2026-12-09"]["r"], 65)

        # 7. Simulate a 45-minute outage gap: Beta submits again during outage -> MUST NOT compute fake runtime!
        t_gap = t_cron + timedelta(minutes=45)
        csv_gap = _make_csv([
            (1, "100", "Alpha Renamed", "2026-12-09 17:02:00", "0.841", 52, "alice,carol"),
            (2, "200", "Beta", "2026-12-09 19:15:00", "0.825", 22, "bob"),
            (3, "300", "Gamma New", "2026-12-09 18:20:00", "0.700", 1, "gamma"),
        ])
        s_gap = ingest_snapshot(state, parse_leaderboard_csv_text(csv_gap), t_gap, live=True)
        self.assertFalse(s_gap["continuous_runtime_tracking"])
        self.assertEqual(state["history"]["200"]["2026-12-09"]["s"], "0.825")
        # Previous valid runtime from step 6 is preserved, no fake runtime written for outage sub
        self.assertEqual(state["history"]["200"]["2026-12-09"]["r"], 65)

        # 8. Artifact save (state.json.gz + leaderboard.json + leaderboard.json.gz) + reload roundtrip
        with tempfile.TemporaryDirectory() as tmp:
            meta = save_all_artifacts(state, Path(tmp))
            self.assertTrue((Path(tmp) / "state.json.gz").exists())
            self.assertTrue((Path(tmp) / "leaderboard.json").exists())
            reloaded_state = load_state(Path(tmp))
            self.assertEqual(reloaded_state["meta"]["team_count"], 3)
            payload = json.loads(gzip.decompress((Path(tmp) / "leaderboard.json.gz").read_bytes()))
            self.assertEqual(len(payload["positions"]), 3)
            self.assertEqual(payload["history"]["100"]["2026-12-09"][1], 120)
            self.assertEqual(len(payload["history"]["100"]["2026-12-09"][3]), 2)
            self.assertTrue(meta["etag"].startswith('"'))

    def test_zip_parsing_and_medals(self) -> None:
        csv_text = _make_csv([(i, str(i), f"Team {i}", "2026-12-09 01:00:00", f"{0.9 - i*0.0001:.3f}", i, f"u{i}") for i in range(1, 7275)])
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w") as zf:
            zf.writestr("name-that-llm-publicleaderboard-2026-12-09T19:00:00.csv", csv_text)
        rows, inner = parse_leaderboard_zip_bytes(buf.getvalue())
        self.assertEqual(len(rows), 7274)
        self.assertIn("publicleaderboard", inner)
        medals = compute_medal_lines(rows)
        self.assertEqual(medals["gold"]["rank"], 24)
        self.assertEqual(medals["silver"]["rank"], 363)
        self.assertEqual(medals["bronze"]["rank"], 727)

    def test_prelaunch_date_and_rank0_benchmark_filtered(self) -> None:
        state = make_empty_state()
        csv_text = _make_csv([
            (0, "99", "submission.parquet", "2026-09-17 15:25:08", "0.042", 1, ""),
            (1, "1", "HostBaseline", "2026-09-17 00:00:00", "0.500", 1, "host"),
            (2, "2", "Player", "2026-10-15 12:00:00", "0.600", 2, "p1"),
        ])
        ingest_snapshot(state, parse_leaderboard_csv_text(csv_text), datetime(2026, 10, 19, tzinfo=timezone.utc), live=False)
        payload = build_public_payload(state)
        self.assertEqual(len(payload["positions"]), 2)
        self.assertEqual(payload["positions"][0][0], "1")
        self.assertNotIn("99", payload["history"])
        self.assertNotIn("1", payload["history"])
        self.assertIn("2026-10-15", payload["history"]["2"])

    def test_lower_is_better_and_arbitrary_score_precision(self) -> None:
        state = make_empty_state({
            "slug": "squares-in-squares",
            "title": "Squares in Squares",
            "category": "Playground",
            "start_date": "2026-10-21",
            "deadline": "2027-07-18T23:59:00Z",
            "awards_medals": False,
            "is_kernels_only": False,
        })
        csv_text = _make_csv([
            (1, "10", "Cats", "2026-12-09 09:38:11", "22.0282252163", 87, "cat"),
            (2, "20", "Dogs", "2026-12-09 08:00:00", "24.5000001234", 40, "dog"),
            (3, "30", "Fish", "2026-11-29 19:13:09", "99.1046876268", 2, "fish"),
        ])
        ingest_snapshot(state, parse_leaderboard_csv_text(csv_text), datetime(2026, 12, 9, 10, 0, tzinfo=timezone.utc), live=True)
        payload = build_public_payload(state)
        self.assertFalse(payload["meta"]["higher_is_better"])
        self.assertEqual(payload["meta"]["score_decimals"], 10)
        self.assertEqual(payload["meta"]["medal_lines"], {})
        self.assertEqual(payload["positions"][0][4], "22.0282252163")
        self.assertEqual(payload["history"]["10"]["2026-12-09"][0], "22.0282252163")

        # Also check integer lower-is-better (santa-2026)
        santa = make_empty_state({"slug": "santa-2026", "title": "Santa 2026", "start_date": "2026-11-18"})
        csv_santa = _make_csv([
            (1, "1", "wata", "2026-12-09 21:57:00", "122358", 117, "wata"),
            (2, "2", "other", "2026-11-22 06:09:12", "4096000", 5, "other"),
        ])
        ingest_snapshot(santa, parse_leaderboard_csv_text(csv_santa), datetime(2026, 12, 9, 22, 0, tzinfo=timezone.utc), live=True)
        sp = build_public_payload(santa)
        self.assertFalse(sp["meta"]["higher_is_better"])
        self.assertEqual(sp["meta"]["score_decimals"], 0)
        self.assertEqual(sp["positions"][0][4], "122358")

    def test_own_team_submission_sync_preserves_live_runtimes_and_cleans_premerge(self) -> None:
        state = make_empty_state({"slug": "name-that-llm", "title": "Name That LLM", "start_date": "2026-10-14"})
        # Seed with a stale pre-merge snapshot (11-18 = 0.683) and a live runtime on 12-09 (00:07 -> 215m)
        csv_live = _make_csv([
            (1, "17144027", "UC Berkeley", "2026-12-09 00:07:35", "0.835", 197, "alishirvani,menidavidgottesman"),
            (2, "200", "Rival", "2026-12-09 01:00:00", "0.820", 20, "rival"),
        ])
        ingest_snapshot(state, parse_leaderboard_csv_text(csv_live), datetime(2026, 12, 9, 3, 42, tzinfo=timezone.utc), live=True)
        state["history"]["17144027"]["2026-11-18"] = {"s": "0.683", "r": None, "n": 0, "e": []}
        state["history"]["17144027"]["2026-12-09"] = {"s": "0.835", "r": 215, "n": 1, "e": [["00:07", 215, None]]}

        subs = [
            {"date": "2026-10-16T18:39:56", "public_score": "0.344", "status": "SubmissionStatus.COMPLETE", "submitted_by": "menidavidgottesman", "team_name": "UC Berkeley"},
            {"date": "2026-10-16T21:10:00", "public_score": "0.492", "status": "SubmissionStatus.COMPLETE", "submitted_by": "menidavidgottesman", "team_name": "UC Berkeley"},
            {"date": "2026-11-16T12:00:00", "public_score": "0.776", "status": "SubmissionStatus.COMPLETE", "submitted_by": "menidavidgottesman", "team_name": "UC Berkeley"},
            {"date": "2026-11-27T00:02:07", "public_score": "", "status": "SubmissionStatus.COMPLETE", "submitted_by": "menidavidgottesman", "team_name": "UC Berkeley"},
            {"date": "2026-12-09T00:00:47", "public_score": "0.835", "status": "SubmissionStatus.COMPLETE", "submitted_by": "alishirvani", "team_name": "UC Berkeley"},
            {"date": "2026-12-09T00:07:35", "public_score": "0.823", "status": "SubmissionStatus.COMPLETE", "submitted_by": "alishirvani", "team_name": "UC Berkeley"},
        ]
        res = ingest_own_submissions(state, subs)
        self.assertTrue(res["matched"])
        self.assertEqual(res["team_id"], "17144027")
        self.assertEqual(res["scored_subs"], 5)

        h = state["history"]["17144027"]
        # Stale pre-merge 11-18 snapshot is cleaned out
        self.assertNotIn("2026-11-18", h)
        # 10-16 has both submissions & running best 0.492
        self.assertEqual(h["2026-10-16"]["s"], "0.492")
        self.assertEqual(h["2026-10-16"]["n"], 2)
        self.assertEqual(h["2026-10-16"]["e"], [["18:39", None, "0.344"], ["21:10", None, "0.492"]])
        # 12-09 keeps live runtime 215 on 00:07 while showing both exact scores (0.835 & 0.823)
        self.assertEqual(h["2026-12-09"]["s"], "0.835")
        self.assertEqual(h["2026-12-09"]["r"], 215)
        self.assertEqual(h["2026-12-09"]["n"], 2)
        self.assertEqual(h["2026-12-09"]["e"], [["00:00", None, "0.835"], ["00:07", 215, "0.823"]])
        self.assertEqual(state["meta"]["own_subs_synced_count"], 197)


if __name__ == "__main__":
    unittest.main()
