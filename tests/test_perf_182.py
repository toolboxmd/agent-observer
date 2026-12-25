"""Regression tests for Issue #182 efficiency and observability fixes."""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import os
import random
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from agent_observer import analysis, cli, codex_order, cue, db, interventions, lookup, privacy
from agent_observer.adapters import antigravity, claude, grok, t3_purpose
from tests.helpers import LedgerCase


def _naive_prefix_conflict(sources, wanted) -> bool:
    """Reference O(S*M^2) implementation for differential property testing."""
    holders: dict = {}
    for index, groups in enumerate(sources):
        for group in groups:
            for ident in group:
                holders.setdefault(ident, set()).add(index)
    for ident, present in holders.items():
        if len(present) < 2:
            continue
        prefixes = []
        for index in present:
            before: set = set()
            for group in sources[index]:
                if ident in group:
                    break
                before.update(group)
            prefixes.append(before)
        preceded = set()
        for before in prefixes:
            preceded.update(item for item in before if item in wanted)
        for before in prefixes:
            if preceded - before:
                return True
    return False


class CodexOrderLinearTest(unittest.TestCase):
    def test_linear_prefix_conflict_matches_reference_on_random_inputs(self):
        rng = random.Random(182)
        universe = [f"id-{i}" for i in range(18)]
        for _ in range(300):
            num_sources = rng.randint(0, 4)
            sources = []
            for _ in range(num_sources):
                groups = []
                for _ in range(rng.randint(0, 10)):
                    members = rng.sample(universe, k=rng.randint(1, 3))
                    groups.append(frozenset(members))
                sources.append(groups)
            wanted = set(rng.sample(universe, k=rng.randint(0, 8)))
            self.assertEqual(
                codex_order._prefix_conflict(sources, wanted),
                _naive_prefix_conflict(sources, wanted),
            )

    def test_linear_prefix_conflict_scales_to_large_sessions(self):
        # 600 groups x 2 sources would take seconds under O(S*M^2).
        groups = [frozenset({("event", str(i))}) for i in range(600)]
        sources = [groups, list(groups)]
        wanted = {("event", str(i)) for i in range(0, 600, 2)}
        t0 = time.monotonic()
        self.assertFalse(codex_order._prefix_conflict(sources, wanted))
        self.assertLess(time.monotonic() - t0, 0.2)


class DbDietMigrationTest(LedgerCase):
    def test_init_db_drops_orphaned_tables_redundant_index_and_adds_new_indexes(self):
        # Simulate pre-migration ledger with orphaned PR #169 tables, redundant index,
        # benign Claude metadata import_errors, oversized tool_result target, and
        # below_threshold cue_candidates rows.
        for table in db._ORPHANED_TABLES:
            self.con.execute(f"CREATE TABLE IF NOT EXISTS {table}(id INTEGER)")
        self.con.execute("CREATE INDEX IF NOT EXISTS idx_responses_session ON responses(session_key)")
        self.con.execute(
            "CREATE TABLE IF NOT EXISTS t3_links("
            " thread_id TEXT, kind TEXT, host TEXT, repository TEXT, number INTEGER,"
            " url TEXT, head_branch TEXT)")
        self.con.execute(
            "INSERT INTO import_errors(harness,source_path,ordinal_num,error,line_excerpt,created_at)"
            " VALUES('claude','/f',1,'unsupported_schema','records,sessionId,type,v',0),"
            " ('claude','/f',2,'unsupported_schema','hasUnknownModelCost,modelUsage,sessionId,type',0)")
        long_cmd = "echo " + ("a" * 300) + " && pytest " + ("b" * 300)
        self.con.execute(
            "INSERT INTO events(session_key,family,native_id,name,target)"
            " VALUES('codex:s','tool_result','tr1','exec',?),"
            " ('codex:s','tool_call','tc1','exec',?)",
            (long_cmd, long_cmd))
        cue._ensure(self.con)
        self.con.execute(
            "INSERT INTO cue_moments VALUES(1,100.0,'codex','s',0,0,'before_tool',NULL,'ok')")
        self.con.execute(
            "INSERT INTO cue_candidates VALUES"
            "(1,1,'research','v1',0.1,'below_threshold','settled',NULL,NULL,'/t/r.md','resolved',0),"
            "(2,1,'research','v1',0.2,'below_threshold','settled',NULL,NULL,'/t/r.md','resolved',0),"
            "(3,1,'missing','v2',0.1,'below_threshold','settled',NULL,NULL,NULL,'version_unavailable',1),"
            "(4,1,'research','v1',0.9,'injected','settled',100.0,'settled','/t/r.md','resolved',0)")
        self.con.execute("INSERT INTO cue_import VALUES('ok', 200.0, 200.0)")
        self.con.execute("DELETE FROM schema_meta WHERE key='perf_cleanup_version'")
        self.con.commit()

        before_report = cue.report(self.con, check_source=False, machine="test")
        db.init_db(self.con)
        after_report = cue.report(self.con, check_source=False, machine="test")

        # Exact Cue report parity after folding below_threshold rows.
        self.assertEqual(after_report, before_report)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM cue_candidates").fetchone()[0], 1)
        self.assertEqual(
            self.con.execute("SELECT SUM(count) FROM cue_below_threshold").fetchone()[0], 3)

        # All 12 orphaned tables dropped.
        tables = {r[0] for r in self.con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        for orphan in db._ORPHANED_TABLES:
            self.assertNotIn(orphan, tables)

        # Redundant index dropped; new indexes created.
        indexes = {r[0] for r in self.con.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        self.assertNotIn("idx_responses_session", indexes)
        for wanted in ("idx_turns_session", "idx_sessions_ended_at", "idx_sessions_started_at", "idx_t3_links_lookup"):
            self.assertIn(wanted, indexes)

        # Benign Claude metadata error pruned, cost-state kept.
        excerpts = [r[0] for r in self.con.execute("SELECT line_excerpt FROM import_errors")]
        self.assertEqual(excerpts, ["hasUnknownModelCost,modelUsage,sessionId,type"])

        # tool_result target capped <= 512 chars while preserving head & tail; tool_call intact.
        tr_target = self.con.execute(
            "SELECT target FROM events WHERE native_id='tr1'").fetchone()[0]
        tc_target = self.con.execute(
            "SELECT target FROM events WHERE native_id='tc1'").fetchone()[0]
        self.assertLessEqual(len(tr_target), privacy.TOOL_RESULT_TARGET_CHARS)
        self.assertTrue(tr_target.startswith("echo "))
        self.assertTrue(tr_target.endswith("b" * 100))
        self.assertEqual(tc_target, long_cmd)


class DuplicateStorageMigrationTest(LedgerCase):
    WITNESSES = {
        "claude_response_ancestry": ("claude_ancestry_source", "uuid,parent,input_id,response_id"),
        "grok_prompt_bridges": ("grok_bridge_source", "prompt_id,input_ref"),
    }

    def test_version_1_ledger_keeps_its_witnesses_and_loses_second_copies(self):
        self.con.execute("INSERT INTO sources(id,harness,path,sha256,imported_at) VALUES(1,'claude','/f','x',0)")
        for table, (index, names) in self.WITNESSES.items():
            columns = ",".join(f"{n} TEXT NOT NULL" for n in names.split(","))
            # link_status is a column older versions wrote and nothing reads.
            self.con.execute(f"CREATE TABLE {table}(session_key TEXT NOT NULL,{columns},source_id INTEGER NOT NULL"
                             f" REFERENCES sources(id),link_status TEXT NOT NULL DEFAULT 'unknown',"
                             f" PRIMARY KEY(session_key,{names},source_id)) WITHOUT ROWID")
            self.con.execute(f"CREATE INDEX {index} ON {table}(source_id)")
            values = ",".join(f"'{n}'" for n in names.split(","))
            self.con.execute(f"INSERT INTO {table}(session_key,{names},source_id) VALUES('s',{values},1)")
        t3_purpose._source_tables(self.con, "/p")
        self.con.execute("CREATE INDEX t3_purpose_segments_scope ON t3_purpose_segments(thread_id)")
        self.con.execute("CREATE INDEX t3_purpose_runs_scope ON t3_purpose_runs(thread_id)")
        self.con.execute("UPDATE schema_meta SET value='1' WHERE key='perf_cleanup_version'")
        self.con.commit()
        db.init_db(self.con)
        db.init_db(self.con)
        for table, (index, names) in self.WITNESSES.items():
            self.assertEqual([tuple(r) for r in self.con.execute(f"SELECT * FROM {table}")],
                             [("s", *names.split(","), 1)])
            for column in ("session_key", "source_id"):
                plan = self.con.execute(f"EXPLAIN QUERY PLAN SELECT * FROM {table} WHERE {column}=?", (1,)).fetchall()
                self.assertIn("USING INDEX", plan[0]["detail"])
        indexes = {r[0] for r in self.con.execute("SELECT name FROM sqlite_master WHERE type='index'")}
        # The segments key already leads with thread_id. The runs key does not.
        self.assertNotIn("t3_purpose_segments_scope", indexes)
        self.assertIn("t3_purpose_runs_scope", indexes)

    def test_report_lookups_use_an_index(self):
        t3_purpose._source_tables(self.con, "/p")
        db.init_db(self.con)
        for table, where in (("turns", "session_key=? AND native_response_ids_json IS NOT NULL"),
                             ("turns", "attempt_id=?"), ("participants", "run_id=?"), ("segments", "task_id=?")):
            plan = self.con.execute(f"EXPLAIN QUERY PLAN SELECT * FROM t3_purpose_{table} WHERE {where}", ("x",))
            self.assertIn("USING INDEX", plan.fetchone()["detail"])


class ClaudeAndGrokNoiseAndSignalsTest(LedgerCase):
    def test_claude_ignores_seven_benign_metadata_types_and_keeps_cost_state(self):
        path = Path(self.tmp.name) / "sess.jsonl"
        benign = ("data-flow-records", "api-request-route", "session-owner",
                  "tools-used", "derived-from", "isolation-latch", "call-started")
        records = [{"type": t, "sessionId": "s1", "v": 1} for t in benign]
        records.append({"type": "cost-state", "sessionId": "s1", "modelUsage": {}})
        path.write_text("".join(json.dumps(r) + "\n" for r in records))
        stats = claude.import_claude_file(self.con, str(path))
        self.assertEqual(stats["malformed"], 1)
        errors = self.query("SELECT error, line_excerpt FROM import_errors")
        self.assertEqual(len(errors), 1)
        self.assertIn("modelUsage", errors[0]["line_excerpt"])

    def test_grok_hook_annotation_ignored_size_bytes_recorded_and_deny_detected(self):
        sdir = Path(self.tmp.name) / "proj" / "01grok182"
        sdir.mkdir(parents=True)
        (sdir / "summary.json").write_text(json.dumps({
            "sessionId": "01grok182", "cwd": "/work/r",
            "createdAt": "2026-10-01T10:00:00Z", "updatedAt": "2026-10-01T10:01:00Z",
        }))
        big_text = "x" * 60000
        updates = [
            {"method": "_x.ai/session/update", "timestamp": "2026-10-01T10:00:01Z",
             "params": {"sessionId": "01grok182",
                        "update": {"sessionUpdate": "hook_annotation", "message": "private hook note"}}},
            {"method": "session/update", "timestamp": "2026-10-01T10:00:02Z",
             "params": {"sessionId": "01grok182",
                        "update": {"sessionUpdate": "tool_call", "toolCallId": "call-1",
                                   "rawInput": {"path": "/work/r/skills/ops/SKILL.md"},
                                   "_meta": {"x.ai/tool": {"name": "read_file"}}}}},
            {"method": "session/update", "timestamp": "2026-10-01T10:00:03Z",
             "params": {"sessionId": "01grok182",
                        "update": {"sessionUpdate": "tool_call_update", "toolCallId": "call-1",
                                   "kind": "read", "locations": [{"path": "/work/r/skills/ops/SKILL.md"}],
                                   "_meta": {"x.ai/tool": {"name": "read_file"}}}}},
            {"method": "session/update", "timestamp": "2026-10-01T10:00:04Z",
             "params": {"sessionId": "01grok182",
                        "update": {"sessionUpdate": "tool_call_update", "toolCallId": "call-1",
                                   "status": "completed",
                                   "content": [{"type": "content", "content": {"type": "text", "text": big_text}}],
                                   "_meta": {"x.ai/tool": {"name": "read_file"}}}}},
        ]
        events = [
            {"ts": "2026-10-01T10:00:05Z", "type": "permission_resolved",
             "tool_name": "bash", "decision": "deny", "wait_ms": 10},
        ]
        (sdir / "updates.jsonl").write_text("".join(json.dumps(r) + "\n" for r in updates))
        (sdir / "events.jsonl").write_text("".join(json.dumps(r) + "\n" for r in events))

        stats = grok.sync(self.con, root=str(Path(self.tmp.name)))
        self.assertEqual(stats["malformed"], 0)
        self.assertEqual(self.query("SELECT * FROM import_errors"), [])
        self.assertNotIn("private hook note", "\n".join(self.con.iterdump()))

        sizes = {r["family"]: r["size_bytes"] for r in self.query(
            "SELECT family, size_bytes FROM events WHERE native_id='call-1'")}
        self.assertEqual(sizes["skill_read"], 60000)
        self.assertEqual(sizes["tool_result"], 60000)

        diag = analysis.diagnose(self.con, session="grok:01grok182")
        detectors = {i["detector"] for i in diag["incidents"]}
        self.assertIn("large_tool_output", detectors)
        self.assertIn("human_correction", detectors)


class AntigravityObservabilityAndIncrementalTest(LedgerCase):
    def test_antigravity_indexes_path_reads_skills_edits_results_compaction_and_interventions(self):
        root = Path(self.tmp.name)
        app = root / ".gemini" / "antigravity-cli"
        sid = "ag-obs-1"
        tpath = app / "brain" / sid / ".system_generated/logs/transcript_full.jsonl"
        tpath.parent.mkdir(parents=True)
        steps = [
            {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT",
             "created_at": "2026-10-01T10:00:00Z", "content": "fix the bug in app.py"},
            {"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE",
             "created_at": "2026-10-01T10:00:01Z",
             "tool_calls": [
                 {"name": "read_file", "args": {"Path": "/work/skills/diagnosis/SKILL.md", "StartLine": 1, "EndLine": 10}},
                 {"name": "read_file", "args": {"Path": "/work/app.py"}},
             ]},
            {"step_index": 2, "source": "MODEL", "type": "GENERIC", "status": "DONE",
             "created_at": "2026-10-01T10:00:02Z", "content": "skill body"},
            {"step_index": 3, "source": "MODEL", "type": "GENERIC", "status": "DONE",
             "created_at": "2026-10-01T10:00:03Z", "content": "print('hello')"},
            {"step_index": 4, "source": "MODEL", "type": "PLANNER_RESPONSE",
             "created_at": "2026-10-01T10:00:04Z",
             "tool_calls": [
                 {"name": "edit_file", "args": {"Path": "/work/app.py", "Target": "a", "Replacement": "b"}},
                 {"name": "run_command", "args": {"CommandLine": "pytest tests/"}},
             ]},
            {"step_index": 5, "source": "MODEL", "type": "GENERIC", "status": "DONE",
             "created_at": "2026-10-01T10:00:05Z", "content": "edited"},
            {"step_index": 6, "source": "MODEL", "type": "GENERIC", "status": "DONE",
             "created_at": "2026-10-01T10:00:06Z", "exit_code": 1, "content": "FAILED"},
            {"step_index": 7, "source": "SYSTEM", "type": "CHECKPOINT", "status": "DONE",
             "created_at": "2026-10-01T10:00:07Z", "content": "compacted summary"},
        ]
        tpath.write_text("".join(json.dumps(s) + "\n" for s in steps))
        stats = antigravity.sync(self.con, source=str(tpath))
        self.assertEqual(stats["malformed"], 0)

        by_family = {}
        for r in self.query("SELECT family, name, target, status, size_bytes, detail_json FROM events"):
            by_family.setdefault(r["family"], []).append(dict(r))

        self.assertEqual(len(by_family["skill_read"]), 1)
        self.assertEqual(by_family["skill_read"][0]["target"], "diagnosis")
        self.assertEqual(by_family["skill_read"][0]["size_bytes"], len(b"skill body"))
        self.assertEqual(len(by_family["read"]), 1)
        self.assertEqual(by_family["read"][0]["target"], "/work/app.py")
        self.assertEqual(by_family["read"][0]["size_bytes"], len(b"print('hello')"))
        self.assertEqual(len(by_family["file_change"]), 1)
        self.assertEqual(by_family["file_change"][0]["target"], "/work/app.py")
        self.assertEqual(len(by_family["compaction"]), 1)
        self.assertEqual(len(by_family["tool_result"]), 4)
        cmd_res = [r for r in by_family["tool_result"] if r["name"] == "run_command"][0]
        self.assertEqual(cmd_res["status"], "error")
        self.assertEqual(json.loads(cmd_res["detail_json"])["exit_code"], 1)

        # interventions.show recovers Antigravity USER_INPUT text from native transcript.
        shown = interventions.show(self.con, [f"sub:antigravity:{sid}:step:0"])
        self.assertEqual(shown[0]["status"], "ok")
        self.assertEqual(shown[0]["text"], "fix the bug in app.py")

        # lookup.show hydrates derived read/skill_read/file_change events cleanly.
        derived_ids = [
            r["id"] for r in self.query(
                "SELECT id FROM events WHERE family IN ('read', 'skill_read', 'file_change')")
        ]
        self.assertEqual(len(derived_ids), 3)
        for item in lookup.show(self.con, derived_ids):
            self.assertEqual(item["status"], "ok", item)

        # Simulate a ledger imported before 1.12.0 (antigravity_events_version NULL,
        # missing derived events) and verify normal sync (full=False) upgrades it once.
        self.con.execute("DELETE FROM events WHERE family != 'tool_call'")
        self.con.execute("UPDATE sources SET antigravity_events_version=NULL WHERE harness='antigravity'")
        self.con.commit()
        stats_up = antigravity.sync(self.con, source=str(tpath))
        self.assertEqual(stats_up["unchanged"], 0)
        upgraded_families = {r["family"] for r in self.query("SELECT DISTINCT family FROM events")}
        self.assertTrue({"read", "skill_read", "file_change", "tool_result", "compaction"} <= upgraded_families)
        # Subsequent normal sync is unchanged.
        stats_next = antigravity.sync(self.con, source=str(tpath))
        self.assertEqual(stats_next["unchanged"], 1)

    def test_grok_upgrade_replays_existing_sources_for_size_bytes(self):
        root = Path(self.tmp.name) / "grok_up"
        sdir = root / "proj" / "sess-up-1"
        sdir.mkdir(parents=True)
        (sdir / "summary.json").write_text(json.dumps({"info": {"id": "sess-up-1", "cwd": "/tmp/p"}}))
        big_out = "y" * 60_000
        updates = [
            {"method": "session/update", "params": {"sessionId": "sess-up-1", "update": {
                "sessionUpdate": "tool_call_update", "toolCallId": "tc-up-1",
                "title": "Read file", "kind": "read", "status": "completed",
                "locations": [{"path": "/work/big.py"}],
                "content": [{"type": "content", "content": {"type": "text", "text": big_out}}],
            }}},
            {"method": "_x.ai/session/update", "params": {"sessionId": "sess-up-1", "update": {
                "sessionUpdate": "hook_annotation", "hook": "post_tool",
            }}},
        ]
        (sdir / "updates.jsonl").write_text("".join(json.dumps(u) + "\n" for u in updates))
        (sdir / "events.jsonl").write_text(json.dumps({"type": "session_start", "sessionId": "sess-up-1"}) + "\n")
        grok.sync(self.con, root=str(root))
        # Simulate pre-1.12.0 ledger state: grok_events_version=NULL, NULL size_bytes,
        # and a prior hook_annotation unsupported_update error.
        self.con.execute("UPDATE events SET size_bytes=NULL WHERE session_key='grok:sess-up-1'")
        self.con.execute("UPDATE sources SET grok_events_version=NULL WHERE harness='grok'")
        up_path = str(sdir / "updates.jsonl")
        self.con.execute(
            "INSERT INTO import_errors(harness, source_path, ordinal_num, error, line_excerpt, created_at)"
            " VALUES('grok', ?, 1, 'unsupported_update', 'hook_annotation', 1.0)", (up_path,))
        self.con.commit()

        # Normal sync (full=False) upgrades existing unchanged Grok source once.
        res = grok.sync(self.con, root=str(root))
        self.assertEqual(res["unchanged"], 0)
        sizes = {r["family"]: r["size_bytes"] for r in self.query(
            "SELECT family, size_bytes FROM events WHERE session_key='grok:sess-up-1'")}
        self.assertGreaterEqual(sizes.get("read", 0), 60_000)
        self.assertGreaterEqual(sizes.get("tool_result", 0), 60_000)
        errs = self.query("SELECT * FROM import_errors WHERE harness='grok' AND error='unsupported_update'")
        self.assertEqual(errs, [])
        # Subsequent normal sync is unchanged.
        res2 = grok.sync(self.con, root=str(root))
        self.assertEqual(res2["unchanged"], 1)

    def test_antigravity_incremental_sync_skips_unchanged_paths(self):
        root = Path(self.tmp.name)
        app = root / ".gemini" / "antigravity-cli"
        for sid in ("one", "two"):
            p = app / "brain" / sid / ".system_generated/logs/transcript_full.jsonl"
            p.parent.mkdir(parents=True)
            p.write_text(json.dumps({"step_index": 0, "source": "USER_EXPLICIT",
                                     "type": "USER_INPUT", "content": sid}) + "\n")
        ns = cli.build_parser().parse_args(["sync", "--json", "--agentsmd-repo", str(root / "absent")])
        with patch.dict(os.environ, {"HOME": str(root), "GEMINI_HOME": str(root / ".gemini"),
                                     "T3CODE_HOME": str(root / "t3")}), \
                patch.object(cli._adapters, "available", return_value={"antigravity": antigravity}), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli._sync(self.con, ns), 0)
            p_one = app / "brain/one/.system_generated/logs/transcript_full.jsonl"
            with p_one.open("a") as fh:
                fh.write(json.dumps({"step_index": 1, "source": "SYSTEM", "type": "CHECKPOINT"}) + "\n")
            with patch.object(antigravity, "_transcript", wraps=antigravity._transcript) as reader:
                self.assertEqual(cli._sync(self.con, ns), 0)
                self.assertEqual(reader.call_count, 1)
                self.assertTrue(reader.call_args.args[1].endswith("one/.system_generated/logs/transcript_full.jsonl"))


class BrokenPipeGuardTest(unittest.TestCase):
    def test_broken_pipe_exits_zero_without_traceback(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "bp.db")
            con = db.connect(db_path)
            db.init_db(con)
            for i in range(40):
                db.upsert_session(con, f"codex:s{i}", "codex", f"s{i}", None,
                                  started_at=1000 + i, ended_at=1001 + i)
            con.commit()
            con.close()
            repo = str(Path(__file__).resolve().parents[1])
            proc = subprocess.Popen(
                [sys.executable, "-m", "agent_observer", "--db", db_path,
                 "sessions", "list", "--limit", "40"],
                cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            assert proc.stdout is not None and proc.stderr is not None
            proc.stdout.readline()
            proc.stdout.close()
            err = proc.stderr.read().decode("utf-8", "replace")
            proc.stderr.close()
            rc = proc.wait(timeout=10)
            self.assertEqual(rc, 0, err)
            self.assertNotIn("BrokenPipeError", err)
            self.assertNotIn("Traceback", err)

    def test_broken_pipe_short_buffered_output_already_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "bp_short.db")
            con = db.connect(db_path)
            db.init_db(con)
            db.upsert_session(con, "codex:s0", "codex", "s0", None,
                              started_at=1000, ended_at=1001)
            con.commit()
            con.close()
            repo = str(Path(__file__).resolve().parents[1])
            proc = subprocess.Popen(
                [sys.executable, "-m", "agent_observer", "--db", db_path,
                 "sessions", "list", "--limit", "1"],
                cwd=repo, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            assert proc.stdout is not None and proc.stderr is not None
            proc.stdout.close()
            err = proc.stderr.read().decode("utf-8", "replace")
            proc.stderr.close()
            rc = proc.wait(timeout=10)
            self.assertEqual(rc, 0, err)
            self.assertEqual(err, "")


if __name__ == "__main__":
    unittest.main()
