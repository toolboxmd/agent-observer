"""Regression fixtures for task ownership coverage on partial capture and incomplete responses."""

from contextlib import closing
import json
from pathlib import Path
import sqlite3

from agent_observer import report
from agent_observer.adapters import claude, opencode, t3_purpose
from tests.helpers import LedgerCase
from tests.test_cli import run
from tests.test_native_response import claude_response, claude_user, write_records
from tests.test_opencode import build_native


class EvidenceCoverageTest(LedgerCase):
    def setUp(self):
        super().setUp()
        self.con.executemany("INSERT INTO tasks(task_id,created_at) VALUES(?,0)", [("A",), ("B",)])

    def assign(self, task, message):
        self.con.execute("INSERT INTO assignments(user_message_id,task_id,created_at) VALUES(?,?,0)",
                         (message, task))

    def draft(self):
        self.con.commit()
        result = run(self.db_path, "publish", "--task", "A", "--dry-run", "--json")
        self.assertEqual(result.returncode, 0, result.stderr)
        return json.loads(result.stdout)

    def import_claude(self, legacy=False):
        rows = [claude_user("b"), claude_user("a")]
        for prompt in ("a", "b"):
            response = claude_response("reply-" + prompt, prompt, "msg-" + prompt)
            response["message"].update(
                model="claude-haiku-4-5",
                usage=dict(input_tokens=10, output_tokens=5, cache_creation_input_tokens=0,
                           cache_read_input_tokens=0),
                content=[{"type": "tool_use", "id": prompt + "-call", "name": "Read"}])
            if legacy:
                del response["parentUuid"]
                rows = [claude_user("a"), response]
                break
            rows.append(response)
        path = Path(self.tmp.name, "claude.jsonl")
        write_records(path, rows)
        claude.import_claude_file(self.con, str(path))
        self.assign("A", "claude:a")
        return path

    def project_input(self, session, message, validation):
        with closing(sqlite3.connect(":memory:")) as source:
            t3_purpose.refresh(self.con, source, set())
        self.con.execute("INSERT INTO t3_purpose_runs(run_id,thread_id,task_id,scope)"
                         " VALUES('run','thread','A','single')")
        self.con.execute("INSERT INTO t3_purpose_sessions VALUES('run',?)", (session,))
        self.con.execute("INSERT INTO t3_purpose_inputs(run_id,session_key,native_id,kind,validation)"
                         " VALUES('run',?,?,'message',?)", (session, message, validation))

    def opencode_store(self, name, parent, cost, output, independent=False):
        path = Path(self.tmp.name, name + ".db")
        build_native(str(path))
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("DELETE FROM session WHERE parent_id IS NOT NULL")
            source.execute("DELETE FROM part WHERE message_id IN ('msg_a_unf','msg_a_err')")
            source.execute("DELETE FROM message WHERE id IN ('msg_a_unf','msg_a_err')")
            source.execute("UPDATE message SET data=json_set(data,'$.parentID',?,'$.cost',?,"
                           "'$.tokens.output',?) WHERE id='msg_a1'", (parent, cost, output))
            if independent:
                source.execute("INSERT INTO message SELECT 'msg_unique',session_id,time_created,time_updated,"
                               "json_set(data,'$.cost',0.10,'$.tokens.output',3) FROM message WHERE id='msg_a1'")
        return str(path)

    def test_missing_literal_capture_survives_partial_session(self):
        self.import_claude()
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["missing_assignments"], ["claude:b"])
        self.assertEqual(rep["measured"]["unassigned_responses"], ["claude:msg-b"])
        self.assertIsNone(rep["total_cost"]["usd"])
        self.assertGreater(rep["total_cost"]["observed_subtotal_usd"], 0)
        self.assertFalse(rep["complete"])
        draft = self.draft()
        self.assertIn("Evidence complete: no", draft["body"])
        self.assertIn("Estimated cost unknown", draft["body"])
        self.assertEqual(draft["summary"]["total_cost"], rep["total_cost"])
        self.assertEqual([e["native_id"] for e in report.timeline(self.con, "A")["events"]], ["a-call"])
        self.assign("B", "claude:b")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["measured"]["other_task_responses"], ["claude:msg-b"])
        self.assertEqual(rep["missing_assignments"], [])
        self.assertTrue(rep["complete"])
        self.assertGreater(rep["total_cost"]["usd"], 0)

    def test_legacy_explicit_capture_with_and_without_source(self):
        source = self.import_claude(legacy=True)
        for old in (False, True):
            with self.subTest(ledger_only=old):
                if old:
                    self.con.execute("DROP TABLE claude_response_ancestry")
                    self.con.execute("DROP TABLE native_response_events")
                    self.con.execute("UPDATE sources SET claude_usage_version=5")
                    source.unlink()
                    self.con.execute("PRAGMA query_only=ON")
                rep = report.task_report(self.con, "A")
                self.assertEqual(rep["measured"]["attributed_responses"], ["claude:msg-a"])
                self.assertEqual(rep["total_cost"]["responses"], 1)
                self.assertEqual([e["native_id"] for e in report.timeline(
                    self.con, "A", turn_id="claude:a")["events"]], ["a-call"])

    def test_native_input_without_response_parent_cannot_use_display_turn(self):
        self.import_claude(legacy=True)
        self.project_input("claude:s", "a", "claude_prompt_echo")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["measured"]["unplaced_responses"], ["claude:msg-a"])
        self.assertEqual(rep["native_purpose"]["membership"], {})
        self.assertFalse(report.timeline(self.con, "A")["events"])

    def test_unresolved_literal_parent_cannot_use_legacy_capture(self):
        path = self.import_claude(legacy=True)
        records = [json.loads(line) for line in path.read_text().splitlines()]
        records[1]["parentUuid"] = "unseen"
        write_records(path, records)
        claude.import_claude_file(self.con, str(path), full=True)
        self.assertEqual(report.task_report(self.con, "A")["attributed"]["responses"], 0)
        self.assertFalse(report.timeline(self.con, "A")["events"])

    def test_unfinished_opencode_message_keeps_owned_total_open(self):
        path = self.opencode_store("pending", "msg_u1", 0.20, 50, independent=True)
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_remove(data,'$.time.completed') WHERE id='msg_a1'")
        opencode.sync(self.con, source=path)
        self.assign("A", "opencode:msg_u1")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["measured"]["attributed_responses"], ["opencode:msg_unique"])
        self.assertFalse(rep["complete"])
        self.assertIsNone(rep["native_cost"]["total_usd"])
        self.assertEqual(rep["native_cost"]["known_subtotal_usd"], 0.10)
        self.assertIn("Evidence complete: no", self.draft()["body"])
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_set(data,'$.time.completed',123) WHERE id='msg_a1'")
        opencode.sync(self.con, source=path, full=True)
        self.assertAlmostEqual(report.task_report(self.con, "A")["native_cost"]["total_usd"], 0.30)

    def test_zero_and_missing_counters_withhold_opencode_cost(self):
        path = self.opencode_store("unmeasured", "msg_u1", .20, 50, independent=True)
        with closing(sqlite3.connect(path)) as src:
            original = json.loads(src.execute("SELECT data FROM message WHERE id='msg_a1'").fetchone()[0])
        opencode.sync(self.con, source=path)
        self.assign("A", "opencode:msg_u1")
        zero = dict(original, tokens={"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}})
        no_counters = [dict(original, tokens=tokens) for tokens in ({}, {"cache": {}}, None)]
        for record in [zero, *no_counters]:
            with self.subTest(tokens=record["tokens"]):
                with closing(sqlite3.connect(path)) as src, src:
                    src.execute("UPDATE message SET data=? WHERE id='msg_a1'", (json.dumps(record),))
                opencode.sync(self.con, source=path, full=True)
                rep = report.task_report(self.con, "A")
                self.assertFalse(rep["complete"])
                self.assertIsNone(rep["native_cost"]["total_usd"])
                self.assertEqual(rep["native_cost"]["known_subtotal_usd"], .10)
                self.assertIn("Evidence complete: no", self.draft()["body"])

    def test_partial_measurements_contribute_observations_without_closing_the_total(self):
        path = self.opencode_store("partial", "msg_u1", 0.20, 50)
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_remove(data,'$.tokens.input') WHERE id='msg_a1'")
        opencode.sync(self.con, source=path)
        self.assign("A", "opencode:msg_u1")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["attributed"]["output_tokens"], 50)
        self.assertFalse(rep["complete"])
        self.assertIsNone(rep["native_cost"]["total_usd"])
        self.assertEqual(rep["native_cost"]["known_subtotal_usd"], 0.20)

    def test_claude_provisional_usage_is_an_observation_until_its_first_final(self):
        path = Path(self.tmp.name, "stream.jsonl")
        response = claude_response("block", "p", "streamed")
        response["message"]["usage"].update(input_tokens=0, cache_read_input_tokens=0, cache_creation_input_tokens=0)
        response["message"]["stop_reason"] = None
        write_records(path, [claude_user("p"), response])
        claude.import_claude_file(self.con, str(path))
        self.assign("A", "claude:p")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["attributed"]["output_tokens"], 1)
        self.assertFalse(rep["complete"])
        response["message"]["stop_reason"] = "end_turn"
        write_records(path, [response], mode="a")
        claude.import_claude_file(self.con, str(path))
        self.assertTrue(report.task_report(self.con, "A")["complete"])

    def test_claude_final_with_unavailable_counters_cannot_close_the_bill(self):
        path = Path(self.tmp.name, "only-final.jsonl")
        message = claude_response("block", "p", "partial")
        message["message"]["usage"] = {"output_tokens": 8}
        write_records(path, [claude_user("p"), message])
        claude.import_claude_file(self.con, str(path))
        self.assign("A", "claude:p")
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["attributed"]["output_tokens"], 8)
        self.assertFalse(rep["complete"])

    def test_upgraded_v11_opencode_observations_preserve_parents_and_unfinished_gaps(self):
        path = self.opencode_store("upgraded", "msg_u1", 0.20, 50, independent=True)
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_remove(data,'$.time.completed') WHERE id='msg_a1'")
        opencode.sync(self.con, source=path)
        source_id, session_key = self.con.execute(
            "SELECT source_id, session_key FROM responses WHERE response_id='opencode:msg_unique'").fetchone()
        # Reproduce a v1.11.1 ledger: parents and unfinished rows lived only in
        # opencode_response_observations (no native_response_inputs or opencode_incomplete_responses).
        self.con.execute("DELETE FROM native_response_inputs WHERE session_key=?", (session_key,))
        self.con.execute("DROP TABLE opencode_incomplete_responses")
        self.con.execute("""CREATE TABLE opencode_response_observations (
            session_key TEXT NOT NULL, response_id TEXT NOT NULL, source_id INTEGER NOT NULL,
            parent TEXT, measurement TEXT NOT NULL, ts REAL, ordinal_num INTEGER,
            PRIMARY KEY(session_key,response_id,source_id)) WITHOUT ROWID""")
        self.con.executemany(
            "INSERT INTO opencode_response_observations VALUES(?,?,?,?,?,?,?)",
            [(session_key, "opencode:msg_u1", source_id, None, json.dumps("user_message"), 1.0, 0),
             (session_key, "opencode:msg_unique", source_id, "msg_u1", json.dumps({"cost_usd": 0.10}), 2.0, 1),
             (session_key, "opencode:msg_a1", source_id, "msg_u1", json.dumps("unfinished"), 3.0, 2)])
        self.con.execute("UPDATE sources SET sha256='oc8:old' WHERE id=?", (source_id,))
        self.con.commit()
        self.assertEqual(self.con.execute(
            "SELECT COUNT(*) FROM native_response_inputs WHERE session_key=?", (session_key,)).fetchone()[0], 0)
        self.assign("A", "opencode:msg_u1")
        # Query without resync (as when the native OpenCode DB is unavailable).
        rep = report.task_report(self.con, "A")
        self.assertEqual(rep["measured"]["attributed_responses"], ["opencode:msg_unique"])
        self.assertFalse(rep["complete"])
        self.assertIsNone(rep["native_cost"]["total_usd"])
        self.assertEqual(rep["native_cost"]["known_subtotal_usd"], 0.10)
        # Once the native store is synced again, oc9: retires the legacy rows cleanly.
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_set(data,'$.time.completed',123) WHERE id='msg_a1'")
        opencode.sync(self.con, source=path)
        self.assertEqual(self.con.execute("SELECT COUNT(*) FROM opencode_response_observations").fetchone()[0], 0)
        self.assertAlmostEqual(report.task_report(self.con, "A")["native_cost"]["total_usd"], 0.30)

    def test_failed_opencode_message_read_preserves_existing_witnesses_and_gaps(self):
        path = self.opencode_store("locked", "msg_u1", 0.20, 50, independent=True)
        with closing(sqlite3.connect(path)) as source, source:
            source.execute("UPDATE message SET data=json_remove(data,'$.time.completed') WHERE id='msg_a1'")
        opencode.sync(self.con, source=path)
        session_key = self.con.execute(
            "SELECT session_key FROM responses WHERE response_id='opencode:msg_unique'").fetchone()[0]
        self.con.execute("INSERT INTO session_assignments(session_key,task_id,evidence,created_at)"
                         " VALUES(?,?,'explicit',0)", (session_key, "A"))
        # Simulate a locked/unreadable message table during resync: existing parents
        # and unfinished-response gaps must survive instead of closing the bill.
        real_fetch = opencode._fetch_dicts

        def locked_message(native, table, *args, **kwargs):
            if table == "message":
                raise sqlite3.OperationalError("database is locked")
            return real_fetch(native, table, *args, **kwargs)

        orig_fetch = opencode._fetch_dicts
        opencode._fetch_dicts = locked_message
        try:
            opencode.sync(self.con, source=path, full=True)
        finally:
            opencode._fetch_dicts = orig_fetch
        rep = report.task_report(self.con, "A")
        self.assertFalse(rep["complete"])
        self.assertIsNone(rep["native_cost"]["total_usd"])
        self.con.execute("DELETE FROM session_assignments")
        self.assign("B", "opencode:msg_u1")
        rep_b = report.task_report(self.con, "B")
        self.assertEqual(rep_b["measured"]["attributed_responses"], ["opencode:msg_unique"])
        self.assertFalse(rep_b["complete"])
        self.assertIsNone(rep_b["native_cost"]["total_usd"])
