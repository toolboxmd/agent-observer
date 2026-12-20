"""Synthetic public-format fixtures only. No provider, network or credentials."""
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from agent_observer import db, lookup, report
from agent_observer.adapters import antigravity, t3
from tests.test_t3_v2 import ROOT, write_v2


def varint(value):
    out = bytearray()
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    return bytes([*out, value])


def proto(*entries):
    out = bytearray()
    for tag, value in entries:
        if isinstance(value, int):
            out.extend(varint(tag * 8) + varint(value))
        else:
            data = value.encode() if isinstance(value, str) else value
            out.extend(varint(tag * 8 + 2) + varint(len(data)) + data)
    return bytes(out)


class AntigravityTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.dict(os.environ, {"HOME": str(self.root),
                               "GEMINI_HOME": str(self.root / ".gemini"), "T3CODE_HOME": str(self.root / "t3")}))
        self.app = self.root / ".gemini/antigravity-cli"
        self.profile = self.root / "t3/userdata/providers/antigravity/instance-a/antigravity-acp"
        self.con = db.connect(str(self.root / "ledger"))
        self.addCleanup(self.con.close)
        db.init_db(self.con)

    def transcript(self, app, sid, name="transcript.jsonl"):
        path = app / "brain" / sid / ".system_generated/logs" / name
        path.parent.mkdir(parents=True, exist_ok=True)
        records = [
            {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "content": "fixture prompt"},
            {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "content": "fixture <private> reply",
             "tool_calls": [{"name": "read_file", "args": {"TargetFile": "/test/example.py", "other": "fixture-only"}}]},
            {"step_index": 3, "source": "SYSTEM", "type": "NEW_FORMAT", "content": "private fixture"},
        ]
        path.write_text("".join(json.dumps(r) + "\n" for r in records))
        return path

    def database(self, app, sid):
        path = app / "conversations" / (sid + ".db")
        path.parent.mkdir(parents=True, exist_ok=True)
        native = sqlite3.connect(path)
        self.addCleanup(native.close)
        native.executescript("PRAGMA journal_mode=WAL; CREATE TABLE steps(idx INTEGER,metadata BLOB);"
                             "CREATE TABLE gen_metadata(idx INTEGER,data BLOB);")
        return native, path

    def test_delta_follows_removed_aliases_and_model_names_but_skips_unrelated_usage(self):
        def step(native, alias, amount):
            native.execute("INSERT INTO steps VALUES(2,?)", (proto((9, proto(
                (1, 9999), (2, amount), (11, alias)))),))
            native.commit()

        left, path = self.database(self.app, "a")
        step(left, "shared", 9)
        step(self.database(self.app, "b")[0], "shared", 3)
        step(self.database(self.app, "c")[0], "other", 4)
        antigravity.sync(self.con)
        left.execute("DELETE FROM steps")
        step(left, "new", 5)
        with patch.object(antigravity.usage, "grouped", wraps=antigravity.usage.grouped) as grouped:
            antigravity.sync(self.con, source=str(path))
            self.assertEqual({r["sid"] for r in grouped.call_args.args[0]}, {"a", "b"})
        antigravity.sync(self.con, source=str(self.transcript(self.app, "b")))
        left.execute("INSERT INTO gen_metadata VALUES(8,?)", (proto((1, proto(
            (3, 9999), (19, "Gemini 3 Pro")))),))
        left.commit()
        antigravity.sync(self.con, source=str(path))

        def rows():
            return [tuple(r) for r in self.con.execute(
                "SELECT session_id,total_tokens,model,turn_id FROM responses ORDER BY session_id")]

        self.assertEqual(rows(), [("a", 5, "gemini-3-pro", None),
                                  ("b", 3, "gemini-3-pro", "antigravity:b:step:0"),
                                  ("c", 4, "gemini-3-pro", None)])
        left.execute("DELETE FROM gen_metadata")
        left.commit()
        antigravity.sync(self.con, source=str(path))
        delta = rows()
        self.assertEqual(delta[-1][2], "antigravity-model-9999")
        antigravity.sync(self.con, full=True)
        self.assertEqual(rows(), delta)

    def test_usage_wal_alias_bridge_retry_and_transcript(self):
        self.transcript(self.profile, "example")
        native, path = self.database(self.profile, "example")
        # A generation has the model and cache buckets; a step has a different
        # native alias, inclusive output and a retry on another model.
        a = proto((2, 100), (4, 5), (5, 20), (11, "resp-A"))
        b = proto((3, 35), (9, 10), (10, 30), (12, "request-A"))
        retry = proto((1, 1026), (2, 12), (3, 3), (11, "retry"))
        native.execute("INSERT INTO gen_metadata VALUES(8,?)", (proto((1, proto(
            (19, "Gemini 3 Pro"), (4, a), (9, proto((4, proto((1, 1700000000)))))))),))
        native.execute("INSERT INTO steps VALUES(2,?)", (proto((9, b), (28, proto((2, retry)))),))
        native.commit()
        first = antigravity.sync(self.con)
        self.assertEqual((first["responses_inserted"], first["malformed"]), (3, 1))
        native.execute("INSERT INTO steps VALUES(5,?)", (proto((9, proto((2, 1), (11, "resp-A"), (12, "request-A")))),))
        native.execute("INSERT INTO steps VALUES(6,?)", (b"\x80",))
        native.commit()
        self.assertEqual(antigravity.sync(self.con, source=str(path))["malformed"], 1)
        rows = [tuple(r) for r in self.con.execute(
            "SELECT model,input_tokens,cached_input_tokens,cache_write_input_tokens,output_tokens,"
            "reasoning_output_tokens,total_tokens FROM responses ORDER BY model")]
        self.assertEqual(rows, [("claude-opus-4-6",12,0,0,3,0,15), ("gemini-3-pro",100,20,5,40,10,165)])
        self.assertEqual(self.con.execute("SELECT turn_id FROM responses WHERE model='claude-opus-4-6'").fetchone()[0],
                         "antigravity:example:step:0")
        self.assertEqual(self.con.execute("SELECT ts FROM responses WHERE model='gemini-3-pro'").fetchone()[0], 1700000000)
        self.assertEqual(antigravity.sync(self.con)["unchanged"], 2)
        replay = antigravity.sync(self.con, full=True)
        self.assertEqual((replay["responses_inserted"], replay["events_inserted"]), (0,0))
        errors = self.con.execute("SELECT error,line_excerpt FROM import_errors ORDER BY error").fetchall()
        self.assertEqual([tuple(r) for r in errors], [("malformed_usage",""),("unknown_record","")])
        ids = [r[0] for r in self.con.execute("SELECT id FROM events WHERE family IN ('assistant_message','tool_call') ORDER BY id")]
        text, call = lookup.show(self.con, ids)
        self.assertEqual(text["text"], "fixture <private> reply")
        self.assertEqual(call["input"], {"TargetFile": "/test/example.py", "other": "fixture-only"})
        for value in ("private fixture", "fixture prompt", "fixture <private> reply", "fixture-only"):
            self.assertNotIn(value, '\n'.join(self.con.iterdump()))

    def test_matching_generation_names_step_without_naming_a_different_retry(self):
        native, path = self.database(self.app, "switch")
        native.execute("INSERT INTO gen_metadata VALUES(4,?)", (proto((1, proto((19, "Gemini 3 Pro")))),))
        native.execute("INSERT INTO steps VALUES(4,?)", (proto(
            (9, proto((2, 11))), (28, proto((2, proto((1, 1026), (2, 4)))))),))
        native.commit()
        self.assertEqual(antigravity.sync(self.con, source=str(path))["responses_inserted"], 2)
        self.assertEqual([tuple(r) for r in self.con.execute(
            "SELECT model,total_tokens FROM responses ORDER BY total_tokens")],
            [("claude-opus-4-6", 4), ("gemini-3-pro", 11)])

    def test_malformed_replacement_keeps_last_measured_response(self):
        native, path = self.database(self.app, "recover")
        native.execute("INSERT INTO steps VALUES(2,?)", (proto((9, proto((2, 9)))),))
        native.commit()
        self.assertEqual(antigravity.sync(self.con, source=str(path))["responses_inserted"], 1)
        native.execute("UPDATE steps SET metadata=?", (b"\xff",))
        native.commit()
        stats = antigravity.sync(self.con, source=str(path))
        self.assertEqual(stats["malformed"], 1)
        self.assertEqual(self.con.execute("SELECT total_tokens FROM responses").fetchone()[0], 9)

    def test_default_and_private_discovery_full_preferred_and_unknown_usage(self):
        self.transcript(self.app, "standalone")
        full = self.transcript(self.app, "standalone", "transcript_full.jsonl")
        private = self.transcript(self.profile, "private")
        self.assertEqual(set(antigravity.discover()), {str(full), str(private)})
        self.assertEqual(antigravity.discover(str(self.root / ".gemini")), [str(full)])
        result = antigravity.sync(self.con)
        self.assertEqual(result["events_inserted"], 8)
        self.assertEqual(report.scope_totals(self.con, {"antigravity:standalone"})["usage_status"], "unknown")

    def test_cross_profile_alias_is_counted_once_and_db_override_is_scoped(self):
        left, _ = self.database(self.app, "standalone")
        right, _ = self.database(self.profile, "copied")
        for native, amount in ((left, 4), (right, 7)):
            native.execute("INSERT INTO steps VALUES(8,?)", (proto((9, proto(
                (2, amount), (7, "shared-message"), (11, f"response-{amount}")))),))
            native.commit()
        self.assertEqual(antigravity.sync(self.con)["responses_inserted"], 1)
        self.assertEqual(self.con.execute("SELECT total_tokens FROM responses").fetchone()[0], 7)
        with patch.dict(os.environ, {"ANTIGRAVITY_DATA_DIR": str(self.profile / "conversations")}):
            self.assertEqual(len(antigravity.discover()), 2)
            self.assertEqual(len(antigravity.discover(str(self.root / ".gemini"))), 1)

    def test_native_transcript_optional_source_and_bookkeeping(self):
        path = self.transcript(self.profile, "child")
        steps = [{"type": "SYSTEM_MESSAGE"}, {"type": "USER_INPUT", "content": "input"},
                 {"type": "PLANNER_RESPONSE", "tool_calls": [{"name": "view_file"}]},
                 {"type": "VIEW_FILE"}, {"type": "CHECKPOINT"}, {"type": "ERROR_MESSAGE"},
                 {"type": "PLANNER_RESPONSE", "content": "example response"}, {"type": "FUTURE_STEP"}]
        path.write_text("".join(json.dumps(dict(step, step_index=i)) + "\n" for i, step in enumerate(steps)))
        stats = antigravity.sync(self.con)
        self.assertEqual((stats["events_inserted"], stats["malformed"]), (5, 1))
        self.assertEqual(tuple(self.con.execute("SELECT kind,is_genuine FROM user_messages").fetchone()),
                         ("unknown", 0))
        families = {r[0] for r in self.con.execute("SELECT family FROM events")}
        self.assertEqual(families, {"lifecycle", "tool_call", "tool_result", "compaction", "assistant_message"})
        event = self.con.execute("SELECT id FROM events WHERE family='assistant_message'").fetchone()[0]
        self.assertEqual(lookup.show(self.con, [event])[0]["text"], "example response")

    def test_t3_binds_only_same_driver_strong_native_thread(self):
        self.transcript(self.profile, "joined")
        self.transcript(self.profile, "weak")
        antigravity.sync(self.con)
        db.upsert_session(self.con, "grok:joined", "grok", "joined")
        state = write_v2(str(self.root / "chromeria-v2.sqlite"))
        with closing(sqlite3.connect(state)) as native:
            for sid, strength in (("joined", "strong"), ("weak", "weak")):
                payload = {"driver": "antigravity", "nativeThreadRef": {
                    "driver": "antigravity", "nativeId": sid, "strength": strength}}
                native.execute("INSERT INTO orchestration_v2_projection_provider_threads("
                               "provider_thread_id,thread_id,provider,status,updated_at,payload_json,driver)"
                               " VALUES(?,?,?,'idle','2026-10-19',?,?)",
                               ("provider-" + sid, ROOT, "instance-a", json.dumps(payload), "antigravity"))
            native.commit()
        t3.sync(self.con, source=state)
        bound = {tuple(r) for r in self.con.execute("SELECT session_key,task_id FROM session_assignments"
                                                    " WHERE session_key IN ('antigravity:joined','antigravity:weak','grok:joined')")}
        self.assertEqual(bound, {("antigravity:joined", "example/beta#5")})

    def test_numeric_model_with_base_and_effort_names_keeps_known_base(self):
        native, path = self.database(self.app, "models")
        for idx, name in enumerate(("gemini-4-neon", "gemini-4-neon-high")):
            native.execute("INSERT INTO gen_metadata VALUES(?,?)", (idx, proto((1, proto(
                (3, 1532), (19, name))))))
        native.execute("INSERT INTO steps VALUES(9,?)", (proto((9, proto((1, 1532), (2, 1)))),))
        native.commit()
        antigravity.sync(self.con, source=str(path))
        self.assertEqual(self.con.execute("SELECT model FROM responses").fetchone()[0], "gemini-4-neon")
