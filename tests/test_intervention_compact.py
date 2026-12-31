"""Compact, batched and session-grouped review context (#201)."""

import hashlib
import json
import os
import re
import unittest
from unittest import mock

from agent_observer import interventions, lookup, verdicts
from agent_observer.adapters import antigravity, claude, codex
from tests.test_interventions import (
    TOKEN, CliTest as _Cli, InterventionsCase, _line, _tool_result, _tool_use,
    _write, verdict)

RUNTIME = "<runtime_info>host rocky</runtime_info>"
TOOL_USE = "<t3_code_tool_use>\nUse the t3 tools.\n</t3_code_tool_use>"
WRAP = "<t3_code_instructions>" + "Rules. " * 400 + "</t3_code_instructions>\n"
MARKER = re.compile(r"\n\n\[transport boilerplate omitted: (\d+) chars\]\Z")


def receipts(item):
    return [a["receipt"] for t in item["before"] + item["after"]
            for a in t["activity"] if a["type"] == "tool"]


# Chromeria's exact opener; a sender's own example does not start like this.
CHROMERIA_RUNTIME = (
    "<runtime_info>In case you're asked: you are running in Chromeria, the fork of T3 Code, "
    "through the Grok harness.</runtime_info>\n\n<pull_request_linking>\nx\n"
    "</pull_request_linking>\nUse `t3_feedback` only when the user asks.\n\n" + TOOL_USE)
DIRECTION = ("<<<AGENTSMD_PROJECT_DIRECTION_V1>>>\n{}\n<<<AGENTSMD_SECTION a V>>>\n"
             "<<<END_AGENTSMD_PROJECT_DIRECTION_V1 a>>>")
PASTED = "Explain this block:\n<runtime_info>sample I pasted</runtime_info>"


def request_first(request, guidance="## Mode\n\nRules."):
    """Chromeria's request-first ACP prompt, as t3AcpPromptWithInstructions builds it."""
    digest = hashlib.sha256(guidance.encode()).hexdigest()[:16]
    return (f"<user_request>\n{request}\n</user_request>\n\n<t3_code_instructions>\n"
            f"{guidance}\n\n[T3 Code {digest}]\n</t3_code_instructions>")


class StripTransportTest(unittest.TestCase):
    def test_framed_prompts_lose_only_their_framing(self):
        old = WRAP + "<user_request>\n%s\n</user_request>"
        for request in ("Fix the build.\n\n    keep(indent)", PASTED,
                        "Why this?\n" + request_first("quoted")):
            for text in (
                    request_first(request),
                    request_first(request) + CHROMERIA_RUNTIME,
                    old % request,
                    old % request + CHROMERIA_RUNTIME,
                    request_first("Context handoff (manual_context):\nold\n\nUser message:\n"
                                  + request),
                    DIRECTION + "\n" + request,
                    request + "\n" + DIRECTION,
                    request + "\n" + CHROMERIA_RUNTIME + "\n" + DIRECTION):
                with self.subTest(text=text[:60], request=request[:20]):
                    self.assertEqual(
                        interventions._strip_transport(text, sent=True), request)
                    # Copied text proves nothing about who sent it.
                    self.assertEqual(interventions._strip_transport(text), text)

    def test_words_without_framing_survive(self):
        signed = request_first("mine")
        for text in (
                PASTED, PASTED + "\n" + TOOL_USE, RUNTIME, DIRECTION,
                RUNTIME + "\nWhat is this?", TOOL_USE + "\nWhat is this?",
                "# AGENTS.md instructions for /w\n<INSTRUCTIONS>\nr\n</INSTRUCTIONS>\nReview these.",
                "Why does " + DIRECTION + " appear in my prompt?",
                signed.replace("Rules.", "Edited."),  # the signature no longer matches
                signed + "\nWhy did I get this?",
                "<user_request>\nmine\n</user_request>"):
            with self.subTest(text=text[:60]):
                self.assertEqual(interventions._strip_transport(text, sent=True), text)

    def test_recorded_request_length_proves_a_final_block_was_pasted(self):
        for pasted in (PASTED, "Explain this: " + DIRECTION):
            fingerprint = (len(pasted), interventions.text_hash(pasted), 0)
            self.assertEqual(interventions._strip_transport(
                pasted + "\n" + CHROMERIA_RUNTIME, fingerprint), pasted)
        # A whole envelope pasted into a Chromeria thread is the request too.
        pasted = request_first("Fix it.")
        fingerprint = (len(pasted), interventions.text_hash(pasted), 0)
        self.assertEqual(interventions._strip_transport(pasted, fingerprint, True), pasted)


class CompactCase(InterventionsCase):
    """One Claude session with failing, hidden-failure and unanswered calls."""

    def setUp(self):
        super().setUp()
        s = "sess-compact"
        self.path = os.path.join(self.root, "claude", "proj", f"{s}.jsonl")
        self.big = "start " + "x" * 9000 + " 3 FAILED"
        _write(self.path, [
            _line(s, "user", "p1", WRAP + "<user_request>\nrun the tests\n</user_request>", 300),
            _line(s, "assistant", "k1", _tool_use("t1", "Bash", {"command": "pytest\n  -q | tail"}), 301),
            _line(s, "user", "k2", _tool_result("t1", self.big), 302),
            _line(s, "assistant", "k3", _tool_use("t2", "Edit", {
                "new_string": "b" * 900, "file_path": "/work/wrong.py"}), 303),
            _line(s, "user", "k4", _tool_result("t2", "Exit code 2\nno such file é", True), 304),
            _line(s, "assistant", "k5", _tool_use("t3", "Bash", {
                "command": f"GH_TOKEN={TOKEN} sleep 9"}), 305),
            _line(s, "user", "p2", "wrong file, you edited wrong.py", 306),
            _line(s, "assistant", "k6", [{"type": "text", "text": "Sorry."}], 307),
            _line(s, "user", "p3", "and still wrong", 308),
        ])
        claude.import_claude_file(self.con, self.path)
        self.sent(f"claude:{s}", "claude:p1", "run the tests")
        self.con.commit()

    def sent(self, session_key, native_id, request):
        """Chromeria's record of the words it sent as this native message."""
        self.con.execute(
            "CREATE TABLE IF NOT EXISTS t3_request_boundaries(thread_id TEXT, session_key TEXT,"
            " native_id TEXT, actor_kind TEXT, chars INTEGER, digest TEXT, markers INTEGER)")
        self.con.execute("INSERT INTO t3_request_boundaries VALUES('th',?,?,'client',?,?,0)", (
            session_key, native_id, len(request), interventions.text_hash(request)))

    def thread(self, thread_id, native_session):
        self.con.execute(
            "INSERT INTO t3_threads(thread_id, root_thread_id, provider, native_session,"
            " opened_by) VALUES(?,?,'claudeAgent',?,'client')",
            (thread_id, thread_id, native_session))


class CompactTest(CompactCase):
    def test_receipts_keep_target_outcome_size_and_excerpt(self):
        [item] = interventions.show(self.con, ["sub:claude:p2"], compact=True)
        first, second, third = receipts(item)
        self.assertTrue(first.startswith("Bash pytest -q | tail -> ok, 9015 bytes: start xx"), first)
        self.assertTrue(first.endswith("3 FAILED"))  # exit 0 hides a failed run
        self.assertTrue(second.startswith('Edit {"file_path": "/work/wrong.py"'), second)
        self.assertIn("-> error, exit 2, 27 bytes: Exit code 2 no such file é", second)
        self.assertTrue(third.endswith("-> no_result"), third)
        self.assertNotIn(TOKEN, json.dumps(item))
        for receipt in (first, second, third):
            self.assertNotIn("\n", receipt)
            self.assertLess(len(receipt), 700)
        tool = item["before"][0]["activity"][0]
        self.assertEqual(lookup.show(self.con, [tool["event"]])[0]["result"], self.big)
        self.assertEqual(item["before"][0]["omitted"], 0)
        [few] = interventions.show(self.con, ["sub:claude:p2"], compact=True, items=1)
        self.assertEqual(few["before"][0]["omitted"], 2)

    def test_denied_call_and_default_output(self):
        [item] = interventions.show(self.con, ["sub:claude:u4"], compact=True)
        self.assertIn("Bash git push -> denied, 34 bytes: PreToolUse:Bash hook error: read X",
                      receipts(item))
        [plain] = interventions.show(self.con, ["sub:claude:p2"])
        tool = plain["before"][0]["activity"][0]
        self.assertEqual((tool["input"], tool["tool"]), ("pytest\n  -q | tail", "Bash"))
        self.assertIn("chars cut", tool["output"])
        self.assertNotIn("receipt", tool)
        self.assertIn("<t3_code_instructions>", plain["before"][0]["prompt"]["text"])

    def test_marker_does_not_use_the_text_budget(self):
        [item] = interventions.show(self.con, ["sub:claude:p1"],
                                    strip_boilerplate=True, text_chars=13)
        self.assertTrue(item["text"].startswith("run the tests\n\n["), item["text"])
        omitted = int(MARKER.search(item["text"])[1])
        raw = WRAP + "<user_request>\nrun the tests\n</user_request>"
        self.assertEqual(omitted, len(raw) - len("run the tests"))
        [clean] = interventions.show(self.con, ["sub:claude:p2"], strip_boilerplate=True)
        self.assertEqual(clean["text"], "wrong file, you edited wrong.py")
        self.assertIn("output", clean["before"][0]["activity"][0])

    def test_only_a_prompt_chromeria_sent_loses_its_envelope(self):
        envelope = request_first("Fix it.") + CHROMERIA_RUNTIME
        path = os.path.join(self.root, "claude", "proj", "sess-resumed.jsonl")
        # Chromeria sent m1. The person then ran `claude --resume` and pasted
        # a complete envelope, so the same bound session holds both.
        _write(path, [_line("sess-resumed", "user", "m1", envelope, 400),
                      _line("sess-resumed", "user", "m2", envelope, 401),
                      _line("sess-resumed", "user", "m3", PASTED, 402)])
        claude.import_claude_file(self.con, path)
        self.thread("th-resumed", "sess-resumed")
        self.sent("claude:sess-resumed", "claude:m1", "Fix it.")
        self.con.commit()
        for flags in ({"strip_boilerplate": True}, {"compact": True}):
            with self.subTest(flags=flags):
                sent, pasted, block = (item["text"] for item in interventions.show(
                    self.con, ["sub:claude:m1", "sub:claude:m2", "sub:claude:m3"], **flags))
                self.assertEqual(MARKER.sub("", sent), "Fix it.")
                self.assertEqual(int(MARKER.search(sent)[1]), len(envelope) - len("Fix it."))
                self.assertEqual(pasted, envelope)
                self.assertEqual(block, PASTED)

    def test_antigravity_sessions_chromeria_ran_lose_their_envelope(self):
        # Framed Antigravity prompts have no recorded request (#207).
        envelope = request_first("Fix it.") + CHROMERIA_RUNTIME
        for sid in ("bound", "native"):
            path = os.path.join(self.root, "antigravity-acp", "brain", sid,
                                ".system_generated", "logs", "transcript.jsonl")
            _write(path, [{"step_index": 0, "type": "USER_INPUT", "source": "USER_EXPLICIT",
                           "status": "DONE", "created_at": "2026-10-01T10:00:00Z",
                           "content": f"<USER_REQUEST>\n{envelope}\n</USER_REQUEST>"}])
            antigravity.sync(self.con, source=path)
        self.thread("th-bound", "bound")
        self.con.commit()
        bound, native = interventions.show(self.con, [
            "sub:antigravity:bound:step:0", "sub:antigravity:native:step:0"], compact=True)
        self.assertEqual(MARKER.sub("", bound["text"]), "Fix it.")
        self.assertEqual(MARKER.sub("", native["text"]), envelope)

    def test_codex_outcome_comes_from_stated_exit_codes_only(self):
        def outcome(result, status=None):
            ledger = {"status": status, "detail_json": None}
            return interventions._tool_outcome("codex", ledger, result)
        def shell(code):
            return json.dumps({"chunk_id": "a", "wall_time_seconds": 0.1,
                               "exit_code": code, "output": ""})
        script = "Script completed\nWall time 1 seconds\nOutput:\n"
        self.assertEqual(outcome(shell(3)), ("error", 3))
        self.assertEqual(outcome(shell(0) + "\n" + shell(3)), ("error", 3))
        self.assertEqual(outcome(shell(0)), ("ok", 0))
        self.assertEqual(outcome('{"output":"x","metadata":{"exit_code":2}}'), ("error", 2))
        for said in ("Process", "Command"):
            self.assertEqual(outcome(
                f"Wall time: 1\n{said} exited with code 1\nOutput:\nx"), ("error", 1))
        # The same words inside a command's own output prove nothing, even a
        # saved shell result that a script prints.
        self.assertEqual(outcome(
            script + '{"chunk_id":"c1","wall_time_seconds":0.2,"output":"fail","exit_code":3}'),
            ("unknown", None))
        self.assertEqual(outcome("Process exited with code 0\nOutput:\n" + shell(9)), ("ok", 0))
        for data in ('{"exit_code":3}', '{"exit_code":0}', '{"metadata":{"exit_code":3}}',
                     '{"output":"x","metadata":{"exit_code":3}}', shell(0), shell(0) + '{"exit_code":3}',
                     shell(3) + " and more", "Process exited with code 5",
                     "Process exited with code 5\nOutput:\nx"):
            with self.subTest(data=data):
                self.assertEqual(outcome(script + data), ("unknown", None))
        for data in ('{"exit_code":3}', "a log\nProcess exited with code 5\nOutput:\nx"):
            with self.subTest(data=data):
                self.assertEqual(outcome(data), ("unknown", None))
        self.assertEqual(outcome("Script failed\nOutput:\nboom"), ("error", None))

    def test_missing_neighbor_source_keeps_its_status_and_ledger_facts(self):
        # The intervention's own log is readable; its activity's log is not.
        gone = os.path.join(self.root, "gone.jsonl")
        self.con.execute("INSERT INTO sources(harness, path, sha256, imported_at) VALUES('claude', ?, '', 0)", (gone,))
        self.con.execute(
            "UPDATE events SET source_id=(SELECT id FROM sources WHERE path=?)"
            " WHERE session_key='claude:sess-compact' AND family='tool_call'", (gone,))
        [item] = interventions.show(self.con, ["sub:claude:p2"], compact=True)
        self.assertEqual(item["status"], "ok")
        tools = item["before"][0]["activity"]
        self.assertEqual({t["status"] for t in tools}, {"source_missing"})
        self.assertIn("-> error", tools[1]["receipt"])
        self.assertRegex(tools[0]["receipt"], r"-> ok, 9015 bytes\Z")


class BatchedLookupTest(CompactCase):
    def test_one_lookup_for_many_interventions(self):
        ids = ["sub:claude:u2", "sub:claude:u4", "sub:claude:w2", "sub:claude:p2",
               "sub:codex:msg-u1", "sub:claude:nope"]
        for read in (interventions.show, interventions.show_sessions):
            for compact in (False, True):
                with self.subTest(read=read.__name__, compact=compact), mock.patch.object(
                        lookup, "show", wraps=lookup.show) as spy:
                    read(self.con, ids, compact=compact)
                    self.assertEqual(spy.call_count, 1)
                    wanted = spy.call_args.args[1]
                    self.assertEqual(len(wanted), len(set(wanted)))
        batched = interventions.show(self.con, ids)
        self.assertEqual(batched, [interventions.show(self.con, [i])[0] for i in ids])


class SessionGroupTest(CompactCase):
    def test_shared_turns_appear_once_in_order(self):
        report = interventions.show_sessions(
            self.con, ["sub:claude:p3", "sub:claude:u2", "sub:claude:p2", "sub:claude:p2",
                       "bogus"], compact=True)
        self.assertEqual(report["unresolved"], [{"id": "bogus", "status": "no_such_intervention"}])
        self.assertEqual([s["session"] for s in report["sessions"]],
                         ["claude:sess-compact", "claude:sess-one"])
        session, other = report["sessions"]
        self.assertEqual([(i["id"], i["status"], i["text"]) for i in session["interventions"]],
                         [("sub:claude:p2", "ok", "wrong file, you edited wrong.py"),
                          ("sub:claude:p3", "ok", "and still wrong")])
        line = session["timeline"]
        self.assertEqual([e["type"] for e in line],
                         ["prompt", "tool", "tool", "tool", "intervention", "assistant",
                          "intervention"])
        self.assertEqual([e.get("id") for e in line if e["type"] in ("prompt", "intervention")],
                         ["sub:claude:p1", "sub:claude:p2", "sub:claude:p3"])
        self.assertTrue(all("event" in e for e in line if e["type"] in ("tool", "assistant")))
        # sess-one goes on after u2's window: the rest is counted.
        shown = [e for e in other["timeline"] if e["type"] != "omitted"]
        total = len(interventions._timeline(
            self.con, "claude:sess-one", interventions._Evidence(self.con))[0])
        self.assertEqual(len(shown) + sum(e["count"] for e in other["timeline"]
                                          if e["type"] == "omitted"), total)

    def test_source_status_survives_grouping(self):
        os.remove(self.path)
        report = interventions.show_sessions(self.con, ["sub:claude:p2", "sub:claude:u2"])
        gone, fine = report["sessions"]
        self.assertEqual([(i["id"], i["status"]) for i in gone["interventions"]],
                         [("sub:claude:p2", "source_missing")])
        self.assertEqual(gone["timeline"], [])
        self.assertEqual(fine["interventions"][0]["status"], "ok")
        self.assertIn("sub:claude:p2 [source_missing]", interventions.render_sessions(report))

    def test_unknown_order_keeps_text_and_sequences_without_a_timeline(self):
        def msg(role, name):
            payload = {"type": "message", "role": role, "id": name,
                       "content": [{"type": "text", "text": name}]}
            if role == "user":
                payload["internal_chat_message_metadata_passthrough"] = {
                    "content_item_kinds": ["user.text"]}
            return {"type": "response_item", "payload": payload}
        meta = {"type": "session_meta", "payload": {"id": "copied", "thread_source": "user"}}
        one, two = (os.path.join(self.root, f"copied-{n}.jsonl") for n in "ab")
        _write(one, [meta, msg("user", "q1"), msg("assistant", "r1")])
        _write(two, [meta, msg("user", "q2"), msg("assistant", "r2"),
                     msg("user", "q1"), msg("assistant", "r1")])
        for path in (one, two, one):
            codex.import_codex_file(self.con, path)
        [session] = interventions.show_sessions(
            self.con, ["sub:codex:q1", "sub:codex:q2"])["sessions"]
        self.assertEqual([(i["status"], i["text"]) for i in session["interventions"]],
                         [("order_unknown", "q1"), ("order_unknown", "q2")])
        self.assertTrue(session["source_sequences"])
        self.assertEqual(session["timeline"], [])


class CompactCliTest(CompactCase):
    run_cli = _Cli.run_cli

    def test_show_flags(self):
        show = ("intervention", "show", "sub:claude:p2", "sub:claude:p3")
        code, out = self.run_cli(*show, "--compact", "--group-by-session", "--json")
        self.assertEqual(code, 0)
        self.assertEqual(len(json.loads(out)["sessions"][0]["interventions"]), 2)
        code, out = self.run_cli(*show, "--compact", "--group-by-session")
        self.assertEqual(out.count("Sorry."), 1)
        self.assertRegex(out, r"--- tool \[event \d+\] Edit .* -> error, exit 2")
        self.assertIn("transport boilerplate omitted", out)
        code, out = self.run_cli(*show, "--compact")
        self.assertEqual(out.count("Sorry."), 2)
        code, out = self.run_cli(*show, "--strip-boilerplate", "--json")
        self.assertIn("transport boilerplate omitted", out)
        self.assertNotIn('"receipt"', out)
        code, _ = self.run_cli(*show, "nope", "--group-by-session", "--json")
        self.assertEqual(code, 3)

    def test_verdict_groups_ids_are_opt_in(self):
        verdicts.add(self.con, [verdict("sub:claude:p2", problem="Edited the wrong file",
                                        group="wrong-file"),
                                verdict("sub:claude:u2", problem="Edited the wrong file",
                                        group="wrong-file")])
        self.con.commit()
        groups = ("verdict", "groups", "--behavior", "correction")
        _, out = self.run_cli(*groups, "--json")
        [plain] = json.loads(out)["groups"]
        self.assertNotIn("interventions", plain)
        self.assertEqual((plain["group"], plain["occurrences"], plain["repeats"],
                          plain["sessions"], plain["hosts"]),
                         ("wrong-file", 2, 1, 2, ["claude"]))
        _, out = self.run_cli(*groups, "--with-ids", "--json")
        [full] = json.loads(out)["groups"]
        self.assertEqual(sorted(full.pop("interventions")), ["sub:claude:p2", "sub:claude:u2"])
        self.assertEqual(full, plain)  # only the ids differ
        _, out = self.run_cli(*groups, "--with-ids")
        self.assertIn("  sub:claude:p2", out.splitlines())
        # The recurrence report still names the interventions of each group.
        _, out = self.run_cli("recurrence", "--behavior", "correction", "--json")
        self.assertEqual(len(json.loads(out)["groups"][0]["interventions"]), 2)


del _Cli

if __name__ == "__main__":
    unittest.main()
