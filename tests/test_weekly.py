import json
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path

from agent_observer import cli, report, pricing, weekly
from agent_observer.adapters import antigravity_usage, grok, t3_purpose
from agent_observer.ingest import iso_ts
from tests import test_t3_purpose as fixture


class WeeklyTest(fixture.PurposeFixture):
    def setUp(self):
        super().setUp()
        self.at = iso_ts(fixture.TIME)

    def test_alias(self):
        self.assertEqual(t3_purpose.task_id(self.con, dict(fixture.REF, host="github")), "example/project#7")

    def test_window(self):
        self.native.execute(f"UPDATE {fixture.PREFIX}provider_turns SET payload_json=json_set("
                            "payload_json,'$.startedAt',?,'$.model','gpt-6-astra',"
                            "'$.turnTokenUsage.cachedInputTokens',10,"
                            "'$.usageClosure',json(?)) WHERE provider_turn_id='turn-a'",
                            (fixture.TIME, json.dumps(dict(version=1,state="open",reason="prompt_suggestion_sampled"))))
        self.assertEqual(self.refresh()["failed"], [])
        doc = weekly.export(self.con, self.at, self.at+1, "rocky", "env", pricing.load_schedule())
        self.assertNotIn("private sentence", json.dumps(doc))
        self.assertEqual(weekly.export(self.con, self.at-1, self.at, "rocky", "env")["turns"], [])
        rep = weekly.combine([doc, doc], "task", ["rocky","cavallo"])
        self.assertEqual(rep["missing_hosts"], ["cavallo"])
        self.assertEqual(list(rep["groups"]), ["example/project#7"])
        total = rep["total"]
        self.assertEqual(total["expected_turns"], 1)
        self.assertEqual(total["prompt_suggestion_sampled"], 1)
        self.assertEqual(total["measured_share"], 1)
        self.assertAlmostEqual(total["estimated_usd"], .00033)
        self.assertEqual(total["cache_read_share"], 10/22)
        task = report.task_report(self.con, "example/project#7", schedule=pricing.load_schedule())
        self.assertAlmostEqual(task["observed"]["estimated_usd"], .00033)
        self.assertTrue(task["native_purpose"]["coverage_gaps"])

    def update(self, table, column, key, **values):
        name = fixture.PREFIX + table
        self.native.execute(f"UPDATE {name} SET payload_json=json_patch(payload_json,?) WHERE {column}=?",
                            (json.dumps(values), key))

    def local(self):
        self.assertEqual(self.refresh()["failed"], [])
        return weekly.export(self.con, self.at, self.at+1, "rocky", "env", pricing.load_schedule())

    def test_antigravity_native_and_fallback(self):
        self.provider("antigravity")
        self.run_turn("ag", "antigravity", fixture.PURPOSE, [], fixture.strong("antigravity", "step:0"))
        self.update("provider_turns", "provider_turn_id", "turn-ag", startedAt=fixture.TIME,
                    turnTokenUsage=dict(cachedInputTokens=8, cacheCreationTokens=2, reasoningTokens=1,
                                        models=["gemini-test"]))
        self.assertEqual(self.local()["turns"][0]["source"], "chromeria")
        self.con.execute("INSERT INTO responses(response_id,source_id,harness,session_key,turn_id,model,"
                         "input_tokens,cached_input_tokens,cache_write_input_tokens,output_tokens,"
                         "reasoning_output_tokens,semantics) VALUES('ag', (SELECT min(id) FROM sources),"
                         "'antigravity','antigravity:historic-antigravity','antigravity:historic-antigravity:step:0',"
                         "'gemini-test',12,8,2,4,1,?)", (antigravity_usage.SEMANTICS,))
        schedule = {"models": {"gemini-test": {"semantics": [antigravity_usage.SEMANTICS],
                    "rates": {k: 1 for k in pricing.BUCKETS}}}}
        def measure():
            doc = weekly.export(self.con, self.at, self.at+1, "rocky", "env", schedule)
            turn, = doc["turns"]
            self.assertEqual(turn["input_tokens"], 22)
            self.assertAlmostEqual(turn["usd"], .000026)
            return turn["source"]
        self.assertEqual(measure(), "reconciled")
        self.con.execute("UPDATE responses SET input_tokens=99")
        self.assertEqual(measure(), "chromeria")

    def test_grok_call_with_unavailable_acp(self):
        self.native.execute(f"CREATE TABLE {fixture.PREFIX}turn_items (turn_item_id,thread_id,run_id,"
                            "provider_thread_id,provider_turn_id,type,payload_json)")
        self.row("turn_items", ["item","t","g","pt-grok","turn-g","command_execution"],
                 dict(id="item", threadId="t", runId="g", providerThreadId="pt-grok",
                      providerTurnId="turn-g", type="command_execution", nativeItemRef=fixture.strong("grok","call")))
        self.update("provider_turns", "provider_turn_id", "turn-g", startedAt=fixture.TIME,
                    turnTokenUsage=dict(usageStatus="unavailable", inputTokens=None, outputTokens=None))
        root = Path(self.tmp.name, "historic-grok")
        root.mkdir()
        records = [dict(sessionUpdate="turn_completed", prompt_id="done",
                        usage=dict(inputTokens=400, outputTokens=40, totalTokens=440, cachedReadTokens=300,
                                   cacheCreationTokens=0, reasoningTokens=4, modelUsage={})),
                   dict(sessionUpdate="tool_call", toolCallId="call")]
        (root / "updates.jsonl").write_text("".join(json.dumps(dict(method="session/update",
            params=dict(sessionId=root.name, update=r, _meta=dict(promptId="done"))))+"\n" for r in records))
        grok.import_grok_session(self.con, str(root), full=True)
        turn, = self.local()["turns"]
        self.assertEqual((turn["source"], turn["input_tokens"]), ("native_only", 400))

    def test_remote_claims_and_run_group(self):
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME)
        self.update("threads", "thread_id", "t", title="reviewer", prismRole="planner")
        launch = dict(prismRole="reviewer", lane="hard", title="sensitive",
                      delegatedFrom=dict(purposeLaunch=dict(launchId="launch")))
        self.row("subagents", ["sub", "t", "a", "app_owned", "remote", None],
                 dict(id="sub", threadId="t", runId="a", origin="app_owned", driver="remote",
                      runGroupId="group", remoteChild=dict(environmentId="peer", runId="remote", launch=launch)))
        local = self.local()
        self.assertNotIn("sensitive", json.dumps(local))
        self.assertEqual(local["claims"][0]["launchId"], "launch")
        parent, = local["turns"]
        self.assertEqual(parent["role"], "planner")
        reviewer = dict(parent, run="remote", role="unattributed", status="failed", retryOfRunId="prior")
        other = dict(parent, run="other", role="reviewer", provider_turn_id="other", runGroupId="group")
        peer = dict(local, environment_id="peer", machine="bestia", turns=[reviewer,other], claims=[])
        rep = weekly.combine([local, peer, peer], "role", ["rocky","bestia","cavallo"])
        self.assertEqual(rep["total"]["expected_turns"], 3)
        self.assertEqual(rep["joined_remote_runs"], 1)
        group = rep["groups"]["reviewer"]
        self.assertEqual((group["review_rounds"],group["review_members"]), (1,2))
        self.assertEqual(group["drivers"], {"failed":1, "retries":1})
        self.assertEqual(rep["missing_hosts"], ["cavallo"])
        reviewer["run"] = "via-launch"
        reviewer["launchId"] = "launch"
        self.assertEqual(weekly.combine([local, peer], "machine", [])["joined_remote_runs"], 1)

    def test_cli_partial_unknown_and_peer_window(self):
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME,
                    turnTokenUsage=dict(usageStatus="partial", outputTokens=None))
        self.update("provider_turns", "provider_turn_id", "turn-b", startedAt=fixture.TIME,
                    turnTokenUsage=None)
        self.local()
        self.con.commit()
        args = ["--db", self.db_path, "weekly", "--since", "7d", "--until", str(self.at+1)]
        with redirect_stdout(StringIO()) as out:
            self.assertEqual(cli.main(args + ["--export"]), 0)
        doc = json.loads(out.getvalue())
        path = Path(self.tmp.name, "peer.json")
        path.write_text(json.dumps(doc))
        with redirect_stdout(StringIO()) as out:
            self.assertEqual(cli.main(args + ["--from-summary", str(path), "--json"]), 0)
        total = json.loads(out.getvalue())["total"]
        self.assertEqual(total["sources"], {"partial_chromeria":1, "unknown":1})
        self.assertEqual(total["measured_share"], .5)
        self.assertEqual(total["unpriced_turns"], 1)
        with self.assertRaises(ValueError):
            weekly.combine([doc, dict(doc, until=self.at)], "task", [])

    def test_native_driver_scope_and_local_role(self):
        self.sync("codex-mini.jsonl")
        self.update("run_attempts", "attempt_id", "attempt-a", nativeThreadId="sess-fixture-mini-01",
                    attemptReason="recovery", retryOfRunId="prior")
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME,
                    nativeInputs=[dict(version=1, kind="turn", nativeId="turn-mini-aaa",
                                       validation="codex_turn_started")],
                    turnTokenUsage=dict(inputTokens=3000, outputTokens=350))
        self.update("runs", "run_id", "a", prismRole="worker", lane="easy", effort="high", parentRunId="p")
        for idx, family in enumerate(["read","read","tool_result","tool_result","tool_result","compaction","read"]):
            self.con.execute("INSERT INTO events(session_key,turn_id,family,native_id,ts,target,name,status) "
                             "VALUES('codex:sess-fixture-mini-01','codex:turn-mini-aaa',?,?,?,"
                             "'private-command','bash','failed')", (family, str(idx), self.at+idx/10))
        self.con.execute("UPDATE responses SET ts=? WHERE response_id='codex:resp-mini-003'", (self.at,))
        doc = self.local()
        self.assertNotIn("private-command", json.dumps(doc))
        self.assertEqual(doc["unplaced_responses"], 1)
        turn, = doc["turns"]
        self.assertEqual((turn["role"],turn["lane"],turn["effort"],turn["parentRunId"]),
                         ("worker","easy","high","p"))
        self.assertEqual(turn["source"], "reconciled")
        for by in weekly.BY:
            group = weekly.combine([doc], by, [])["groups"][turn[by] if by != "machine" else "rocky"]
            self.assertEqual(group["input_tokens"], 3000)
            self.assertEqual(group["drivers"], dict(repeated_read=1, repeated_command=1, repeated_failure=1,
                                                    retries=1, compactions=1))
