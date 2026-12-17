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

    def test_antigravity_effort_prices_in_both_reports(self):
        from unittest.mock import patch
        rates = Path(self.tmp.name, "rates.json")
        entry = dict(mode="chat", input_cost_per_token=.000001, output_cost_per_token=.000002,
                     cache_read_input_token_cost=.0000005)
        bases = ["gemini-4-" + k for k in ("neon", "argon", "carbon", "hydrogen")]
        rates.write_text(json.dumps(dict(document={k: entry for k in bases + ["unknown"]})))
        self.provider("antigravity")
        self.run_turn("ag", "antigravity", fixture.PURPOSE, [])
        with patch.object(pricing, "t3_rates_path", return_value=str(rates)):
            for name in bases + ["gemini-4-neon-" + e for e in ("low","medium","high","xhigh","other")] + ["unknown-high"]:
                with self.subTest(name=name):
                    self.update("provider_turns", "provider_turn_id", "turn-ag", startedAt=fixture.TIME,
                                executedModel=name, turnTokenUsage=dict(models=[name], cachedInputTokens=8))
                    self.assertEqual(self.refresh()["failed"], [])
                    doc = weekly.export(self.con, self.at, self.at+1, "rocky", "env")
                    turn, = doc["turns"]
                    task = report.task_report(self.con, "example/project#7")["observed"]
                    unknown = name in ("unknown-high", "gemini-4-neon-other")
                    self.assertEqual(turn["unpriced"], unknown)
                    self.assertAlmostEqual(turn["usd"], 0 if unknown else .000026)
                    self.assertAlmostEqual(task["observed_usd"], turn["usd"])
        self.assertEqual(weekly._counter({"cacheCreationTokens": None}, "antigravity", "m")
                         ["cache_write_input_tokens"], 0)

    def test_child_claim_uses_own_purpose_across_windows(self):
        purpose = dict(fixture.PURPOSE, scope=dict(type="single", reference=dict(
            fixture.REF, repository="example/child", number=522)))
        self.row("subagents", ["sub", "t", "a", "app_owned", "remote", None],
                 dict(id="sub", threadId="t", runId="a", origin="app_owned", driver="remote",
                      purpose=purpose, remoteChild=dict(environmentId="peer", runId="remote",
                      launch=dict(prismRole="reviewer", lane="hard"))))
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME)
        local = self.local()
        self.assertEqual(local["claims"][0]["task"], "example/child#522")
        self.assertEqual(local["claims"][0]["project"], "example/child")
        dest = dict(local["turns"][0], run="remote", task="example/child#523", project="example/child")
        older = weekly.export(self.con, self.at+1, self.at+2, "rocky", "env")
        self.assertFalse(older["turns"])
        peer = dict(older, machine="bestia", environment_id="peer", turns=[dict(dest, at=self.at+1)], claims=[])
        self.assertIn("example/child#523", weekly.combine([older,peer], "task", [])["groups"])
        self.assertIn("reviewer", weekly.combine([older,peer], "role", [])["groups"])

    def test_missing_attempt_without_provider_id(self):
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME)
        self.native.execute(f"DELETE FROM {fixture.PREFIX}provider_turns WHERE provider_turn_id='turn-b'")
        self.native.execute(f"UPDATE {fixture.PREFIX}run_attempts SET provider_turn_id=NULL,"
                            "payload_json=json_set(payload_json,'$.providerTurnId',NULL,'$.startedAt',?,"
                            "'$.status','failed') WHERE attempt_id='attempt-b'", (fixture.TIME,))
        doc = self.local()
        total = weekly.combine([doc,doc], "task", [])["total"]
        self.assertEqual((total["expected_turns"],total["measured_share"],total["missing_turns"]), (2,.5,1))
        self.assertEqual(total["drivers"]["failed"], 1)
        self.assertIn(None, [t["provider_turn_id"] for t in doc["turns"]])
        self.assertFalse(weekly.export(self.con, self.at-1, self.at, "rocky", "env")["turns"])
        self.con.execute("UPDATE t3_purpose_runs SET never_ran='proven' WHERE run_id='b'")
        self.assertEqual(len(weekly.export(self.con, self.at, self.at+1, "rocky", "env")["turns"]), 1)

    def test_child_native_or_chromeria_once(self):
        from agent_observer.adapters.codex import import_codex_file
        segment = dict(version=1, id="segment", nativeSessionId="historic-codex",
                       nativeChildId="child", nativeOperationId="call", kind="start", purpose=fixture.PURPOSE,
                       source=dict(type="app_run", threadId="t", runId="a"),
                       boundary=dict(state="native_turns", nativeTurnIds=["first-turn","later-turn"]),
                       status="ended", usageFinality="unreconciled", noticeIds=[], wakeDispositions=[],
                       observedAt=fixture.TIME)
        fixture.NativePurposeTest._native_child(self, [segment])
        self.update("provider_turns", "provider_turn_id", "first-turn", startedAt=fixture.TIME)
        self.native.execute(f"DELETE FROM {fixture.PREFIX}provider_turns WHERE provider_turn_id='later-turn'")
        def observed():
            task = report.task_report(self.con, "example/project#7")
            self.assertFalse(task["complete"])
            return task["observed"]
        self.assertEqual(self.local()["turns"][0]["input_tokens"], 6)
        self.assertEqual(observed()["input_tokens"], 28)
        path = Path(self.tmp.name, "child.jsonl")
        path.write_text((Path(__file__).parent / "fixtures/codex-mini.jsonl").read_text()
                        .replace("sess-fixture-mini-01","child").replace("turn-mini-aaa","first-turn")
                        .replace("gpt-6-fixture","gpt-6-astra"))
        import_codex_file(self.con, str(path))
        doc = self.local()
        child, = doc["turns"]
        self.assertEqual((child["input_tokens"],child["output_tokens"]), (3000,350))
        self.assertGreater(child["usd"], 0)
        self.assertEqual(observed()["input_tokens"], 3022)
        self.assertAlmostEqual(observed()["observed_usd"], child["usd"])
        # A second turn on the same segment must not receive the first
        # turn's responses, even if it is the only turn inside the window.
        self.row("provider_turns", ["later-turn", "child-thread", "child-pt", None, "child-node"],
                 dict(id="later-turn", nodeId="child-node", providerThreadId="child-pt", runAttemptId=None,
                      startedAt=fixture.TIME, nativeInputs=[dict(version=1, kind="turn", nativeId="later-turn",
                      validation="codex_turn_started")], turnTokenUsage=dict(usageScope="main_agent",
                      usageStatus="partial", hasSubagents=False, inputTokens=7)))
        self.assertEqual(weekly.combine([self.local()], "task", [])["total"]["input_tokens"], 3007)
        self.assertEqual(observed()["input_tokens"], 3029)
        # Multiple candidates for the same input leave only segment evidence.
        self.con.execute("UPDATE t3_purpose_accounting SET data=json_set(data,'$.childInput','first-turn') "
                         "WHERE object_id='later-turn'")
        self.con.execute("UPDATE responses SET ts=?", (self.at,))
        doc = weekly.export(self.con, self.at, self.at+1, "rocky", "env")
        rep = weekly.combine([doc,doc], "task", [])
        for view in (rep, observed()):
            item, = view["unallocated_native"]
            self.assertEqual((item["input_tokens"],item["output_tokens"],item["responses"]), (3000,350,2))
        self.assertEqual(rep["total"]["input_tokens"], 13)
        self.assertEqual(rep["total"]["closure_reasons"]["segment_turn_boundary_unresolved"], 2)

    def test_exact_dispatch_fields_and_inverse_attempt(self):
        from agent_observer.adapters import t3
        self.assertEqual(t3._valid_link("github","o/r",1,"https://github.com/o/r/issues/1")[0], "github.com")
        self.update("provider_turns", "provider_turn_id", "turn-a", startedAt=fixture.TIME,
                    executedModel="gpt-6-astra")
        self.native.execute(f"UPDATE {fixture.PREFIX}run_attempts SET provider_turn_id=NULL,"
                            "payload_json=json_set(payload_json,'$.providerTurnId',NULL,'$.startedAt',?,"
                            "'$.requestedModel','requested','$.effort','high') WHERE attempt_id='attempt-a'",
                            (fixture.TIME,))
        self.row("subagents", ["sub", "t", "b", "app_owned", "codex", "t"],
                 dict(id="sub", threadId="t", runId="b", origin="app_owned", driver="codex",
                      childThreadId="t", requestedLane="medium", lane="easy", prismRole="worker"))
        turn, = self.local()["turns"]
        self.assertEqual((turn["model"], turn["requestedModel"], turn["effort"]), ("gpt-6-astra","requested","high"))
        self.assertEqual((turn["role"],turn["lane"],turn["requestedLane"]), ("worker","easy","medium"))
