"""One observation per Chromeria execution. Only numeric evidence and IDs travel."""
from __future__ import annotations

from collections import Counter, defaultdict
import json
import math

from . import analysis, db, outcome, pricing
from .adapters import antigravity_usage, claude, codex, grok, opencode
from .ingest import iso_ts

BY = ("task", "project", "role", "model", "harness", "machine")
SEMANTICS = {"antigravity": antigravity_usage.SEMANTICS, "codex": codex.SEMANTICS,
             "claude": claude.SEMANTICS, "grok": grok.SEMANTICS, "opencode": opencode.SEMANTICS}
BASIS = "Observed API list-price equivalent (USD), not a subscription invoice"
UNKNOWN = "unattributed"


def _counter(usage, harness, model):
    """TurnTokenUsage includes cache and reasoning. Reverse native normalization for pricing."""
    inp, out = usage.get("inputTokens"), usage.get("outputTokens")
    read = usage.get("cachedInputTokens")
    write = usage.get("cacheCreationTokens")
    if write is None and harness in ("codex", "grok", "antigravity"):
        write = 0
    reasoning = usage.get("reasoningTokens")
    if harness in ("claude", "antigravity", "opencode"):
        inp = inp - read - write if None not in (inp, read, write) else None
    elif write:
        inp = inp - write if inp is not None else None
    if harness == "opencode":
        out = out - reasoning if None not in (out, reasoning) else None
    return dict(model=model, semantics=SEMANTICS.get(harness), input_tokens=inp, output_tokens=out,
                cached_input_tokens=read, cache_write_input_tokens=write, reasoning_output_tokens=reasoning)


def observation(check, rows, harness, model, schedule, native=None):
    usage = check.get("provider_usage") or {}
    models = set(usage.get("models", []))
    if models:
        model = next(iter(models)) if len(models) == 1 else "mixed"
    status = check["status"]
    complete = usage.get("usageStatus") == "complete" and not usage.get("localCommand")
    if native is None:
        native = [outcome._normalized_counters(r) for r in rows]
    if status in ("reconciled", "native_only") or (not complete and any(
            c.get("inputTokens") is not None or c.get("outputTokens") is not None for c in native)):
        source = status if status in ("reconciled", "native_only") else "partial_native"
        counters = native
        models = {r["model"] for r in rows}
        model = next(iter(models)) if len(models) == 1 else "mixed"
    elif complete or usage.get("usageStatus") == "partial" and not usage.get("localCommand"):
        source = "chromeria" if complete else "partial_chromeria"
        counters = [usage]
        rows = [_counter(usage, harness, model)]
    else:
        source, rows, counters = "unknown", [], []
    measured = any(c.get(k) is not None for c in counters for k in ("inputTokens", "outputTokens"))
    costs = [pricing.price_response(r, schedule)[0] for r in rows] if measured else []
    cache = [(c["cachedInputTokens"], c["inputTokens"]) for c in counters
             if c.get("cachedInputTokens") is not None and c.get("inputTokens") is not None
             and c["cachedInputTokens"] <= c["inputTokens"]]
    reasons = []
    if status != "reconciled":
        reasons.append(status)
    if check.get("usage_closure") != "main_agent_only":
        reasons.append(check.get("usage_closure_reason") or "usage_closure_missing")
    if usage.get("hasSubagents") or usage.get("otherUsage"):
        reasons.append("additional_usage")
    return dict(source=source if measured else "unknown", model=model or UNKNOWN,
                usd=sum(c for c in costs if c is not None), unpriced=None in costs,
                input_tokens=sum(c.get("inputTokens") or 0 for c in counters),
                output_tokens=sum(c.get("outputTokens") or 0 for c in counters),
                cache_read=sum(r for r, _ in cache), cache_basis=sum(i for _, i in cache),
                reasons=reasons)


def summarize(turns):
    sources = Counter(t["source"] for t in turns)
    measured = len(turns) - sources["unknown"]
    gaps = Counter(reason for t in turns for reason in t["reasons"])
    sampled = gaps.pop("prompt_suggestion_sampled", 0)

    def total(field):
        return sum(t.get(field, 0) for t in turns)

    return dict(basis=BASIS, expected_turns=len(turns), measured_turns=measured,
                measured_share=measured / len(turns) if turns else None,
                missing_turns=sources["unknown"], unpriced_turns=total("unpriced"),
                sources=dict(sources), observed_usd=total("usd"),
                reconciled_usd=sum(t["usd"] for t in turns if t["source"] == "reconciled"),
                estimated_usd=sum(t["usd"] for t in turns if t["source"] != "reconciled"),
                input_tokens=total("input_tokens"), output_tokens=total("output_tokens"),
                cache_read_share=total("cache_read") / total("cache_basis") if total("cache_basis") else None,
                closure="open" if gaps or sampled else "closed" if turns else "unknown",
                closure_reasons=dict(gaps), prompt_suggestion_sampled=sampled)


def _segment(row):
    return row["run_id"], row["segment_id"], row["session_key"]


def _partition(rows, members, children, meta, window=None):
    """Match child evidence against the whole segment, before filtering by week."""
    candidates = defaultdict(set)
    for child in children:
        candidates[_segment(child)].add(child["provider_turn_id"])
    by_turn, unresolved = defaultdict(list), defaultdict(list)
    unplaced = 0
    for row in rows:
        member = members.get(row["response_id"])
        if not member:
            if window and row["ts"] is not None and window[0] <= row["ts"] < window[1]:
                unplaced += 1
            continue
        tid = member["provider_turn_id"]
        if not tid and member["segment_id"]:
            segment = _segment(member)
            ids = candidates[segment]
            if len(ids) > 1:
                ids = {i for i in ids if meta.get(("turn", i), {}).get("childInput") == member["native_input_id"]}
            if len(ids) == 1:
                tid, = ids
            else:
                unresolved[segment].append(dict(row))
        if tid:
            by_turn[tid].append(dict(row))
    return by_turn, unresolved, unplaced


def _unallocated(unresolved, schedule, window=None):
    # These responses may overlap the selected turn counters. Show the
    # alternative evidence once, separately from the additive subtotal.
    result = []
    for (run, segment, _), rows in unresolved.items():
        if window:
            rows = [r for r in rows if r["ts"] is not None and window[0] <= r["ts"] < window[1]]
        if rows:
            obs = observation({"status": "segment_turn_boundary_unresolved"}, rows, None, None, schedule)
            result.append(dict(run=run, segment=segment, responses=len(rows), **obs))
    return result


def _schedule(con, counters, meta):
    models = defaultdict(set)
    for tid, usage in counters:
        data = meta.get(("turn", tid), {})
        sem = SEMANTICS.get(data.get("harness"))
        if sem:
            for model in (usage or {}).get("models") or [data.get("model")]:
                if model:
                    models[model].add(sem)
    return pricing.default_schedule(con, extra_semantics=models)


def task_observed(con, native, attributed, schedule):
    children = {t["provider_turn_id"]: t for segment in native["segments"]
                for t in segment["provider_turns"]}
    checks = {c["provider_turn_id"]: c for c in native["turn_checks"]}
    meta = {}
    if db._has_table(con, "t3_purpose_accounting"):
        meta = {("turn", k): json.loads(v or "{}") for k, v in con.execute(
            "SELECT object_id,data FROM t3_purpose_accounting WHERE kind='turn' "
            "AND object_id IN (SELECT value FROM json_each(?))",
            (json.dumps(list(checks.keys() | children.keys())),))}
    by_turn, unresolved, _ = _partition(attributed, native["membership"], children.values(), meta)
    for tid, child in children.items():
        check = outcome.turn_evidence(con, dict(child, attempt_id=None), by_turn[tid], set())
        if _segment(child) in unresolved:
            check["status"] = "segment_turn_boundary_unresolved"
        checks[tid] = check
    if schedule is None:
        schedule = _schedule(con, ((tid, c["provider_usage"]) for tid, c in checks.items()), meta)
    turns = []
    for tid, check in checks.items():
        data = meta.get(("turn", tid), {})
        turns.append(observation(check, by_turn[tid], data.get("harness"), data.get("model"), schedule))
    missing = native["coverage_gap_counts"].get("expected_provider_turn_missing", {})
    count = missing.get("count", 0)
    count += sum(len(a["unsupported_turns"]) for r in native["runs"] for a in r["attempts"])
    turns.extend(observation({"status": "expected_provider_turn_missing"}, [], None, None, schedule)
                 for _ in range(count))
    return dict(summarize(turns), unallocated_native=_unallocated(unresolved, schedule)), schedule


def _members(con, keys):
    # Keep out-of-window ownership claims in contention. Never allocate a whole
    # session to the one task that happened to run this week.
    owners = defaultdict(dict)
    for key, run, task in con.execute("SELECT session_key,run_id,task_id FROM t3_purpose_sessions "
                                      "JOIN t3_purpose_runs USING(run_id)"):
        if key in keys:
            owners[key][run] = task
    members = {}
    lists = outcome.lists_responses(con)
    for key, runs in owners.items():
        session = outcome.session_evidence(con, key, runs, lists)
        candidates = outcome.candidate_responses(session, runs)
        for task in set(runs.values()):
            outcome._session_ownership(session, key, task, runs, False, outcome.Ownership(), members, candidates[task])
    return members


def _inventory(con):
    for row in con.execute("SELECT * FROM t3_purpose_turns"):
        yield dict(row)
    for row in con.execute("SELECT * FROM t3_purpose_child_turns"):
        yield dict(row, attempt_id=None)
    for row in con.execute("SELECT * FROM t3_purpose_unsupported_turns"):
        yield dict(row, session_key=None, usage_json=None)
    # A provider turn can point back to an attempt with no forward pointer.
    for row in con.execute("SELECT * FROM t3_purpose_attempts WHERE attempt_id NOT IN "
                           "(SELECT attempt_id FROM t3_purpose_turns UNION ALL "
                           "SELECT attempt_id FROM t3_purpose_unsupported_turns)"):
        yield dict(row, usage_json=None, missing=True)


def _drivers(events, session, rows):
    turns = {r["turn_id"] for r in rows if r["turn_id"]}
    if not turns:
        return {}
    events = [e for turn in turns for e in events.get(turn, ())]
    events.sort(key=lambda e: (e["ts"], e["ordinal_num"] or 0, e["id"]))
    if not session:
        return {}
    incidents = analysis._repeated_reads(session, events) + analysis._repeated_commands(session, events)
    return dict(Counter(i["detector"] for i in incidents), compactions=len(analysis._boundaries(events)))


def export(con, start, end, machine, environment, schedule=None):
    if not db._has_table(con, "t3_purpose_accounting"):
        raise ValueError("weekly needs a current Chromeria projection, run sync --harness t3 --full")
    meta = {(kind, key): json.loads(data or "{}") for kind, key, data in con.execute(
        "SELECT kind,object_id,data FROM t3_purpose_accounting")}
    runs = {r["run_id"]: dict(r) for r in con.execute("SELECT * FROM t3_purpose_runs")}
    selected, undated = {}, 0
    for t in _inventory(con):
        run, tid = t["run_id"], t["provider_turn_id"]
        if run not in runs or runs[run]["never_ran"] == "proven":
            continue
        data = meta.get(("turn", tid), {})
        attempt = meta.get(("attempt", t["attempt_id"]), {})
        ts = iso_ts(data.get("startedAt") or attempt.get("startedAt") or data.get("completedAt"))
        if ts is None:
            undated += 1
        elif start <= ts < end:
            selected[tid or (t["attempt_id"],)] = (t, ts)
    keys = {t["session_key"] for t, _ in selected.values() if t["session_key"]}
    members = _members(con, keys)
    sessions = {r["session_key"]: r for r in con.execute(
        "SELECT * FROM sessions WHERE session_key IN (SELECT value FROM json_each(?))",
        (json.dumps(sorted(keys)),))}
    events = defaultdict(lambda: defaultdict(list))
    for e in con.execute("SELECT session_key,id,family,turn_id,ts,ordinal_num,name,target,status,detail_json "
                         "FROM events WHERE session_key IN (SELECT value FROM json_each(?)) AND ts>=? AND ts<? "
                         "AND family IN ('read','file_change','compaction','tool_result')",
                         (json.dumps(sorted(keys)), start, end)):
        events[e["session_key"]][e["turn_id"]].append(e)
    responses = con.execute("SELECT * FROM responses WHERE is_overlap=0 AND session_key IN "
                            "(SELECT value FROM json_each(?))", (json.dumps(sorted(keys)),))
    rows, unresolved, unplaced = _partition(
        responses, members, con.execute("SELECT * FROM t3_purpose_child_turns"), meta, (start, end))
    finalized = set()
    if db._has_table(con, "claude_response_finality"):
        finalized = {r[0] for r in con.execute("SELECT response_id FROM claude_response_finality")}
    children, claims = {}, []
    for (kind, key), data in meta.items():
        if kind != "child":
            continue
        if data.get("environment"):
            # A destination can start long after the origin's last turn.
            claims.append(data)
        elif data.get("childThread"):
            children[data["childThread"]] = data
    if schedule is None:
        schedule = _schedule(con, ((tid, json.loads(t["usage_json"] or "{}"))
                                   for tid, (t, _) in selected.items()), meta)
    unallocated = _unallocated(unresolved, schedule, (start, end))
    unplaced += sum(g["responses"] for g in unallocated)
    turns = []
    for tid, (t, ts) in selected.items():
        run, aid = t["run_id"], t["attempt_id"]
        r = runs[run]
        thread = r["thread_id"]
        data = {**meta.get(("thread", thread), {}), **children.get(thread, {}),
                **meta.get(("run", run), {}), **meta.get(("attempt", aid), {}), **meta.get(("turn", tid), {})}
        provenance = json.loads(r["provenance_json"] or "{}")
        counters = {r["response_id"]: outcome._normalized_counters(r) for r in rows[tid]}
        check = outcome.turn_evidence(con, t, rows[tid], finalized, counters)
        if t.get("segment_id") and _segment(t) in unresolved:
            check["status"] = "segment_turn_boundary_unresolved"
        if t.get("missing"):
            check["status"] = "expected_provider_turn_missing"
        harness = data.get("harness", t.get("driver", UNKNOWN))
        obs = observation(check, rows[tid], harness, data.get("model"), schedule, list(counters.values()))
        context = json.loads(t.get("context_usage_json") or "{}")
        turns.append(dict(obs, provider_turn_id=t["provider_turn_id"], at=ts, task=r["task_id"] or UNKNOWN,
                          project=r["repository"] or UNKNOWN, harness=harness, run=run, attempt=aid,
                          status=meta.get(("attempt", aid), {}).get("status") or t["status"],
                          thread=thread, context=context.get("usedTokens"),
                          launchId=provenance.get("launchId") or data.get("launchId"),
                          role=data.get("prismRole", UNKNOWN),
                          drivers=_drivers(events[t["session_key"]], sessions.get(t["session_key"]), rows[tid]),
                          **{k: data.get(k) for k in ("lane", "requestedLane", "requestedModel", "effort",
                                                       "runGroupId", "parentRunId", "attemptReason", "retryOfRunId")}))
    return dict(version=1, machine=machine, environment_id=environment, since=start, until=end, basis=BASIS,
                turns=turns, claims=claims, unallocated_native=unallocated,
                unplaced_responses=unplaced, undated_turns=undated)


def _group(turns):
    attempts, reviews, rounds = {}, set(), set()
    drivers = Counter()
    contexts = {}
    for t in sorted(turns, key=lambda x: x["at"]):
        run = (t["environment_id"], t["run"])
        attempt = (*run, t["attempt"] or t["provider_turn_id"])
        attempts[attempt] = t
        if t["role"] == "reviewer":
            reviews.add(run)
            rounds.add(t["runGroupId"] or run)
        drivers.update(t["drivers"])
        if t["context"] is not None:
            thread = (t["environment_id"], t["thread"], t["task"])
            if thread in contexts:
                drivers["context_growth_tokens"] += max(0, t["context"] - contexts[thread])
            contexts[thread] = t["context"]
    seen = set()
    for attempt, t in attempts.items():
        run = attempt[:2]
        reason = (t["attemptReason"] or "").lower()
        if t["retryOfRunId"] or (not reason and run in seen) or "retry" in reason or "recover" in reason:
            drivers["retries"] += 1
        seen.add(run)
        if t["status"] in ("failed", "cancelled", "superseded", "interrupted"):
            drivers[t["status"]] += 1
    return dict(summarize(turns), attempts=len(attempts), review_rounds=len(rounds),
                review_members=len(reviews), drivers=dict(drivers))


def combine(documents, by, hosts):
    first = documents[0]
    start, end = first["since"], first["until"]
    claims, docs, executions = {}, {}, {}
    for doc in documents:
        if not isinstance(doc, dict) or doc["version"] != 1 or (doc["since"], doc["until"]) != (start, end):
            raise ValueError("weekly summaries must use version 1 and the same --since and --until")
        env = doc["environment_id"]
        if not isinstance(env, str) or not env or not isinstance(doc["machine"], str) or not doc["machine"]:
            raise ValueError("missing weekly host identity")
        if docs.setdefault(env, doc) != doc:
            raise ValueError("conflicting summaries for the same environment")
        for claim in doc["claims"]:
            if not isinstance(claim, dict) or not claim.get("environment"):
                raise ValueError("invalid remote claim")
            for field in ("childRun", "launchId"):
                if claim.get(field):
                    link = claim["environment"], field, claim[field]
                    if claims.setdefault(link, claim) != claim:
                        raise ValueError("conflicting remote launch claims")
        for t in doc["turns"]:
            if (not isinstance(t, dict) or not isinstance(t.get("drivers"), dict)
                    or not isinstance(t.get("reasons"), list)
                    or t.get("source") not in {"unknown", "chromeria", "reconciled", "native_only",
                                                "partial_native", "partial_chromeria"}):
                raise ValueError("invalid turn observation")
            tid = t["provider_turn_id"]
            unresolved = (tid is None and t["source"] == "unknown"
                          and "expected_provider_turn_missing" in t["reasons"])
            identity = t["attempt"] if unresolved else tid
            if (not isinstance(identity, str) or not identity
                    or not math.isfinite(t["usd"]) or t["usd"] < 0
                    or any(type(n) is not int or n < 0 for n in
                           (t["input_tokens"], t["output_tokens"], t["cache_read"],
                            t["cache_basis"], *t["drivers"].values()))):
                raise ValueError("invalid turn identity or counters")
            if not start <= t["at"] < end:
                raise ValueError("turn outside summary window")
            key = env, (identity,) if unresolved else identity
            row = dict(t, machine=doc["machine"], environment_id=env)
            if executions.setdefault(key, row) != row:
                raise ValueError("conflicting provider turn")
    groups = defaultdict(list)
    joined = set()
    for (env, _), t in executions.items():
        claim = claims.get((env, "childRun", t["run"])) or claims.get((env, "launchId", t["launchId"]))
        if claim:
            joined.add((env, t["run"]))
            if t["task"] == UNKNOWN and claim.get("task"):
                t["task"] = claim["task"]
                t["project"] = claim.get("project") or UNKNOWN
            if t["role"] == UNKNOWN:
                t["role"] = claim.get("prismRole", UNKNOWN)
            for k in ("lane", "requestedLane", "requestedModel", "effort", "runGroupId", "parentRunId"):
                t[k] = t.get(k) or claim.get(k)
        groups[t[by]].append(t)
    included = {d["machine"] for d in docs.values()}
    return dict(since=start, until=end, by=by, expected_hosts=sorted(set(hosts)),
                included_hosts=sorted(included), missing_hosts=sorted(set(hosts)-included),
                missing_environments=sorted({key[0] for key in claims} - docs.keys()),
                joined_remote_runs=len(joined),
                unallocated_native=[dict(item, environment_id=env) for env, doc in docs.items()
                                    for item in doc.get("unallocated_native", [])],
                unplaced_responses=sum(d["unplaced_responses"] for d in docs.values()),
                undated_turns=sum(d["undated_turns"] for d in docs.values()),
                total=_group(executions.values()), groups={k: _group(v) for k, v in groups.items()})


def line(row):
    return (f"{BASIS} {row['observed_usd']:.6f} "
            f"(reconciled {row['reconciled_usd']:.6f}, estimated {row['estimated_usd']:.6f}), "
            f"measured {row['measured_turns']}/{row['expected_turns']} turns, "
            f"missing {row['missing_turns']}, unpriced {row['unpriced_turns']}, "
            f"input/output {row['input_tokens']}/{row['output_tokens']}, "
            f"closure {row['closure']} {row['closure_reasons']}, "
            f"prompt_suggestion_sampled {row['prompt_suggestion_sampled']}")


def render(rep):
    lines = [line(rep["total"]),
             f"Hosts expected {rep['expected_hosts']}, included {rep['included_hosts']}, "
             f"missing {rep['missing_hosts']}, missing environments {rep['missing_environments']}",
             f"Unplaced responses {rep['unplaced_responses']}, undated turns excluded {rep['undated_turns']}"]
    for item in rep["unallocated_native"]:
        lines.append(f"Unallocated child usage excluded from subtotal: {item['responses']} responses, "
                     f"input/output {item['input_tokens']}/{item['output_tokens']}, USD {item['usd']:.6f}")
    for key, row in sorted(rep["groups"].items(), key=lambda pair: -pair[1]["observed_usd"]):
        lines.append(f"{key}  {line(row)}  sources {row['sources']}  cache read share {row['cache_read_share']} "
                     f"reviews {row['review_rounds']} rounds / {row['review_members']} members {row['drivers']}")
    return "\n".join(lines)
