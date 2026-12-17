"""Deterministic detectors and comparisons over the ledger.

Every detector returns incidents with the session, project, time and the
event references a person needs to check them. A detected repetition is a
candidate, not proof of waste: file changes, compactions and proof
obligations can make a repeat legitimate, and the evidence travels with the
incident so the reader can tell. Heuristic detectors say so in their label.
No model calls; the same ledger gives the same answer.
"""

from __future__ import annotations

import json
import re
import sqlite3
import statistics
from collections import defaultdict

from . import codex_order
from .adapters import codex, opencode

TEST_COMMAND_RE = re.compile(
    r"(?:\b(?:pytest|unittest|jest|vitest|mocha|phpunit|rspec|ctest"
    r"|(?:npm|pnpm) (?:run )?test"
    r"|(?:yarn|go|cargo|make|bun|deno|mvn|gradle) test)\b|scripts/test\.py)")
TEST_PATH_RE = re.compile(
    r"(^|/)(tests?|__tests__|spec|specs)/|(^|/)test_[^/]*\.py$|_test\.(py|go|rb|exs?)$"
    r"|\.(test|spec)\.[jt]sx?$|Test\.java$|Tests?\.cs$")
PERMISSION_RE = re.compile(
    r"\b(should i|shall i|do you want me to|want me to|would you like me to|can i|may i"
    r"|let me know if you(?:'d| would) like|should we|do you want to proceed|proceed\?)\b[^?]*\?\s*$",
    re.I | re.S)
CORRECTION_RE = re.compile(
    r"^\s*(no\b|nope\b|stop\b|wrong\b|that'?s not\b|not what i\b|don'?t\b|why did you\b"
    r"|you didn'?t\b|bro\b|bruh\b|wtf\b|i said\b|again\?|this is wrong\b)", re.I)
LARGE_OUTPUT_BYTES = 50_000
AGENTSMD_PATH = "/agentsmd/"

DETECTORS = ("repeated_read", "repeated_skill_load", "repeated_command",
             "repeated_failure", "test_edit_after_failure", "permission_seeking",
             "human_correction", "large_tool_output")
HEURISTIC = {"permission_seeking", "human_correction"}


def _detail(row) -> dict:
    try:
        return json.loads(row["detail_json"]) if row["detail_json"] else {}
    except ValueError:
        return {}


def _changed_paths(event) -> set:
    """Every path a file_change event touches.

    Native Codex FileChange records carry several paths in
    detail["paths"]; older records carry only target. Both participate,
    so later reads of any changed path are explainable and every changed
    path counts in test-edit classification.
    """
    paths = set()
    if event["target"]:
        paths.add(event["target"])
    detail = _detail(event)
    sub = detail.get("paths")
    if isinstance(sub, dict):
        for path in sub.keys():
            if path:
                paths.add(str(path))
    elif isinstance(sub, (list, tuple)):
        for path in sub:
            if path:
                paths.add(str(path))
    return paths


def _failed(row) -> bool:
    status = row["status"]
    if status == "pending":
        return False
    if status in ("error", "failed", "failure"):
        return True
    dj = row["detail_json"]
    if not dj or "exit" not in dj:
        return False
    detail = _detail(row)
    for key in ("exit_code", "exitCode"):
        code = detail.get(key)
        if isinstance(code, int) and code != 0:
            return True
    return False


def _passed(row) -> bool:
    if _failed(row):
        return False
    return row["status"] in ("ok", "completed", "success", None)


def _session_filter(since=None, until=None, project=None, harness=None,
                    agentsmd_version=None, session=None, include_subagents=False):
    where = ["1=1"] if include_subagents else ["(s.role IS NULL OR s.role != 'subagent')"]
    args: list = []
    if session:
        where.append("s.session_key = ?")
        args.append(session)
    if since is not None:
        where.append("(s.ended_at >= ? OR (s.ended_at IS NULL AND COALESCE(s.started_at, 0) >= ?))")
        args.extend((since, since))
    if until is not None:
        where.append("(s.started_at < ? OR (s.started_at IS NULL AND COALESCE(s.ended_at, 0) < ?))")
        args.extend((until, until))
    if project:
        where.append("s.project_dir LIKE ?")
        args.append(f"%{project}%")
    if harness:
        where.append("s.harness = ?")
        args.append(harness)
    if agentsmd_version:
        where.append("s.agentsmd_version = ?")
        args.append(agentsmd_version)
    return " AND ".join(where), args


def sessions_in_scope(con, **filters) -> list:
    where, args = _session_filter(**filters)
    return con.execute(f"SELECT s.* FROM sessions s WHERE {where}", args).fetchall()


def _events(con, session_key: str) -> list:
    return con.execute(
        "SELECT id, family, native_id, turn_id, ts, ordinal_num, name, target,"
        " status, size_bytes, truncated, detail_json"
        " FROM events WHERE session_key=? AND family != 'tool_call'"
        " ORDER BY COALESCE(ts, 0), ordinal_num, id",
        (session_key,)).fetchall()


def _batch_events(con, session_keys: list[str]) -> dict[str, list]:
    by_session: dict[str, list] = defaultdict(list)
    if not session_keys:
        return by_session
    for i in range(0, len(session_keys), 1000):
        chunk = session_keys[i:i + 1000]
        for row in con.execute(
                "SELECT session_key, id, family, native_id, turn_id, ts, ordinal_num,"
                " name, target, status, size_bytes, truncated, detail_json"
                " FROM events"
                " WHERE session_key IN (SELECT value FROM json_each(?))"
                " AND family != 'tool_call'"
                " ORDER BY session_key, COALESCE(ts, 0), ordinal_num, id",
                (json.dumps(chunk),)):
            by_session[row["session_key"]].append(row)
    return by_session


def _at(event) -> int:
    """Position in a supported sequence, else the stored timestamp."""
    try:
        if "seq" in event.keys():
            return event["seq"]
    except AttributeError:
        pass
    return event["ts"] or 0


def _detector_groups(con, session_key: str, events, harness: str | None = None,
                     *, codex_cache: dict | None = None) -> list:
    """One group when the requested events have one agreed order.

    Without occurrences, the timestamp order stands. When no source covers
    the set, each source is its own group and the groups are not merged.
    """
    if not events or (harness is not None and harness != "codex") or not session_key.startswith("codex:"):
        return [events]
    wanted = {("event", str(event["id"])) for event in events}
    state, order, sequences = codex_order.resolve(con, session_key, wanted, groups_cache=codex_cache)
    if state == "absent":
        return [events]
    by_id = {event["id"]: event for event in events}

    def materialize(groups) -> list:
        out = []
        for place, group in enumerate(groups):
            members = []
            for kind, key in group:
                if kind != "event":
                    continue
                try:
                    event_id = int(key)
                except (TypeError, ValueError):
                    continue
                event = by_id.get(event_id)
                if event is None:
                    continue
                copied = dict(event)
                copied["seq"] = place
                members.append(copied)
            members.sort(key=lambda event: event["id"])
            out.extend(members)
        return out

    if state == "known":
        return [materialize(order)]
    groups = [materialize(sequence) for sequence in sequences]
    seen = {event["id"] for group in groups for event in group}
    rest = [event for event in events if event["id"] not in seen]
    if rest:
        groups.append(rest)
    return [group for group in groups if group]


def _once_per_evidence(incidents: list) -> list:
    """One incident per native evidence, across source projections.

    Separate projections stay separate while they are built. The same
    event ids are one piece of native work in either order. When the
    projections disagree on that order, the direction stays unknown.
    """
    seen = {}
    out = []
    for incident in incidents:
        refs = incident.get("event_refs") or ()
        key = (incident["detector"], frozenset(refs))
        prior = seen.get(key)
        if prior is None:
            seen[key] = incident
            out.append(incident)
            continue
        if tuple(prior.get("event_refs") or ()) != tuple(refs):
            prior["event_refs"] = sorted(refs)
            prior["direction"] = "unknown"
    return out


def _incident(session, detector, ts, summary, refs, extra=None) -> dict:
    return {"detector": detector, "heuristic": detector in HEURISTIC,
            "session": session["session_key"], "harness": session["harness"],
            "project": session["project_dir"], "agentsmd_version": session["agentsmd_version"],
            "ts": ts, "summary": summary, "event_refs": refs, **(extra or {})}


def detect_session(con, session, *, events=None, user_msgs=None,
                   codex_cache: dict | None = None) -> list:
    """All incidents for one session, in time order."""
    if events is None:
        events = _events(con, session["session_key"])
    incidents: list = []
    for group in _detector_groups(con, session["session_key"], events, session["harness"],
                                  codex_cache=codex_cache):
        incidents += _repeated_reads(session, group)
        incidents += _repeated_skills(session, group)
        incidents += _repeated_commands(session, group)
        incidents += _test_edits_after_failure(session, group)
    incidents = _once_per_evidence(incidents)
    incidents += _permission_seeking(session, events)
    incidents += _human_corrections(con, session, events, user_msgs=user_msgs)
    incidents += _large_outputs(session, events)
    return sorted(incidents, key=lambda i: (i["ts"] or 0))


def _boundaries(events) -> list:
    return [_at(e) for e in events if e["family"] == "compaction"]


def _edited(prev, marker, current) -> bool:
    """An edit separates two reads only from a strictly earlier group."""
    try:
        if "seq" in prev.keys() and "seq" in current.keys():
            return prev["seq"] < marker < current["seq"]
    except AttributeError:
        pass
    return marker > (prev["ts"] or 0)


def _splits(prev, marker, current) -> bool:
    """Whether marker sits strictly between two events.

    Rows that share a sequence position were emitted from one native
    record. That group is not a boundary in either direction. Timestamp
    order, where no sequence position exists, keeps its previous rule.
    """
    try:
        if "seq" in prev.keys() and "seq" in current.keys():
            return prev["seq"] < marker < current["seq"]
    except AttributeError:
        pass
    return (prev["ts"] or 0) < marker <= (current["ts"] or 0)


def _repeated_reads(session, events) -> list:
    """Same target and range read again with no edit to it and no compaction
    in between. Different ranges, an intervening change or a compaction make
    the reread explainable, so they break the run."""
    out = []
    last: dict = {}
    changed_since: dict = {}
    compactions = _boundaries(events)
    for e in events:
        if e["family"] == "file_change":
            for path in _changed_paths(e):
                changed_since[path] = _at(e)
            continue
        if e["family"] != "read" or not e["target"]:
            continue
        detail = _detail(e)
        key = (e["target"], detail.get("start_line"), detail.get("num_lines"),
               detail.get("cmd"))
        prev = last.get(key)
        if prev is not None:
            edited = _edited(prev, changed_since.get(e["target"], -1), e)
            compacted = any(_splits(prev, c, e) for c in compactions)
            if not edited and not compacted:
                out.append(_incident(session, "repeated_read", e["ts"],
                                     f"re-read {e['target']}",
                                     [prev["id"], e["id"]], {"target": e["target"]}))
        last[key] = e
    return out


def _skill_path_of(event) -> str | None:
    """Installed skill file path for a skill event, from detail only.

    Targets hold only validated skill identifiers, never paths, so the
    reset logic reads the path from detail skill_path where adapters
    retain it. Missing, mistyped or marker-bearing detail yields None.
    """
    detail = _detail(event)
    path = detail.get("skill_path")
    if isinstance(path, str) and path:
        return path
    return None


def _skill_key_touched(key, path: str) -> bool:
    """Whether a file change to path resets one skill's seen state.

    key is (family, name, skill_path). A change resets the skill when it
    touches the skill's loaded file (exact or suffix match either way,
    since adapters store relative and absolute spellings) or a file
    under the skill's installed directory.
    """
    family, name, skill_path = key
    changed = (path or "").lower().replace("\\", "/")
    if not changed:
        return False
    if skill_path:
        loaded = str(skill_path).lower().replace("\\", "/")
        if changed == loaded or changed.endswith("/" + loaded) \
                or loaded.endswith("/" + changed):
            return True
    if name:
        skill = str(name).lower()
        if f"skills/{skill}/" in changed or changed.endswith(f"skills/{skill}") \
                or changed.endswith(f"/{skill}/SKILL.md".lower()) \
                or changed == f"{skill}/SKILL.md".lower():
            return True
        if family == "skill_invoke" and (changed == skill
                                         or changed.endswith("/" + skill)):
            return True
    return False


def _repeated_skills(session, events) -> list:
    """A skill loaded again with no edit to its files and no compaction
    in between. Editing the skill's file resets that skill's seen state,
    so a reload after the edit is a counterexample, not a candidate."""
    out = []
    seen: dict = {}
    held: dict = {}
    compactions = _boundaries(events)
    for e in events:
        if e["family"] == "file_change":
            # A change co-recorded with this load is not before it. Hold
            # sequence-position changes until a later group.
            if "seq" in e.keys():
                for path in _changed_paths(e):
                    held.setdefault(e["seq"], []).append(path)
            else:
                for path in _changed_paths(e):
                    for key in [k for k in seen if _skill_key_touched(k, path)]:
                        del seen[key]
            continue
        if "seq" in e.keys():
            for at in [at for at in held if at < e["seq"]]:
                for path in held.pop(at):
                    for key in [k for k in seen if _skill_key_touched(k, path)]:
                        del seen[key]
        if e["family"] not in ("skill_read", "skill_invoke"):
            continue
        if e["family"] == "skill_read" and e["status"] not in ("ok", "success", "completed"):
            continue
        name = (e["name"] or e["target"] or "").lower()
        if e["family"] == "skill_read":
            name = (_detail(e).get("skill") or name).lower()
        skill_path = _skill_path_of(e) if e["family"] == "skill_read" else None
        if e["family"] == "skill_invoke":
            # skill_invoke detail holds the installed SKILL.md path when
            # the native invocation supplied a directory.
            detail_path = _detail(e).get("skill_path")
            if isinstance(detail_path, str) and detail_path:
                skill_path = detail_path
        key = (e["family"], name, skill_path)
        prev = seen.get(key)
        if prev is not None and not any(_splits(prev, c, e) for c in compactions):
            out.append(_incident(session, "repeated_skill_load", e["ts"],
                                 f"loaded {name} again ({e['family']})",
                                 [prev["id"], e["id"]], {"skill": name}))
        seen[key] = e
    return out


_SHELL_NAMES = frozenset(("bash", "exec", "shell", "run_terminal_cmd", "run_command"))


def _command(e) -> str | None:
    if e["family"] != "tool_result":
        return None
    target = e["target"]
    if not target:
        return None
    name = e["name"]
    if name and name.lower() in _SHELL_NAMES:
        return " ".join(target.split())
    return None


def _repeated_commands(session, events) -> list:
    out = []
    runs: dict = defaultdict(list)
    for e in events:
        cmd = _command(e)
        if cmd:
            runs[cmd].append(e)
    for cmd, rows in runs.items():
        if len(rows) >= 3:
            out.append(_incident(session, "repeated_command", rows[-1]["ts"],
                                 f"ran {len(rows)} times: {cmd[:120]}",
                                 [r["id"] for r in rows], {"command": cmd, "count": len(rows)}))
        streak = []
        for r in rows:
            if _failed(r):
                streak.append(r)
                if len(streak) == 2:
                    out.append(_incident(session, "repeated_failure", r["ts"],
                                         f"failed again: {cmd[:120]}",
                                         [s["id"] for s in streak], {"command": cmd}))
            else:
                streak = []
    return out


def _test_edits_after_failure(session, events) -> list:
    """A failing test run, then edits to test files, then a passing run.

    This is the pattern the user named: a test updated to the new output
    instead of asking what it protects. It is a candidate: the edit may be a
    legitimate rewrite, which the event references let a person check."""
    out = []
    failing = None
    test_edits: list = []
    code_edits: list = []
    test_files: set = set()
    code_files: set = set()
    for e in events:
        if e["family"] == "tool_result":
            target = e["target"]
            if (target and ("test" in target or "jest" in target or "mocha" in target
                            or "rspec" in target or "phpunit" in target)
                    and e["name"] and e["name"].lower() in _SHELL_NAMES):
                cmd = " ".join(target.split())
                if ((" test" in cmd or "pytest" in cmd or "unittest" in cmd
                     or "scripts/test.py" in cmd or "vitest" in cmd or "ctest" in cmd
                     or "jest" in cmd or "mocha" in cmd or "rspec" in cmd or "phpunit" in cmd)
                        and TEST_COMMAND_RE.search(cmd)):
                    if _failed(e):
                        if failing is None:
                            failing = e
                            test_edits, code_edits = [], []
                            test_files, code_files = set(), set()
                    elif failing is not None:
                        if test_edits:
                            out.append(_incident(
                                session, "test_edit_after_failure", e["ts"],
                                f"test files edited after a failing run: "
                                f"{', '.join(sorted(test_files))[:200]}",
                                [failing["id"]] + [t["id"] for t in test_edits] + [e["id"]],
                                {"test_files": sorted(test_files),
                                 "code_files": sorted(code_files),
                                 "only_tests_changed": not code_edits,
                                 "command": cmd}))
                        failing = None
                        test_edits, code_edits = [], []
                        test_files, code_files = set(), set()
                    continue
        if failing is not None and e["family"] == "file_change":
            paths = _changed_paths(e)
            touched_tests = sorted(p for p in paths if TEST_PATH_RE.search(p))
            touched_code = sorted(p for p in paths if not TEST_PATH_RE.search(p))
            if touched_tests:
                test_edits.append(e)
                test_files.update(touched_tests)
            if touched_code:
                code_edits.append(e)
                code_files.update(touched_code)
    return out


def _permission_seeking(session, events) -> list:
    out = []
    for e in events:
        if e["family"] != "assistant_message":
            continue
        excerpt = str(_detail(e).get("excerpt") or "").strip()
        tail = excerpt[-300:]
        if tail.endswith("?") and PERMISSION_RE.search(tail):
            out.append(_incident(session, "permission_seeking", e["ts"],
                                 f"asked: {tail[-160:]}", [e["id"]]))
    return out


def _human_corrections(con, session, events, *, user_msgs=None) -> list:
    out = []
    if user_msgs is None:
        user_msgs = con.execute(
            "SELECT native_id, ts, kind, text_excerpt FROM user_messages"
            " WHERE session_key=? AND kind IN ('genuine', 'interrupt') ORDER BY ts",
            (session["session_key"],))
    for row in user_msgs:
        if row["kind"] == "interrupt":
            out.append(_incident(session, "human_correction", row["ts"],
                                 "interrupted the agent", [row["native_id"]],
                                 {"signal": "interrupt"}))
        elif CORRECTION_RE.search(row["text_excerpt"] or ""):
            out.append(_incident(session, "human_correction", row["ts"],
                                 f"said: {(row['text_excerpt'] or '')[:120]}",
                                 [row["native_id"]], {"signal": "correction wording"}))
    harness = session["harness"]
    for e in events:
        family = e["family"]
        if family == "lifecycle":
            # An aborted turn is an interrupt by construction (the adapter keeps
            # no abort reason text under privacy rule 6); a denied permission is
            # a denial by status.
            if e["name"] == "turn_aborted" and e["status"] == "cancelled":
                out.append(_incident(session, "human_correction", e["ts"],
                                     "interrupted the agent", [e["id"]], {"signal": "interrupt"}))
        elif family == "permission" and e["status"] in ("denied", "deny"):
            # Claude names who denied: only `user-rejected` is a person. A
            # permission rule or auto mode is policy, `interrupted` is already
            # counted from the interrupt, and an unknown kind stays uncounted.
            # Other harnesses record no kind and keep counting every denial.
            denial = _detail(e).get("denial")
            if denial == "user-rejected" or (denial is None and harness != "claude"):
                out.append(_incident(session, "human_correction", e["ts"],
                                     f"denied {e['name']}", [e["id"]], {"signal": "denial"}))
    return out


def _large_outputs(session, events) -> list:
    return [_incident(session, "large_tool_output", e["ts"],
                      f"{e['name']} returned {e['size_bytes']} bytes", [e["id"]],
                      {"bytes": e["size_bytes"], "truncated": bool(e["truncated"])})
            for e in events
            if e["family"] == "tool_result" and ((e["size_bytes"] or 0) >= LARGE_OUTPUT_BYTES
                                                 or e["truncated"])]


def _context_input(response):
    """Input represented by one usage record under its counter semantics."""
    semantics = (response["semantics"] or "").partition(";")[0].partition(":")[2]
    meaning = semantics.partition(",")[0]
    tokens = response["input_tokens"]
    read = response["cached_input_tokens"]
    write = response["cache_write_input_tokens"]
    if meaning == "input_includes_cached":
        return tokens
    if meaning == "input_excludes_cache" and None not in (tokens, read, write):
        return tokens + read + write
    return None


def _sort_usage_timeline(con, session, timeline, *, codex_cache: dict | None = None):
    if session["harness"] == "codex" and timeline:
        by_identity = {
            ("response", point["response_id"]) if point["kind"] == "input"
            else ("event", str(point["event_id"])): point for point in timeline}
        state, order, _ = codex_order.resolve(
            con, session["session_key"], set(by_identity), groups_cache=codex_cache)
        if state == "known":
            timeline[:] = [by_identity[ident] for group in order for ident in sorted(group)]
            return "native"
        if state == "absent" and len({p["source_id"] for p in timeline}) == 1 and all(
                p["source_id"] is not None and p["ordinal_num"] is not None for p in timeline):
            timeline[:] = [by_identity[ident] for ident in sorted(
                by_identity, key=lambda ident: (by_identity[ident]["ordinal_num"], ident))]
            return "native"
    timeline.sort(key=lambda point: (
        point["ts"] is None, point["ts"] or 0, point["source_id"] or 0,
        point["ordinal_num"] or 0, point["kind"], point.get("response_id", point.get("event_id"))))
    return "timestamp"


def _usage_evidence(con, session):
    key = session["session_key"]
    if session["harness"] == "opencode":
        inputs, _ = opencode.response_witnesses(con, key)
        return set(), inputs
    return set(), {}


def _cache_observation(harness, semantics, rows):
    def total(counter):
        values = [row[counter] for row in rows]
        return sum(values) if values and None not in values else None

    reads = total("cached_input_tokens")
    writes = total("cache_write_input_tokens")
    inputs = [_context_input(row) for row in rows]
    # Validate the subset for each record before adding the counters.
    valid = reads is not None and all(
        size is not None and 0 <= row["cached_input_tokens"] <= size
        for row, size in zip(rows, inputs))
    input_total = sum(inputs) if valid else None
    return {"harness": harness, "semantics": semantics, "responses": len(rows),
            "cached_input_tokens": reads, "cache_write_input_tokens": writes,
            "cached_input_share": reads / input_total if input_total else None}


def _legacy_codex_turns(con, key):
    by_source = defaultdict(list)
    for turn in con.execute(
            "SELECT source_id, turn_id, started_at, completed_at,"
            " LEAD(started_at) OVER (PARTITION BY source_id ORDER BY started_at, turn_id) AS next_start"
            " FROM turns WHERE session_key=? AND started_at IS NOT NULL", (key,)):
        by_source[turn["source_id"]].append(turn)
    return by_source


def _diagnose_usage(con, sessions, since, until, *, codex_cache: dict | None = None):
    if not sessions:
        return [], []
    window = ""
    bounds = []
    if since is not None:
        window += " AND (ts IS NULL OR ts>=?)"
        bounds.append(since)
    if until is not None:
        window += " AND (ts IS NULL OR ts<?)"
        bounds.append(until)
    ordered_sessions = sorted(sessions, key=lambda row: row["session_key"])
    keys_json = json.dumps([row["session_key"] for row in ordered_sessions])
    responses_by_session = defaultdict(list)
    for row in con.execute(
            "SELECT session_key, response_id, source_id, ordinal_num, ts, turn_id, harness, semantics,"
            " input_tokens, cached_input_tokens, cache_write_input_tokens"
            " FROM responses WHERE session_key IN (SELECT value FROM json_each(?))"
            " AND is_overlap=0" + window, (keys_json, *bounds)):
        responses_by_session[row["session_key"]].append(row)
    compactions_by_session = defaultdict(list)
    for row in con.execute(
            "SELECT session_key, id AS event_id, source_id, ordinal_num, ts, turn_id"
            " FROM events WHERE family='compaction'"
            " AND session_key IN (SELECT value FROM json_each(?))" + window,
            (keys_json, *bounds)):
        compactions_by_session[row["session_key"]].append(row)
    context = []
    cache = defaultdict(list)
    for session in ordered_sessions:
        key, harness = session["session_key"], session["harness"]
        timeline = []
        responses = responses_by_session.get(key, ())
        disputed, inputs = _usage_evidence(con, session) if responses else (set(), {})
        legacy_turns = None
        for row in responses:
            rid = row["response_id"]
            turn_id = row["turn_id"]
            sem = row["semantics"]
            ts = row["ts"]
            if turn_id is None and inputs:
                parents = inputs.get(rid, ())
                if len(parents) == 1 and rid not in disputed:
                    turn_id = f"opencode:{next(iter(parents))}"
            if turn_id is None and sem == codex.TOKEN_COUNT_SEMANTICS and ts is not None:
                if legacy_turns is None:
                    legacy_turns = _legacy_codex_turns(con, key)
                matches = [turn["turn_id"] for turn in legacy_turns.get(row["source_id"], ())
                           if turn["started_at"] <= ts and (
                               ts <= turn["completed_at"] if turn["completed_at"] is not None
                               else turn["next_start"] is None or ts < turn["next_start"])]
                if len(matches) == 1:
                    turn_id = matches[0]
            known = rid not in disputed
            timeline.append({
                "response_id": rid, "source_id": row["source_id"],
                "ordinal_num": row["ordinal_num"], "ts": ts,
                "turn_id": turn_id, "semantics": sem,
                "kind": "input", "input_tokens": _context_input(row) if known else None,
            })
            if not known or (bounds and ts is None):
                row = dict(row, input_tokens=None, cached_input_tokens=None, cache_write_input_tokens=None)
            cache[row["harness"], sem].append(row)
        for row in compactions_by_session.get(key, ()):
            timeline.append({
                "event_id": row["event_id"], "source_id": row["source_id"],
                "ordinal_num": row["ordinal_num"], "ts": row["ts"],
                "turn_id": row["turn_id"], "kind": "compaction",
            })
        order = _sort_usage_timeline(con, session, timeline, codex_cache=codex_cache)
        context.append({"session": key, "harness": harness, "order": order, "timeline": timeline})

    measured = {harness for harness, _ in cache}
    for harness in {row["harness"] for row in sessions} - measured:
        cache[harness, None] = []
    observations = [_cache_observation(harness, semantics, cache[harness, semantics])
                    for harness, semantics in sorted(cache, key=lambda group: (group[0], group[1] or ""))]
    return context, observations


def _batch_correction_messages(con, session_keys: list[str]) -> dict:
    by_session = defaultdict(list)
    if not session_keys:
        return by_session
    for row in con.execute(
            "SELECT session_key, native_id, ts, kind, text_excerpt FROM user_messages"
            " WHERE session_key IN (SELECT value FROM json_each(?))"
            " AND kind IN ('genuine', 'interrupt') ORDER BY session_key, ts",
            (json.dumps(session_keys),)):
        by_session[row["session_key"]].append(row)
    return by_session


def diagnose(con, detectors=None, limit=200, **filters) -> dict:
    wanted = set(detectors or DETECTORS)
    incidents = []
    sessions = sessions_in_scope(con, include_subagents=bool(filters.get("session")), **filters)
    since, until = filters.get("since"), filters.get("until")
    all_keys = [s["session_key"] for s in sessions]
    user_msgs_by_session = _batch_correction_messages(con, all_keys)
    events_by_session = _batch_events(con, all_keys) if len(sessions) > 32 else None
    codex_keys = [s["session_key"] for s in sessions if s["harness"] == "codex"]
    codex_cache: dict = codex_order.preload(con, codex_keys) if len(codex_keys) > 32 else {}
    for s in sessions:
        key = s["session_key"]
        s_events = events_by_session.get(key, ()) if events_by_session is not None else None
        incidents += [
            i for i in detect_session(
                con, s, events=s_events,
                user_msgs=user_msgs_by_session.get(key, ()), codex_cache=codex_cache)
            if i["detector"] in wanted
        ]
    # A session overlapping the window can hold incidents outside it.
    # Without a timestamp an incident cannot be placed inside a bounded window.
    if since is not None or until is not None:
        incidents = [i for i in incidents if i["ts"] is not None
                     and (since is None or i["ts"] >= since)
                     and (until is None or i["ts"] < until)]
    incidents.sort(key=lambda i: (i["ts"] or 0), reverse=True)
    counts: dict = defaultdict(int)
    for i in incidents:
        counts[i["detector"]] += 1
    context, cache = _diagnose_usage(con, sessions, since, until, codex_cache=codex_cache)
    return {"sessions": len(sessions), "counts": dict(counts),
            "incidents": incidents[:limit], "truncated": len(incidents) > limit,
            "context_growth": context, "cache_observations": cache,
            "note": "Candidates with evidence, not verdicts. Heuristic detectors are marked."}


def _semantics_of(value) -> str:
    """Counter semantics group; missing stays an explicit unknown group."""
    return value if value else "unknown"


def _session_token_groups(con, session_key: str) -> dict:
    """Per-semantics token sums for one session, live responses only.

    Never sums across semantics. Missing semantics is the explicit
    unknown group. Each group holds known total_tokens sum (None when
    all unknown), unknown count and live response count.
    """
    groups: dict = {}
    for row in con.execute(
            "SELECT COALESCE(semantics, 'unknown') sem,"
            " SUM(total_tokens) t,"
            " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
            " COUNT(*) n FROM responses"
            " WHERE session_key=? AND is_overlap=0 GROUP BY sem",
            (session_key,)):
        groups[row["sem"]] = {"tokens": row["t"],
                              "tokens_unknown": row["u"] or 0,
                              "responses": row["n"] or 0}
    return groups


def _group_token_groups(con, session_keys: list) -> dict:
    """Per-semantics token sums over sessions, live responses only."""
    if not session_keys:
        return {}
    keys = sorted(session_keys)
    groups: dict = {}
    for row in con.execute(
            f"SELECT COALESCE(semantics, 'unknown') sem,"
            " SUM(total_tokens) t,"
            " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
            " COUNT(*) n FROM responses"
            f" WHERE session_key IN ({','.join('?' * len(keys))})"
            " AND is_overlap=0 GROUP BY sem", keys):
        groups[row["sem"]] = {"tokens": row["t"],
                              "tokens_unknown": row["u"] or 0,
                              "responses": row["n"] or 0}
    return groups


def _batch_session_metrics_inputs(con, session_keys: list[str]) -> tuple[dict, dict, dict]:
    token_groups: dict = defaultdict(dict)
    sub_counts: dict = defaultdict(dict)
    read_stats: dict = {}
    if not session_keys:
        return token_groups, sub_counts, read_stats
    keys_json = json.dumps(session_keys)
    for row in con.execute(
            "SELECT session_key, COALESCE(semantics, 'unknown') sem,"
            " SUM(total_tokens) t,"
            " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
            " COUNT(*) n FROM responses"
            " WHERE session_key IN (SELECT value FROM json_each(?))"
            " AND is_overlap=0 GROUP BY session_key, sem", (keys_json,)):
        token_groups[row["session_key"]][row["sem"]] = {
            "tokens": row["t"], "tokens_unknown": row["u"] or 0, "responses": row["n"] or 0}
    for row in con.execute(
            "SELECT session_key, kind, COUNT(*) n FROM user_messages"
            " WHERE session_key IN (SELECT value FROM json_each(?))"
            " GROUP BY session_key, kind", (keys_json,)):
        sub_counts[row["session_key"]][row["kind"]] = row["n"]
    pattern = f"%{AGENTSMD_PATH}%"
    for row in con.execute(
            "SELECT session_key, COUNT(*) n, COALESCE(SUM(size_bytes), 0) b FROM events"
            " WHERE session_key IN (SELECT value FROM json_each(?))"
            " AND family IN ('read', 'skill_read') AND status IN ('ok','success','completed')"
            " AND (target LIKE ? OR detail_json LIKE ?)"
            " GROUP BY session_key", (keys_json, pattern, pattern)):
        read_stats[row["session_key"]] = (row["n"] or 0, row["b"] or 0)
    return token_groups, sub_counts, read_stats


def _session_metrics(con, s, *, incidents=None, events=None, token_groups=None,
                     sub_counts=None, read_stat=None, user_msgs=None,
                     codex_cache=None) -> dict:
    key = s["session_key"]
    groups = _session_token_groups(con, key) if token_groups is None else token_groups
    if len(groups) > 1:
        # Mixed counter semantics: no combined total exists and none is
        # invented. Unknown counts add (they are counts, not counters).
        total_unknown = sum(g["tokens_unknown"] for g in groups.values())
        total_responses = sum(g["responses"] for g in groups.values())
        usage_n = total_responses
        usage_t = None
        usage_u = total_unknown
        by_semantics = groups
    elif len(groups) == 1:
        only = next(iter(groups.values()))
        usage_n = only["responses"]
        usage_t = only["tokens"]
        usage_u = only["tokens_unknown"]
        by_semantics = None
    else:
        usage_n = 0
        usage_t = None
        usage_u = 0
        by_semantics = None
    subs = ({r["kind"]: r["n"] for r in con.execute(
        "SELECT kind, COUNT(*) n FROM user_messages WHERE session_key=? GROUP BY kind", (key,))}
        if sub_counts is None else sub_counts)
    if read_stat is None:
        reading = con.execute(
            "SELECT COUNT(*) n, COALESCE(SUM(size_bytes), 0) b FROM events WHERE session_key=?"
            " AND family IN ('read', 'skill_read') AND status IN ('ok','success','completed')"
            " AND (target LIKE ? OR detail_json LIKE ?)",
            (key, f"%{AGENTSMD_PATH}%", f"%{AGENTSMD_PATH}%")
        ).fetchone()
        read_n, read_b = reading["n"] or 0, reading["b"] or 0
    else:
        read_n, read_b = read_stat
    if incidents is None:
        incidents = detect_session(
            con, s, events=events, user_msgs=user_msgs, codex_cache=codex_cache)
    per = defaultdict(int)
    for i in incidents:
        per[i["detector"]] += 1
    elapsed = None
    if s["started_at"] and s["ended_at"]:
        elapsed = max(0.0, s["ended_at"] - s["started_at"])
    # Contract rule 5: an unknown total stays None, never zero; the count
    # of responses without totals marks the lower bound. A mixed-semantics
    # session exposes no combined total, only per-semantics groups.
    out = {"responses": usage_n, "tokens": usage_t,
           "tokens_unknown": usage_u,
           "genuine_prompts": subs.get("genuine", 0), "interrupts": subs.get("interrupt", 0),
           "agentsmd_reads": read_n, "agentsmd_read_bytes": read_b,
           "elapsed_s": elapsed, "incidents": dict(per)}
    if by_semantics is not None:
        out["by_semantics"] = by_semantics
    return out


def _turn_models(con, session_key: str) -> dict:
    """Map turn_id to the model that produced it.

    A turn's model comes from its live responses only; overlap rows
    never participate. A turn with live responses from more than one
    model maps to "mixed", never to a majority model, so incidents on
    that turn attribute to mixed. Turns without a live modeled
    response stay unmapped and their incidents also land in mixed.
    """
    per_turn: dict = defaultdict(set)
    for r in con.execute(
            "SELECT turn_id, model FROM responses WHERE session_key=?"
            " AND turn_id IS NOT NULL AND is_overlap=0",
            (session_key,)):
        if r["model"] is not None:
            per_turn[r["turn_id"]].add(r["model"])
    mapping: dict = {}
    for turn, models in per_turn.items():
        if len(models) == 1:
            mapping[turn] = next(iter(models))
        elif len(models) > 1:
            mapping[turn] = "mixed"
    return mapping


def _session_turn_maps(con, session_key: str, events=None) -> tuple[dict, dict, dict]:
    """Preload (event_id -> turn_id, event_native_id -> turn_id, user_msg_native_id -> turn_id)."""
    if events is None:
        event_rows = con.execute(
            "SELECT id, native_id, turn_id FROM events WHERE session_key=? AND turn_id IS NOT NULL",
            (session_key,))
        event_turns = {}
        event_native_turns = {}
        for eid, nid, tid in event_rows:
            event_turns[eid] = tid
            event_native_turns.setdefault(nid, tid)
    else:
        event_turns = {}
        event_native_turns = {}
        for e in events:
            tid = e["turn_id"]
            if tid is not None:
                event_turns[e["id"]] = tid
                event_native_turns.setdefault(e["native_id"], tid)
    msg_turns = {
        nid: tid for nid, tid in con.execute(
            "SELECT native_id, turn_id FROM user_messages WHERE session_key=? AND turn_id IS NOT NULL",
            (session_key,))
    }
    return event_turns, event_native_turns, msg_turns


def _incident_turns(con, session_key: str, incident: dict, *, turn_maps=None) -> set:
    """Turns an incident's evidence points at.

    Event refs are integer event ids; submission refs are native ids, and
    anything else is tried as a native event id within the session.
    Refs that resolve nowhere contribute no turn.
    """
    turns = set()
    refs = incident.get("event_refs") or []
    if not refs:
        return turns
    if turn_maps is not None:
        event_turns, event_native_turns, msg_turns = turn_maps
        for ref in refs:
            if isinstance(ref, int):
                turn = event_turns.get(ref)
            else:
                turn = msg_turns.get(ref)
                if turn is None:
                    turn = event_native_turns.get(ref)
            if turn:
                turns.add(turn)
        return turns
    for ref in refs:
        turn = None
        if isinstance(ref, int):
            row = con.execute(
                "SELECT turn_id FROM events WHERE id=? AND session_key=?",
                (ref, session_key)).fetchone()
            turn = row["turn_id"] if row else None
        else:
            row = con.execute(
                "SELECT turn_id FROM user_messages WHERE native_id=?",
                (ref,)).fetchone()
            turn = row["turn_id"] if row else None
            if turn is None:
                row = con.execute(
                    "SELECT turn_id FROM events WHERE native_id=?"
                    " AND session_key=?", (ref, session_key)).fetchone()
                turn = row["turn_id"] if row else None
        if turn:
            turns.add(turn)
    return turns


def _incident_model(con, turn_models: dict, session_key: str, incident: dict, *, turn_maps=None) -> str:
    """The model of the turn where the incident occurred.

    An incident whose evidence resolves to exactly one modeled turn takes
    that turn's model; anything else (no turn, an unmodeled turn, or
    evidence spanning models) lands in 'mixed' rather than guessed.
    """
    models = {turn_models[t] for t in _incident_turns(con, session_key, incident, turn_maps=turn_maps)
              if t in turn_models}
    return next(iter(models)) if len(models) == 1 else "mixed"


def _model_session_tokens(con, session_key: str, model: str) -> tuple:
    """Known total_tokens sum and unknown count for one model's responses.

    Live responses only. The "unknown" group holds responses with no
    model; every other group holds live responses for that exact model.
    Totals aggregate only within one counter semantics: a (session,
    model) mixing semantics returns None for the combined sum so no
    false total is ever exposed. Missing semantics is the explicit
    unknown group.
    """
    if model == "unknown":
        filt = "model IS NULL"
        args: tuple = (session_key,)
    else:
        filt = "model=?"
        args = (session_key, model)
    groups = list(con.execute(
        f"SELECT COALESCE(semantics, 'unknown') sem, SUM(total_tokens) t,"
        f" SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u"
        f" FROM responses WHERE session_key=? AND {filt} AND is_overlap=0"
        f" GROUP BY sem", args).fetchall())
    if len(groups) > 1:
        unknown = sum((r["u"] or 0) for r in groups)
        return None, unknown
    if not groups:
        return None, 0
    return groups[0]["t"], groups[0]["u"] or 0


def _stats(values) -> dict:
    values = [v for v in values if v is not None]
    if not values:
        return {"n": 0}
    return {"n": len(values), "median": statistics.median(values),
            "mean": round(statistics.fmean(values), 2), "total": round(sum(values), 2)}


def _semantic_tokens_per_session(con, members, metrics) -> dict:
    """Semantic-safe per-session token stats for a compare group.

    Totals aggregate only within one exact counter semantics. When the
    group's live responses span more than one semantics (including the
    explicit unknown group), no combined median/mean/total is exposed;
    complete per-semantics sums appear under by_semantics instead.
    """
    keys = [s["session_key"] for s in members]
    groups = _group_token_groups(con, keys)
    if len(groups) > 1:
        return {"n": len(members), "by_semantics": groups}
    return _stats([m["tokens"] for m in metrics])


def _model_group_semantics(con, model_sessions, model: str) -> dict:
    """Per-semantics sums for one model group, live responses only."""
    keys = sorted(s["session_key"] for s in model_sessions)
    if not keys:
        return {}
    if model == "unknown":
        filt = "model IS NULL"
        args = tuple(keys)
        q = (f"SELECT COALESCE(semantics, 'unknown') sem, SUM(total_tokens) t,"
             " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
             " COUNT(*) n FROM responses"
             f" WHERE session_key IN ({','.join('?' * len(keys))})"
             f" AND {filt} AND is_overlap=0 GROUP BY sem")
    else:
        args = tuple(keys) + (model,)
        q = (f"SELECT COALESCE(semantics, 'unknown') sem, SUM(total_tokens) t,"
             " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
             " COUNT(*) n FROM responses"
             f" WHERE session_key IN ({','.join('?' * len(keys))})"
             " AND model=? AND is_overlap=0 GROUP BY sem")
    groups: dict = {}
    for row in con.execute(q, args):
        groups[row["sem"]] = {"tokens": row["t"],
                              "tokens_unknown": row["u"] or 0,
                              "responses": row["n"] or 0}
    return groups


def compare(con, by: str = "agentsmd", **filters) -> dict:
    """Group sessions and report behavior per group with sample sizes."""
    if by == "model":
        return _compare_by_model(con, **filters)
    column = {"agentsmd": "agentsmd_version", "harness": "harness",
              "project": "project_dir"}[by]
    all_sessions = sessions_in_scope(con, **filters)
    all_keys = [s["session_key"] for s in all_sessions]
    tok_by_s, sub_by_s, read_by_s = _batch_session_metrics_inputs(con, all_keys)
    msgs_by_s = _batch_correction_messages(con, all_keys)
    events_by_s = _batch_events(con, all_keys) if len(all_sessions) > 32 else None
    codex_keys = [s["session_key"] for s in all_sessions if s["harness"] == "codex"]
    codex_cache = codex_order.preload(con, codex_keys) if len(codex_keys) > 32 else {}
    groups: dict = defaultdict(list)
    for s in all_sessions:
        groups[s[column] or "unknown"].append(s)
    rows = []
    for label, members in groups.items():
        metrics = [
            _session_metrics(
                con, s,
                events=events_by_s.get(s["session_key"], ()) if events_by_s is not None else None,
                token_groups=tok_by_s.get(s["session_key"], {}),
                sub_counts=sub_by_s.get(s["session_key"], {}),
                read_stat=read_by_s.get(s["session_key"], (0, 0)),
                user_msgs=msgs_by_s.get(s["session_key"], ()),
                codex_cache=codex_cache)
            for s in members
        ]
        human = [m for m in metrics if m["genuine_prompts"]]
        group_sems: dict = {}
        for s in members:
            for sem, entry in tok_by_s.get(s["session_key"], {}).items():
                agg = group_sems.get(sem)
                if agg is None:
                    group_sems[sem] = dict(entry)
                else:
                    if entry["tokens"] is not None:
                        agg["tokens"] = entry["tokens"] if agg["tokens"] is None else agg["tokens"] + entry["tokens"]
                    agg["tokens_unknown"] += entry["tokens_unknown"]
                    agg["responses"] += entry["responses"]
        tokens_cell = ({"n": len(members), "by_semantics": group_sems}
                       if len(group_sems) > 1 else _stats([m["tokens"] for m in metrics]))
        row = {"group": label, "sessions": len(members),
               "projects": len({s["project_dir"] for s in members}),
               "sessions_with_human_prompts": len(human),
               "tokens_per_session": tokens_cell,
               "unknown_token_responses": sum(m["tokens_unknown"] for m in metrics),
               "elapsed_s_per_session": _stats([m["elapsed_s"] for m in metrics]),
               "genuine_prompts_per_session": _stats([m["genuine_prompts"] for m in human]),
               "interrupts": sum(m["interrupts"] for m in metrics),
               "agentsmd_read_bytes_per_session": _stats([m["agentsmd_read_bytes"] for m in metrics]),
               "first_seen": min((s["started_at"] or 0) for s in members) or None,
               "last_seen": max((s["ended_at"] or s["started_at"] or 0) for s in members) or None}
        for detector in DETECTORS:
            total = sum(m["incidents"].get(detector, 0) for m in metrics)
            row[detector] = {"incidents": total,
                             "per_session": round(total / len(members), 3) if members else None}
        rows.append(row)
    rows.sort(key=lambda r: _version_key(r["group"]) if by == "agentsmd" else r["group"])
    return {"by": by, "groups": rows,
            "note": ("Observational comparison: groups differ in period, projects and task "
                     "mix, so differences are leads to inspect, not causal effects. "
                     "Subagent sessions are excluded; every figure carries its sample size.")}


def _compare_by_model(con, **filters) -> dict:
    """Group by response model, not by session majority.

    Tokens attribute per response to that response's model, and a session
    counts under every model it used, so group session counts overlap.
    Membership comes from live responses only: overlap rows, the turns
    table's observed model and other fallback sources never create
    groups. Responses without a model count under an explicit "unknown"
    group. Incidents attribute to the model of the turn where they
    occurred; an incident whose turn is mixed, unmodeled or spanning
    models lands in 'mixed', never guessed into a model. Prompts stay
    session-level: they describe the sessions in the group, not the model.
    """
    sessions = sessions_in_scope(con, **filters)
    members: dict = defaultdict(list)  # model -> sessions using it
    session_models: dict = {}
    model_tokens: dict = {}  # (session_key, model) -> (known_sum_or_None, unknown_n)
    per_session_model_sems: dict = defaultdict(lambda: defaultdict(list))
    if sessions:
        keys_json = json.dumps([s["session_key"] for s in sessions])
        for row in con.execute(
                "SELECT session_key, model, COALESCE(semantics, 'unknown') sem,"
                " SUM(total_tokens) t,"
                " SUM(CASE WHEN total_tokens IS NULL THEN 1 ELSE 0 END) u,"
                " COUNT(*) n FROM responses"
                " WHERE session_key IN (SELECT value FROM json_each(?))"
                " AND is_overlap=0 GROUP BY session_key, model, sem", (keys_json,)):
            m_label = "unknown" if row["model"] is None else row["model"]
            per_session_model_sems[row["session_key"]][m_label].append(
                (row["sem"], row["t"], row["u"] or 0, row["n"] or 0))
    for s in sessions:
        key = s["session_key"]
        model_map = per_session_model_sems.get(key, {})
        models = sorted(m for m in model_map if m != "unknown")
        if "unknown" in model_map:
            models.append("unknown")
        session_models[key] = models
        for model in models:
            members[model].append(s)
            sem_rows = model_map[model]
            if len(sem_rows) > 1:
                model_tokens[(key, model)] = (None, sum(u for _, _, u, _ in sem_rows))
            else:
                model_tokens[(key, model)] = (sem_rows[0][1], sem_rows[0][2])
    # Incidents per session, attributed once to a turn model or 'mixed'.
    attributed: dict = defaultdict(lambda: defaultdict(int))  # model -> detector -> n
    mixed_sessions: set = set()
    base_metrics: dict = {}
    all_keys = [s["session_key"] for s in sessions]
    tok_by_s, sub_by_s, read_by_s = _batch_session_metrics_inputs(con, all_keys)
    msgs_by_s = _batch_correction_messages(con, all_keys)
    events_by_s = _batch_events(con, all_keys) if len(sessions) > 32 else None
    codex_keys = [s["session_key"] for s in sessions if s["harness"] == "codex"]
    codex_cache = codex_order.preload(con, codex_keys) if len(codex_keys) > 32 else {}
    for s in sessions:
        key = s["session_key"]
        events = events_by_s.get(key, ()) if events_by_s is not None else _events(con, key)
        incidents = detect_session(
            con, s, events=events, user_msgs=msgs_by_s.get(key, ()),
            codex_cache=codex_cache)
        if incidents:
            turn_models = _turn_models(con, key)
            turn_maps = _session_turn_maps(con, key, events=events)
            labels: dict = defaultdict(int)
            for incident in incidents:
                label = _incident_model(con, turn_models, key, incident, turn_maps=turn_maps)
                labels[label] += 1
                attributed[label][incident["detector"]] += 1
            if labels.get("mixed"):
                mixed_sessions.add(key)
        base_metrics[key] = _session_metrics(
            con, s, incidents=incidents,
            token_groups=tok_by_s.get(key, {}),
            sub_counts=sub_by_s.get(key, {}),
            read_stat=read_by_s.get(key, (0, 0)))
    rows = []
    for model, model_sessions in members.items():
        metrics = [base_metrics[s["session_key"]] for s in model_sessions]
        human = [m for m in metrics if m["genuine_prompts"]]
        per_session = [model_tokens[(s["session_key"], model)][0]
                       for s in model_sessions]
        unknown = sum(model_tokens[(s["session_key"], model)][1]
                      for s in model_sessions)
        sem_groups: dict = {}
        for s in model_sessions:
            for sem, t, u, n in per_session_model_sems[s["session_key"]][model]:
                entry = sem_groups.get(sem)
                if entry is None:
                    sem_groups[sem] = {"tokens": t, "tokens_unknown": u, "responses": n}
                else:
                    if t is not None:
                        entry["tokens"] = t if entry["tokens"] is None else entry["tokens"] + t
                    entry["tokens_unknown"] += u
                    entry["responses"] += n
        if len(sem_groups) > 1:
            tokens_cell: dict = {"n": len(model_sessions),
                                 "by_semantics": sem_groups}
        else:
            tokens_cell = _stats(per_session)
        row = {"group": model, "sessions": len(model_sessions),
               "projects": len({s["project_dir"] for s in model_sessions}),
               "sessions_with_human_prompts": len(human),
               "tokens_per_session": tokens_cell,
               "unknown_token_responses": unknown,
               "elapsed_s_per_session": _stats([m["elapsed_s"] for m in metrics]),
               "genuine_prompts_per_session": _stats([m["genuine_prompts"] for m in human]),
               "interrupts": sum(m["interrupts"] for m in metrics),
               "agentsmd_read_bytes_per_session": _stats([m["agentsmd_read_bytes"] for m in metrics]),
               "first_seen": min((s["started_at"] or 0) for s in model_sessions) or None,
               "last_seen": max((s["ended_at"] or s["started_at"] or 0)
                                 for s in model_sessions) or None}
        for detector in DETECTORS:
            total = attributed[model][detector]
            row[detector] = {"incidents": total,
                             "per_session": round(total / len(model_sessions), 3)
                             if model_sessions else None}
        rows.append(row)
    if mixed_sessions or attributed["mixed"]:
        mixed_list = [s for s in sessions if s["session_key"] in mixed_sessions]
        metrics = [base_metrics[s["session_key"]] for s in mixed_list]
        human = [m for m in metrics if m["genuine_prompts"]]
        row = {"group": "mixed", "sessions": len(mixed_list),
               "projects": len({s["project_dir"] for s in mixed_list}),
               "sessions_with_human_prompts": len(human),
               "tokens_per_session": {"n": 0},
               "unknown_token_responses": 0,
               "elapsed_s_per_session": _stats([m["elapsed_s"] for m in metrics]),
               "genuine_prompts_per_session": _stats([m["genuine_prompts"] for m in human]),
               "interrupts": sum(m["interrupts"] for m in metrics),
               "agentsmd_read_bytes_per_session": _stats([m["agentsmd_read_bytes"] for m in metrics]),
               "first_seen": min((s["started_at"] or 0) for s in mixed_list) or None
               if mixed_list else None,
               "last_seen": max((s["ended_at"] or s["started_at"] or 0)
                                 for s in mixed_list) or None if mixed_list else None}
        for detector in DETECTORS:
            total = attributed["mixed"][detector]
            row[detector] = {"incidents": total,
                             "per_session": round(total / len(mixed_list), 3)
                             if mixed_list else None}
        rows.append(row)
    rows.sort(key=lambda r: r["group"])
    return {"by": "model", "groups": rows,
            "note": ("Observational comparison: groups differ in period, projects and task "
                     "mix, so differences are leads to inspect, not causal effects. "
                     "Subagent sessions are excluded; every figure carries its sample size. "
                     "A session counts under every model it used, tokens attribute "
                     "per response, and incidents with an unknown turn model land "
                     "in 'mixed'.")}


def _version_key(label: str):
    parts = label.split(".")
    if all(p.isdigit() for p in parts):
        return (0, tuple(int(p) for p in parts))
    return (1, (label,))
