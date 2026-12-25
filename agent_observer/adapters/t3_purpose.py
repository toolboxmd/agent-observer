"""Local mirror of Chromeria's v1 executionPurpose and nativeExecution contracts.

Inputs are literal provider identities, before harness-specific ledger namespacing.
Sessions describe participation only. Segment and inventory rows describe native
evidence even when no input boundary or reconciled final usage exists.
"""
from __future__ import annotations

from collections import defaultdict
from datetime import datetime
import json
import os
import re
import sqlite3
from typing import NamedTuple

from .. import db
from . import t3_delta


# Separate tables keep an expected attempt with a missing turn, an unresolved
# segment, and an independently counted main-agent turn distinguishable.
TABLES = {
    "accounting": """thread_id TEXT NOT NULL, kind TEXT NOT NULL, object_id TEXT NOT NULL,
        data TEXT, PRIMARY KEY(thread_id,kind,object_id)""",
    "runs": """run_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, task_id TEXT,
        scope TEXT NOT NULL, reason TEXT, host TEXT, repository TEXT, kind TEXT, number INTEGER,
        provenance_json TEXT, status TEXT, version INTEGER, active_attempt_id TEXT, never_ran TEXT""",
    "sessions": """run_id TEXT NOT NULL, session_key TEXT NOT NULL,
        PRIMARY KEY(run_id,session_key)""",
    "inputs": """run_id TEXT NOT NULL, session_key TEXT NOT NULL, native_id TEXT NOT NULL,
        kind TEXT NOT NULL, validation TEXT NOT NULL, attempt_id TEXT, provider_turn_id TEXT,
        segment_id TEXT""",
    "grok_calls": """session_key TEXT NOT NULL, call_id TEXT NOT NULL, provider_turn_id TEXT NOT NULL,
        PRIMARY KEY(session_key,call_id,provider_turn_id)""",
    "deliveries": """task_id TEXT NOT NULL, thread_id TEXT NOT NULL, host TEXT NOT NULL,
        repository TEXT NOT NULL, number INTEGER NOT NULL, url TEXT NOT NULL, declared_at TEXT NOT NULL,
        PRIMARY KEY(task_id,thread_id,url,declared_at)""",
    "attempts": """attempt_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, provider_thread_id TEXT,
        provider_turn_id TEXT, status TEXT, session_key TEXT, provider_session_id TEXT""",
    "turns": """provider_turn_id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL, run_id TEXT NOT NULL,
        session_key TEXT, status TEXT, usage_json TEXT, context_usage_json TEXT,
        native_response_ids_json TEXT, usage_closure_json TEXT""",
    "capabilities": """provider_session_id TEXT PRIMARY KEY, driver TEXT, native_inputs TEXT,
        child_segments TEXT, background_inventory TEXT, native_usage_finality TEXT""",
    "segments": """owner_id TEXT NOT NULL, thread_id TEXT NOT NULL, segment_id TEXT NOT NULL,
        subagent_id TEXT, run_id TEXT, task_id TEXT, kind TEXT, driver TEXT, native_session_id TEXT,
        native_operation_id TEXT, native_child_id TEXT, source_json TEXT, boundary_json TEXT,
        status TEXT, usage_finality TEXT, notice_ids_json TEXT, wake_dispositions_json TEXT,
        provenance_json TEXT, observed_at TEXT, PRIMARY KEY(thread_id,owner_id,segment_id)""",
    "child_turns": """run_id TEXT NOT NULL, segment_id TEXT NOT NULL, provider_turn_id TEXT NOT NULL,
        session_key TEXT NOT NULL, status TEXT, usage_json TEXT, context_usage_json TEXT,
        PRIMARY KEY(run_id,segment_id,provider_turn_id)""",
    "workflow_members": """thread_id TEXT NOT NULL, subagent_id TEXT NOT NULL, member_index INTEGER NOT NULL,
        attempt INTEGER, agent_id TEXT, child_thread_id TEXT, state TEXT, total_tokens INTEGER""",
    "participants": """run_id TEXT, thread_id TEXT NOT NULL, kind TEXT NOT NULL, participant_id TEXT,
        child_thread_id TEXT, child_run_id TEXT, environment_id TEXT, status TEXT, group_id TEXT, availability TEXT, declaration_json TEXT""",
    # A raw row Observer read to decide completeness but could not validate and
    # mirror, with the references it still carries. Never an absence.
    # The class each raw run has in its source now (RUN_CLASSES), rebuilt each refresh.
    "classes": """run_id TEXT NOT NULL, thread_id TEXT, class TEXT NOT NULL, task_id TEXT""",
    # A provider turn on a driver Observer cannot read: it joins no response.
    "unsupported_turns": """provider_turn_id TEXT PRIMARY KEY, attempt_id TEXT NOT NULL, run_id TEXT NOT NULL,
        driver TEXT NOT NULL, status TEXT""",
    # A native operation on such a driver, tied to the run that started it.
    "unsupported_operations": """thread_id TEXT NOT NULL, owner_id TEXT NOT NULL, segment_id TEXT NOT NULL,
        run_id TEXT NOT NULL, driver TEXT NOT NULL, PRIMARY KEY(thread_id,owner_id,segment_id)""",
    "rejects": """origin TEXT NOT NULL, table_name TEXT NOT NULL, reason TEXT NOT NULL, row_id TEXT,
        run_id TEXT, thread_id TEXT, task_id TEXT""",
}
COLUMNS = {table: re.findall(r"(\w+) (?:TEXT|INTEGER)", spec) for table, spec in TABLES.items()}
# Columns added after the first release of a mirror table. A ledger written by
# an earlier version gains them on its next refresh; readers treat a missing
# column as no statement.
ADDED = {"runs": ("never_ran",), "turns": ("native_response_ids_json", "usage_closure_json")}
PROJECTION = "orchestration_v2_projection_"
DRIVER = re.compile(r"[A-Za-z][A-Za-z0-9_-]{0,63}", re.ASCII)
# Every raw run row with a readable id is recorded once in t3_seen_runs with
# exactly one class: "task" (valid single-task purpose), "unscoped" (valid
# unscoped purpose), "legacy" (readable, no purpose key) or "invalid"
# (anything else, keeping its task reference when one still parses).
RUN_CLASSES = ("task", "unscoped", "legacy", "invalid")
# Projection tables whose rows decide whether a task's usage is complete.
COMPLETENESS_TABLES = ("runs", "run_attempts", "provider_turns", "provider_threads", "subagents", "turn_items")
ID = re.compile(r"[a-zA-Z0-9._:%/@+~=,-]{1,8192}", re.ASCII)
HOST = re.compile(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?(?::[0-9]+)?", re.I | re.ASCII)
REPO = re.compile(r"[a-z0-9_.-]+/[a-z0-9_.-]+", re.I | re.ASCII)
MAX_INT = 2 ** 53 - 1
DRIVERS = {"codex": "codex", "claudeAgent": "claude", "opencode": "opencode",
           "opencode2": "opencode", "grok": "grok", "muse": "muse", "antigravity": "antigravity"}
INPUT_TYPES = {"codex": ("turn", "codex_turn_started"),
               "claudeAgent": ("message", "claude_prompt_echo"),
               "opencode": ("message", "opencode_admitted_message")}
STATES = ("pending", "preparing", "queued", "starting", "running", "waiting", "completed",
          "failed", "cancelled", "superseded", "interrupted", "rolled_back")
INVALID = ("invalid", "invalid_purpose", None, None)
WITNESSES = {"claudeAgent": "process_ledger", "codex": "event_stream"}
REASON = re.compile(r"[a-z][a-z0-9_]{0,63}", re.ASCII)
# Each closure variant has exactly these keys; any other key is no statement.
CLOSURE_KEYS = ({"version", "state", "witness", "uncountedCompactions"}, {"version", "state", "reason"})


def _id(value):
    return value if isinstance(value, str) and ID.fullmatch(value) else None


def _number(value):
    return type(value) is int and 0 <= value <= MAX_INT


def _v1(value):
    return type(value.get("version")) is int and value["version"] == 1


def _list(value):
    return value if isinstance(value, list) else []


def _obj(value):
    return value if isinstance(value, dict) else {}


def _enum(value, choices):
    return value if isinstance(value, str) and value in choices else None


def _date(value):
    if isinstance(value, str) and len(value) <= 40 and "T" in value:
        try:
            if datetime.fromisoformat(value.replace("Z", "+00:00")).tzinfo is not None:
                return value
        except ValueError:
            pass
    return None


def _closure(value, driver):
    """Parse a v1 usage closure strictly. Anything else is no statement (None)."""
    c = _obj(value)
    if driver == "antigravity" and value is not None:
        # Never replace an open or unrecognized producer statement with
        # inferred closure from the main-agent counters.
        return _json(dict(version=1, state="open", reason="antigravity_closure_unverified"))
    if not _v1(c) or set(c) not in CLOSURE_KEYS:
        return None
    if (c.get("state") == "main_agent_only" and c.get("witness") == WITNESSES.get(driver)
            and _number(c.get("uncountedCompactions"))):
        return _json(dict(version=1, state="main_agent_only", witness=c["witness"],
                          uncountedCompactions=c["uncountedCompactions"]))
    if (c.get("state") == "open" and driver in WITNESSES and isinstance(c.get("reason"), str)
            and REASON.fullmatch(c["reason"])):
        return _json(dict(version=1, state="open", reason=c["reason"]))
    return None


def _response_ids(value, driver):
    """Claude's listed main-agent response ids; malformed or repeated ids are no statement."""
    if (driver != "claudeAgent" or not isinstance(value, list) or not all(_id(i) for i in value)
            or len(set(value)) != len(value)):
        return None
    return _json(sorted(value))


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")) if value is not None else None


def _reference(value):
    ref = _obj(value)
    host, repo = ref.get("host"), ref.get("repository")
    n, kind = ref.get("number"), ref.get("kind")
    if (isinstance(host, str) and HOST.fullmatch(host) and len(host) <= 253
            and isinstance(repo, str) and REPO.fullmatch(repo) and len(repo) <= 200
            and kind in ("issue", "pr") and _number(n) and n > 0):
        return dict(host="github.com" if host.lower() == "github" else host.lower(), repository=repo.lower(), kind=kind, number=n)


def task_id(con, ref):
    host, repo = ref["host"].lower(), ref["repository"].lower()
    coordinate = repo if host in ("github", "github.com") else f"{host}/{repo}/{ref['kind']}"
    canonical = f"{coordinate}#{ref['number']}"
    if con.execute("SELECT 1 FROM tasks WHERE task_id=?", (canonical,)).fetchone():
        return canonical
    # Existing GitHub links used the repository's original capitalization.
    # Keep the original ledger key (including its assignments and outcomes).
    prior = con.execute("SELECT task_id FROM tasks WHERE task_id=? COLLATE NOCASE LIMIT 2",
                        (canonical,)).fetchall()
    return prior[0][0] if len(prior) == 1 else canonical


def _url(ref):
    path = "issues" if ref["kind"] == "issue" else "pull"
    return f"https://{ref['host']}/{ref['repository']}/{path}/{ref['number']}"


def _task(con, ref):
    key = task_id(con, ref)
    con.execute("INSERT OR IGNORE INTO tasks(task_id,project,title,issue_url,origin,created_at)"
                " VALUES(?,?,?,?, 't3',?)", (key, ref["repository"], key, _url(ref), db.now()))
    return key


def _provenance(value):
    value = _obj(value)
    kind = value.get("type")
    if kind in ("declared", "legacy"):
        return {"type": kind}
    if kind == "selection" and _number(value.get("revision")):
        return {"type": kind, "revision": value["revision"]}
    if kind in ("native_operation", "delegated_completion"):
        ids = value.get("operationIds")
        if isinstance(ids, list) and all(_id(i) for i in ids):
            return {"type": kind, "operationIds": ids}
    if kind == "pull_request_watch":
        ref = _reference(value.get("reference"))
        date = _date(value.get("startedAt"))
        if ref and date:
            return {"type": kind, "reference": ref, "startedAt": date}
    fields = {"parent_run": ("threadId", "runId"), "source_run": ("threadId", "runId"),
              "target_run": ("threadId", "runId"), "delegated_launch": ("threadId", "runId", "taskId"),
              "remote_launch": ("threadId", "runId", "environmentId", "launchId"),
              "schedule": ("scheduledTaskId",)}
    if isinstance(kind, str) and kind in fields and all(_id(value.get(k)) for k in fields[kind]):
        return {"type": kind, **{k: value[k] for k in fields[kind]}}


def _purpose(value):
    p = _obj(value)
    provenance = _provenance(p.get("provenance"))
    if not _v1(p) or provenance is None:
        return INVALID
    scope = _obj(p.get("scope"))
    if scope.get("type") == "single":
        ref = _reference(scope.get("reference"))
        if ref:
            return "single", None, ref, provenance
    if scope.get("type") == "unscoped" and scope.get("reason") in (
            "deliberate", "legacy_no_intent", "mixed", "unknown_cause"):
        return "unscoped", scope["reason"], None, provenance
    return INVALID


def _rows(native, tables, name, where="", args=()):
    if PROJECTION + name not in tables:
        return
    for row in native.execute("SELECT * FROM " + PROJECTION + name + where, args):
        row = dict(row)
        try:
            payload = json.loads(row.pop("payload_json", None))
        except (ValueError, TypeError, RecursionError):
            payload = None
        yield row, _obj(payload)


class Snapshot(NamedTuple):
    con: sqlite3.Connection
    path: str

    def insert(self, table, *values):
        # Named columns: an upgraded ledger appends new columns in its own order.
        names = ["source_path", *COLUMNS[table]]
        values = (self.path, *values)
        self.con.execute(f"INSERT INTO t3_source_{table}({','.join(names)}) VALUES("
                         + ",".join("?" for _ in values) + ")", values)

    def accounting(self, thread, kind, key, payload, **extra):
        # Only structured identifiers, never titles, instructions or launch bodies.
        fields = ("prismRole", "requestedLane", "lane", "requestedModel", "effort", "runGroupId", "parentRunId",
                  "attemptReason", "retryOfRunId", "launchId", "model")
        values = {k: _id(payload.get(k)) for k in fields}
        values["model"] = _id(payload.get("executedModel")) or values["model"]
        values.update(extra)
        self.insert("accounting", thread, kind, key, _json({k: v for k, v in values.items() if v}))

    def task(self, ref):
        return _task(self.con, ref)

    def record(self, run, thread, cls, task=None):
        """Record a raw run's current class, and its first class in the durable record."""
        self.insert("classes", run, _id(thread), cls, task)
        self.con.execute("INSERT OR IGNORE INTO t3_seen_runs VALUES(?,?,?,?,?)",
                         (self.path, run, _id(thread), cls, task))

    def reject(self, table, reason, row_id=None, run=None, thread=None, purpose=None):
        """Record a raw row that was read for completeness but not mirrored."""
        ref = _reference(_obj(_obj(_obj(purpose).get("scope")).get("reference")))
        self.insert("rejects", self.path, table, reason, _id(row_id), _id(run), _id(thread),
                    task_id(self.con, ref) if ref else None)


def _participant(snapshot, run, thread, kind, participant, *, child=None, child_run=None, remote=None,
                 status=None, group=None, declaration=None):
    remote = _obj(remote)
    scope, reason, ref, provenance = _purpose(declaration)
    declared = None
    if declaration is not None:
        declared = dict(scope=scope, reason=reason, reference=ref, provenance=provenance)
        if ref:
            snapshot.task(ref)
    snapshot.insert("participants", run, thread, kind, _id(participant), _id(remote.get("threadId") or child),
            _id(child_run or remote.get("runId")), _id(remote.get("environmentId")), _enum(status, STATES),
            _id(group), _enum(remote.get("availability"), ("current", "stale", "unsupported", "lost")),
            _json(declared))


class Provider(NamedTuple):
    thread: str
    driver: str
    instance: str | None
    session: str | None
    native_session: str | None


class Segment(NamedTuple):
    subagent: str | None
    driver: str
    native_session: str
    operation: str
    kind: str
    payload: dict
    source: dict
    purpose: tuple
    boundary: dict


def _matches(row, payload, *pairs):
    return all(column in row and key in payload and row[column] == payload[key]
               for column, key in pairs)


def _strong(value, driver):
    ref = _obj(value)
    if ref.get("strength") == "strong" and ref.get("driver") == driver:
        return _id(ref.get("nativeId"))


def _deliveries(snapshot, native, tables):
    aware = set()
    for row, p in _rows(native, tables, "threads"):
        thread = _id(row.get("thread_id"))
        if not thread or p.get("id") != thread:
            continue
        snapshot.accounting(thread, "thread", thread, p)
        if "purposeSelection" in p or p.get("purposeDeliveries"):
            aware.add(thread)
        for d in map(_obj, _list(p.get("purposeDeliveries"))):
            purpose, pr = _reference(d.get("purpose")), _reference(d.get("pullRequest"))
            at = _date(d.get("declaredAt"))
            if _v1(d) and purpose and pr and pr["kind"] == "pr" and at:
                snapshot.insert("deliveries", snapshot.task(purpose), thread, pr["host"],
                        pr["repository"], pr["number"], _url(pr), at)
    return aware


TERMINAL = frozenset({"completed", "failed", "cancelled", "superseded", "interrupted", "rolled_back"})


def _raw(native, tables, name):
    """Every row of one projection table with its payload, or None when unreadable."""
    for row in native.execute("SELECT * FROM " + PROJECTION + name):
        row = dict(row)
        try:
            payload = json.loads(row.pop("payload_json", None))
        except (ValueError, TypeError, RecursionError):
            payload = None
        yield row, payload if isinstance(payload, dict) else None


def _never_ran(native, tables):
    """Runs the raw projection proves never ran, decided before any row validation.

    A run qualifies only when it is terminal with an explicit null start, its
    active attempt is null or one of its raw attempts, and each raw attempt
    has an explicit null start, names no provider turn, and is referenced by
    no raw provider turn. An unreadable row, or a turn naming an attempt with
    no row, proves nothing for any run of the source.
    """
    if not all(PROJECTION + t in tables for t in ("runs", "run_attempts", "provider_turns")):
        return set()
    attempts, spoiled, run_of = defaultdict(set), set(), defaultdict(set)
    for row, p in _raw(native, tables, "run_attempts"):
        aid, run = row.get("attempt_id"), row.get("run_id")
        owners = {run, (p or {}).get("runId")} - {None}
        if not owners:
            return set()
        for owner in owners:
            attempts[owner].add(aid)
            run_of[aid].add(owner)
            if (p is None or p.get("id") != aid or len(owners) != 1
                    or "startedAt" not in p or p["startedAt"] is not None
                    or "providerTurnId" not in p or p["providerTurnId"] is not None
                    or row.get("provider_turn_id") is not None):
                spoiled.add(owner)
    turned = set()
    for row, p in _raw(native, tables, "provider_turns"):
        refs = {row.get("run_attempt_id"), (p or {}).get("runAttemptId")} - {None}
        if p is None and not refs:
            return set()  # A turn whose attempt cannot be read could be any run's.
        for aid in refs:
            if not run_of[aid]:
                return set()  # A turn naming an attempt with no row.
            turned |= run_of[aid]
    proven, seen = set(), set()
    for row, p in _raw(native, tables, "runs"):
        run = row.get("run_id")
        ok = (p is not None and p.get("id") == run and row.get("status") in TERMINAL
              and p.get("status") == row.get("status") and "startedAt" in p and p["startedAt"] is None
              and "activeAttemptId" in p and (p["activeAttemptId"] is None or p["activeAttemptId"] in attempts[run])
              and run not in spoiled and run not in turned)
        if ok and run not in seen:
            proven.add(run)
        elif not ok:
            proven.discard(run)
        seen.add(run)
    return proven


def _runs(snapshot, native, tables):
    """Mirror purpose-era runs. Returns them and the ids of legacy runs (out of scope)."""
    runs, legacy = {}, set()
    never_ran = _never_ran(native, tables)
    for row, p in _rows(native, tables, "runs"):
        run, thread = _id(row.get("run_id")), _id(row.get("thread_id"))
        # Every raw run gets exactly one class (see RUN_CLASSES), recorded once.
        if p and "purpose" not in p:
            # Out of scope: a readable pre-purpose run keeps its legacy treatment.
            legacy.add(row.get("run_id"))
            if run:
                snapshot.record(run, row.get("thread_id"), "legacy")
            continue
        reference = _reference(_obj(_obj(_obj(p.get("purpose")).get("scope")).get("reference")))
        if not run or not thread:
            if run:
                snapshot.record(run, row.get("thread_id") or p.get("threadId"), "invalid",
                                task_id(snapshot.con, reference) if reference else None)
            snapshot.reject("runs", "invalid_identity", row.get("run_id"), row.get("run_id"),
                            row.get("thread_id") or p.get("threadId"), p.get("purpose"))
            continue
        purpose = _purpose(p.get("purpose")) if _matches(
            row, p, ("run_id", "id"), ("thread_id", "threadId")) else INVALID
        if purpose == INVALID:
            # Still mirrored as an invalid run; the reject ties it to its thread
            # and, when its scope reference parses, to that task.
            snapshot.record(run, thread, "invalid", task_id(snapshot.con, reference) if reference else None)
            snapshot.reject("runs", "invalid_purpose", run, run, thread, p.get("purpose"))
        scope, reason, ref, provenance = purpose
        key = snapshot.task(ref) if ref else None
        if purpose != INVALID:
            snapshot.record(run, thread, "task" if scope == "single" else "unscoped", key)
        coords = ref or {}
        status = _enum(row.get("status"), STATES)
        version = _obj(p.get("purpose")).get("version")
        snapshot.insert("runs", run, thread, key, scope, reason, coords.get("host"),
                coords.get("repository"), coords.get("kind"), coords.get("number"),
                _json(provenance), status, version if _number(version) else None,
                _id(p.get("activeAttemptId")), "proven" if run in never_ran else None)
        snapshot.accounting(thread, "run", run, p)
        runs[run] = (thread, purpose)
        delivery = _obj(_obj(p.get("delegatedCompletion")).get("delivery"))
        for task in _list(delivery.get("taskIds")):
            if _id(task):
                _participant(snapshot, run, thread, "completion_member", task)
        for cause in map(_obj, _list(delivery.get("purposeCauses"))):
            if _id(cause.get("taskId")) and _id(cause.get("runId")):
                _participant(snapshot, run, thread, "completion_cause", cause["taskId"],
                             child_run=cause["runId"], declaration=cause.get("purpose"))
        for work in map(_obj, _list(p.get("restartCancelledBackgroundWork"))):
            category = _enum(work.get("kind"), ("subagent", "shell", "monitor", "task"))
            if category:
                _participant(snapshot, run, thread, "cancelled_" + category, work.get("id"), status="cancelled")
    return runs, legacy


def _usage(value, context=False):
    p = _obj(value)
    if context:
        if not _number(p.get("usedTokens")):
            return None
        result = {"usedTokens": p["usedTokens"]}
        fields = ("inputTokens", "cachedInputTokens", "outputTokens", "reasoningOutputTokens", "maxTokens")
    else:
        status = _enum(p.get("usageStatus"), ("complete", "partial", "unavailable"))
        if (not status or p.get("usageScope") != "main_agent" or type(p.get("hasSubagents")) is not bool
                or (status == "complete" and not all(_number(p.get(k)) for k in ("inputTokens", "outputTokens")))):
            return None
        result = dict(usageScope="main_agent", usageStatus=status, hasSubagents=p["hasSubagents"])
        if "localCommand" in p:
            if type(p["localCommand"]) is not bool:
                return None
            result["localCommand"] = p["localCommand"]
        if "otherUsage" in p:
            other = _obj(p["otherUsage"])
            if not all(_number(other.get(k)) for k in ("inputTokens", "outputTokens")):
                return None
            result["otherUsage"] = {k: other[k] for k in ("inputTokens", "outputTokens")}
        if "models" in p:
            if not isinstance(p["models"], list) or not all(_id(m) for m in p["models"]):
                return None
            result["models"] = p["models"]
        fields = ("inputTokens", "outputTokens", "cachedInputTokens", "cacheCreationTokens", "reasoningTokens")
    for k in fields:
        if k == "cacheCreationTokens" and p.get(k) is None:
            continue
        if k in p and not (context and k == "maxTokens" and p[k] is None):
            if not _number(p[k]):
                return None
            result[k] = p[k]
    return _json(result)


def _capabilities(snapshot, native, tables):
    for row, p in _rows(native, tables, "provider_sessions"):
        session = _id(row.get("provider_session_id"))
        cap = _obj(_obj(p.get("capabilities")).get("purposeEvidence"))
        if session and session == p.get("id") and _v1(cap):
            snapshot.insert("capabilities", session, _enum(p.get("driver"), DRIVERS),
                    _enum(cap.get("nativeInputs"), ("native_turn", "input_echo", "admitted_message", "unsupported")),
                    _enum(cap.get("childSegments"), ("initial_turn_only", "initial_input_only", "causes_only", "unsupported")),
                    _enum(cap.get("backgroundInventory"), ("observed_causes", "unsupported")),
                    _enum(cap.get("nativeUsageFinality"), ("main_agent_only", "unavailable")))


def _providers(snapshot, native, tables, runs, legacy, segments):
    providers = {}
    for row, p in _rows(native, tables, "provider_threads"):
        pt = _id(row.get("provider_thread_id"))
        # A driver Observer cannot read is still a provider; its turns join no response.
        driver = p.get("driver") if isinstance(p.get("driver"), str) and DRIVER.fullmatch(p["driver"]) else None
        thread = _id(row.get("thread_id"))
        if (not pt or not thread or not driver or not _matches(row, p, ("provider_thread_id", "id"),
                ("thread_id", "appThreadId")) or row.get("driver", driver) != driver
                or row.get("provider_instance_id", p.get("providerInstanceId")) != p.get("providerInstanceId")):
            # Its attempts, turns, native operations and pending tasks are lost.
            snapshot.reject("provider_threads", "invalid_row", pt, thread=row.get("thread_id") or p.get("appThreadId"))
            continue
        providers[pt] = Provider(thread, driver, _id(p.get("providerInstanceId")), _id(p.get("providerSessionId")),
                         _strong(p.get("nativeThreadRef"), driver))
        for segment in map(_obj, _list(p.get("nativeOperations"))):
            if driver in DRIVERS:
                segments.append((thread, pt, None, driver, segment))
                continue
            source = _source(segment.get("source"))
            run = source.get("runId")
            if (source["type"] == "app_run" and runs.get(run) == (thread, _purpose(segment.get("purpose")))
                    and _id(segment.get("id"))):
                snapshot.insert("unsupported_operations", thread, pt, segment["id"], run, driver)
            elif source["type"] == "app_run" and run in runs:
                # Its run and its own declared purpose disagree: keep both tasks unknown.
                snapshot.reject("segments", "unsupported_driver", segment.get("id"), run=run,
                                purpose=segment.get("purpose"))
            else:
                snapshot.reject("segments", "unsupported_driver", segment.get("id"), thread=thread,
                                purpose=segment.get("purpose"))
        for task in map(_obj, _list(p.get("pendingBackgroundTasks"))):
            run = _id(task.get("runId"))
            if run in runs and runs[run][0] == thread and _id(task.get("taskId")):
                _participant(snapshot, run, thread, "pending_background", task["taskId"],
                             child=task.get("childThreadId"), remote={"environmentId": task.get("childEnvironmentId")})
            elif task.get("runId") not in legacy:
                snapshot.reject("pending_background", "invalid_or_dangling", task.get("taskId"),
                                task.get("runId"), thread)
    return providers


def _subagents(snapshot, native, tables, runs, legacy, segments):
    children = {}
    for row, p in _rows(native, tables, "subagents"):
        child = _id(row.get("subagent_id"))
        thread, origin = _id(row.get("thread_id")), _enum(p.get("origin"), ("app_owned", "provider_native"))
        driver = _enum(p.get("driver"), DRIVERS)
        # Any well-formed driver, including "remote" for a child in another
        # environment; only a known driver's native segments are read.
        declared_driver = p.get("driver") if isinstance(p.get("driver"), str) and DRIVER.fullmatch(p["driver"]) else None
        raw_run = row.get("run_id") or p.get("runId")
        if (not child or not thread or not origin or not _matches(row, p, ("subagent_id", "id"),
                ("thread_id", "threadId"), ("origin", "origin"), ("run_id", "runId"))
                or row.get("driver", declared_driver) != declared_driver
                or row.get("child_thread_id") != p.get("childThreadId")):
            snapshot.reject("subagents", "invalid_row", row.get("subagent_id"), raw_run,
                            row.get("thread_id") or p.get("threadId"), p.get("purpose"))
            continue
        run = _id(row["run_id"])
        if not (run in runs and runs[run][0] == thread) and raw_run not in legacy:
            # A child with no run, a missing run or one on another thread.
            snapshot.reject("subagents", "run_unresolved", child, raw_run, thread, p.get("purpose"))
        if run in runs and runs[run][0] == thread:
            remote = _obj(p.get("remoteChild"))
            launch = _obj(remote.get("launch"))
            purpose_launch = _obj(_obj(launch.get("delegatedFrom")).get("purposeLaunch"))
            ref = _purpose(p.get("purpose") or purpose_launch.get("purpose"))[2]
            snapshot.accounting(thread, "child", child, {**p, **launch},
                                task=task_id(snapshot.con, ref) if ref else None,
                                project=ref["repository"] if ref else None,
                                run=run, childThread=_id(p.get("childThreadId")),
                                environment=_id(remote.get("environmentId")),
                                childRun=_id(remote.get("runId")),
                                launchId=_id(remote.get("launchId") or launch.get("launchId") or purpose_launch.get("launchId")))
            _participant(snapshot, run, thread, origin, child, child=p.get("childThreadId"), remote=remote,
                         status=p.get("status"), group=p.get("runGroupId"), declaration=p.get("purpose"))
            completion = _obj(p.get("completionSource"))
            if _id(completion.get("runId")):
                _participant(snapshot, run, thread, "child_completion", child, child=p.get("childThreadId"),
                             remote=remote, child_run=completion["runId"], declaration=completion.get("purpose"))
        for member in map(_obj, _list(_obj(p.get("workflow")).get("agents"))):
            if _number(member.get("index")):
                snapshot.insert("workflow_members", thread, child, member["index"],
                        member["attempt"] if _number(member.get("attempt")) else None,
                        _id(member.get("agentId")), _id(member.get("childThreadId")),
                        _enum(member.get("state"), ("queued", "running", "completed", "failed")),
                        member["totalTokens"] if _number(member.get("totalTokens")) else None)
        if driver and origin == "provider_native":
            children[(thread, child)] = (_id(p.get("childThreadId")), _id(p.get("providerThreadId")))
            for segment in map(_obj, _list(p.get("nativeSegments"))):
                segments.append((thread, child, child, driver, segment))

    return children


def _expected_children(snapshot, native, tables, runs, legacy, *, partial=False):
    # A subagent turn item names the expected child even if its own projection
    # or the remote ledger is missing. Avoid reading unrelated text/tool items.
    # The type column selects: Chromeria writes it and payload_json from one
    # event payload in one statement (ProjectionStore.ts turn-item upsert), so
    # another row type with a subagent payload is not a producer state. Every
    # selected row is validated; an unreadable or other-type payload is rejected.
    where = " WHERE type='subagent'"
    if not partial:
        # The covering (thread_id, type) index can filter before SQLite
        # fetches a payload. A delta already supplies the thread IDs.
        where = f" WHERE rowid IN (SELECT rowid FROM {PROJECTION}turn_items{where})"
    for row, p in _rows(native, tables, "turn_items", where):
        run = _id(row.get("run_id"))
        if (run not in runs or runs[run][0] != row.get("thread_id")
                or not _matches(row, p, ("run_id", "runId"), ("thread_id", "threadId"),
                                ("turn_item_id", "id"), ("type", "type"))
                or not _id(p.get("subagentId"))):
            if row.get("run_id") not in legacy:
                snapshot.reject("turn_items", "invalid_subagent_item", row.get("turn_item_id"),
                                row.get("run_id") or p.get("runId"), row.get("thread_id") or p.get("threadId"))
            continue
        remote = _obj(p.get("remoteChild"))
        _participant(snapshot, run, row["thread_id"], "subagent_item", p["subagentId"],
                     child=p.get("childThreadId"), remote=remote, status=p.get("status"))


def _attempts(snapshot, native, tables, runs, legacy, providers):
    """Mirror run attempts. Returns the valid ones, each raw attempt's run, and
    the valid attempts on a driver Observer cannot read."""
    attempts, owners, unsupported = {}, {}, {}
    for row, p in _rows(native, tables, "run_attempts"):
        aid, run = _id(row.get("attempt_id")), _id(row.get("run_id"))
        owners[row.get("attempt_id")] = row.get("run_id")
        if row.get("run_id") in legacy:
            continue  # Out of scope: an attempt of a legacy run.
        if not aid or run not in runs or row.get("thread_id") != runs[run][0]:
            snapshot.reject("run_attempts", "invalid_or_dangling", row.get("attempt_id"),
                            row.get("run_id") or p.get("runId"), row.get("thread_id"))
            continue
        pt = _id(row.get("provider_thread_id"))
        turn, root = _id(row.get("provider_turn_id")), _id(row.get("root_node_id"))
        provider = providers.get(pt)
        valid = (provider and root and provider.thread == runs[run][0] and provider.instance is not None
                 and p.get("providerInstanceId") == provider.instance
                 and row.get("provider_instance_id", provider.instance) == provider.instance
                 and _matches(row, p, ("attempt_id", "id"), ("run_id", "runId"),
                     ("provider_thread_id", "providerThreadId"), ("provider_turn_id", "providerTurnId"),
                     ("root_node_id", "rootNodeId")))
        key = None
        if valid and provider.driver not in DRIVERS:
            unsupported[aid] = (run, provider.thread, pt, root, turn, provider.driver)
            valid = False
        if valid:
            driver = provider.driver
            sid = _id(p.get("nativeThreadId"))
            if sid:
                key = f"{DRIVERS[driver]}:{sid}"
                snapshot.insert("sessions", run, key)
            attempts[aid] = (run, provider.thread, pt, root, turn, driver, sid, "nativeThreadId" in p)
        snapshot.accounting(runs[run][0], "attempt", aid, p,
                            startedAt=_date(p.get("startedAt")), status=_enum(p.get("status"), STATES))
        snapshot.insert("attempts", aid, run, pt, turn, _enum(p.get("status"), STATES),
                key, provider.session if valid else None)
    return attempts, owners, unsupported


def _grok_call_refs(snapshot, native, tables, turns):
    if not turns:
        return
    columns = {r[1] for r in native.execute("PRAGMA table_info(orchestration_v2_projection_turn_items)")}
    if not {"provider_turn_id", "run_id"} <= columns:
        return
    # Chromeria indexes run_id, not provider_turn_id. Bind both as sets
    # so large histories fit SQLite's variable limit.
    runs = {run for _, run, _, _ in turns.values()}
    where = (" WHERE run_id IN (SELECT value FROM json_each(?))"
             " AND provider_turn_id IN (SELECT value FROM json_each(?))")
    args = (json.dumps(sorted(runs)), json.dumps(list(turns)))
    for row, item in _rows(native, tables, "turn_items", where, args):
        turn = row["provider_turn_id"]
        key, run, thread, pt = turns[turn]
        if (row.get("type") not in {"dynamic_tool", "file_search", "web_search", "command_execution", "file_change"}
                or (row.get("run_id"), row.get("thread_id"), row.get("provider_thread_id")) != (run, thread, pt)
                or not _matches(row, item, ("run_id", "runId"), ("thread_id", "threadId"),
                                ("provider_thread_id", "providerThreadId"), ("provider_turn_id", "providerTurnId"),
                                ("turn_item_id", "id"), ("type", "type"))):
            continue
        call = _strong(item.get("nativeItemRef"), "grok")
        if call:
            snapshot.insert("grok_calls", key, call, turn)


def antigravity_input(payload, sid):
    if payload.get("promptDropped") is True:
        return None
    ref = _obj(payload.get("nativeTurnRef"))
    identity = _id(ref.get("nativeId"))
    if not identity or ref.get("driver") != "antigravity":
        return None
    if ref.get("strength") == "strong" and re.fullmatch(r"step:(0|[1-9][0-9]*)", identity):
        return identity, "turn", "antigravity_user_input"
    # ACP ordinals are not transcript indexes. Resolve against native evidence
    # at read time, since either source can arrive first.
    if ref.get("strength") == "weak" and re.fullmatch(re.escape(sid) + r":turn:[1-9][0-9]*", identity):
        return identity, "turn", "antigravity_acp_turn"


def turn_message(messages, started_at):
    """A steer rebinds the run pointer. Require a unique latest input at turn start."""
    from ..ingest import iso_ts
    if len(messages) == 1:
        return messages[0]
    start = iso_ts(started_at)
    dated = [(iso_ts(dict(m).get("created_at") or json.loads(m["payload_json"]).get("createdAt")), m)
             for m in messages]
    if start is None or any(at is None for at, _ in dated):
        return None
    latest = max((at for at, _ in dated if at <= start), default=None)
    matches = [m for at, m in dated if at == latest]
    return matches[0] if len(matches) == 1 else None


def antigravity_message(native, thread, run, attempt, message):
    """Follow Chromeria's unsentManualContinuationSource, never the resume click."""
    source = run.get("manualContinuationOfRunId")
    if not source:
        return message
    current = native.execute(f"SELECT payload_json FROM {PROJECTION}run_attempts"
                             " WHERE thread_id=? AND attempt_id=?", (thread, attempt)).fetchone()
    if not current:
        return None
    if json.loads(current[0]).get("reason") == "steering_restart":
        return message
    visited = {run.get("id")}
    while _id(source) and source not in visited:
        visited.add(source)
        row = native.execute(f"SELECT payload_json FROM {PROJECTION}runs"
                             " WHERE thread_id=? AND run_id=?", (thread, source)).fetchone()
        if not row:
            return None
        parent = json.loads(row[0])
        accepted = restarted = 0
        for raw, delivery in native.execute(
                f"SELECT a.payload_json,t.payload_json FROM {PROJECTION}run_attempts a"
                f" LEFT JOIN {PROJECTION}provider_turns t ON t.run_attempt_id=a.attempt_id"
                " AND t.thread_id=a.thread_id WHERE a.thread_id=? AND a.run_id=?", (thread, source)):
            data = json.loads(raw)
            ordinal = data.get("attemptOrdinal")
            if type(ordinal) is not int or ordinal < 1:
                return None
            if data.get("reason") == "steering_restart":
                restarted = max(restarted, ordinal)
            if delivery is not None and json.loads(delivery).get("promptDropped") is not True:
                accepted = max(accepted, ordinal)
        # An accepted attempt delivered everything up to that point. A later
        # steering restart can leave a new message waiting on the same run.
        if accepted and accepted >= restarted:
            return None
        if restarted or "manualContinuationOfRunId" not in parent:
            return native.execute(f"SELECT * FROM {PROJECTION}messages WHERE thread_id=?"
                                  " AND run_id=? AND message_id=? AND role='user'",
                                  (thread, source, _id(parent.get("userMessageId")))).fetchone()
        source = parent["manualContinuationOfRunId"]
    return None


def _antigravity_requests(native, thread, run, attempt, turn):
    """The opening request and subsequent messages are distinct inputs to one ACP turn."""
    from ..ingest import iso_ts
    from .antigravity_prompt import stored_hashes
    from .t3 import _prompt_actor_of

    messages = native.execute(
        f"SELECT m.*,r.payload_json AS run_payload FROM {PROJECTION}messages m"
        f" JOIN {PROJECTION}runs r USING(thread_id,run_id)"
        " WHERE m.thread_id=? AND m.run_id=? AND m.role='user'", (thread, run)).fetchall()
    try:
        started_at = turn.get("startedAt")
        first = turn_message(messages, started_at)
        if not first:
            return {}
        payload = json.loads(first["run_payload"])
        message = antigravity_message(native, thread, payload, attempt, first)
        if not message:
            return {}
        text = json.loads(message["payload_json"]).get("text")
        schema = payload.get("outputSchema")
        request = {}
        if isinstance(text, str) and text.strip() and (schema is None or isinstance(schema, dict)):
            request["requestHashes"] = stored_hashes(text, schema)
        start, end = iso_ts(started_at), iso_ts(turn.get("completedAt"))
        steers = []
        for row in messages:
            if row is first or start is None:
                continue
            data = json.loads(row["payload_json"])
            at = iso_ts(dict(row).get("created_at") or data.get("createdAt"))
            text = data.get("text")
            if (at is None or at <= start or (end is not None and at > end)
                    or not isinstance(text, str) or not text.strip()):
                continue
            actor = _prompt_actor_of(data.get("createdBy"), data.get("creationSource"),
                                     payload=data, harness="antigravity")
            steers.append(dict(at=at, actor=actor, hashes=stored_hashes(text)))
        if steers:
            request["steers"] = sorted(steers, key=_json)
        return request
    except (ValueError, TypeError, AttributeError, RecursionError):
        return {}


def _turns(snapshot, native, tables, attempts, owners, legacy, children, unsupported):
    grok_turns = {}
    message_cols = {r[1] for r in native.execute(f"PRAGMA table_info({PROJECTION}messages)")}
    child_threads = {pt for _, pt in children.values() if pt}
    for row, p in _rows(native, tables, "provider_turns"):
        raw_attempt = row.get("run_attempt_id") or p.get("runAttemptId")
        if raw_attempt is None:
            if row.get("provider_thread_id") in child_threads:
                continue  # Out of scope here: a native child thread's turn (see _child_turns).
            snapshot.reject("provider_turns", "attempt_missing", row.get("provider_turn_id"),
                            thread=row.get("thread_id") or p.get("threadId"))
            continue
        owner = owners.get(raw_attempt)
        if owner in legacy:
            continue  # Out of scope: a turn of a legacy run.
        aid = _id(row.get("run_attempt_id"))
        if aid in unsupported:
            run, thread, pt, root, expected, driver = unsupported[aid]
            turn = _id(row.get("provider_turn_id"))
            if (turn and not (expected and turn != expected) and row.get("node_id") == root
                    and row.get("thread_id") == thread and row.get("provider_thread_id") == pt
                    and _matches(row, p, ("node_id", "nodeId"), ("provider_turn_id", "id"),
                                 ("run_attempt_id", "runAttemptId"), ("provider_thread_id", "providerThreadId"))):
                snapshot.accounting(thread, "turn", turn, p, harness=driver,
                                    startedAt=_date(p.get("startedAt")), completedAt=_date(p.get("completedAt")))
                snapshot.insert("unsupported_turns", turn, aid, run, driver, _enum(p.get("status"), STATES))
            else:
                snapshot.reject("provider_turns", "invalid_row", row.get("provider_turn_id"), run, thread)
            continue
        if aid not in attempts:
            # An attempt with no row, an invalid attempt, or a payload-only reference.
            snapshot.reject("provider_turns", "attempt_unresolved", row.get("provider_turn_id"), owner,
                            row.get("thread_id"))
            continue
        run, thread, pt, root, expected, driver, sid, has_destination = attempts[aid]
        turn = _id(row.get("provider_turn_id"))
        if (not turn or (expected and turn != expected) or row.get("node_id") != root
                or row.get("thread_id") != thread or row.get("provider_thread_id") != pt
                or not _matches(row, p, ("node_id", "nodeId"), ("provider_turn_id", "id"),
                    ("run_attempt_id", "runAttemptId"), ("provider_thread_id", "providerThreadId"))):
            snapshot.reject("provider_turns", "invalid_row", row.get("provider_turn_id"), run, thread)
            continue
        # A reusable provider thread's latest cursor cannot locate a historical input.
        turn_sid = _strong(p.get("nativeThreadRef"), driver)
        if "nativeThreadRef" in p and (not turn_sid or (has_destination and turn_sid != sid)):
            sid = None
        else:
            sid = turn_sid or sid
        key = f"{DRIVERS[driver]}:{sid}" if sid else None
        request = {}
        if driver == "antigravity" and {"thread_id", "run_id", "role", "payload_json"} <= message_cols:
            request = _antigravity_requests(native, thread, run, aid, p)
        snapshot.accounting(thread, "turn", turn, p, harness=DRIVERS[driver], **request,
                            startedAt=_date(p.get("startedAt")), completedAt=_date(p.get("completedAt")))
        snapshot.insert("turns", turn, aid, run, key, _enum(p.get("status"), STATES),
                _usage(p.get("turnTokenUsage")), _usage(p.get("tokenUsage"), context=True),
                _response_ids(p.get("nativeResponseIds"), driver), _closure(p.get("usageClosure"), driver))
        if not key:
            continue
        snapshot.insert("sessions", run, key)
        witnesses = set()
        for i in map(_obj, _list(p.get("nativeInputs"))):
            identity = _id(i.get("nativeId"))
            pair = (i.get("kind"), i.get("validation"))
            if identity and _v1(i) and INPUT_TYPES.get(driver) == pair:
                witnesses.add((identity, *pair))
        if driver == "antigravity":
            witness = antigravity_input(p, sid)
            if witness:
                witnesses.add(witness)
        if driver == "grok":
            grok_turns[turn] = (key, run, thread, pt)
            identity = _strong(p.get("nativeTurnRef"), driver)
            if identity and re.fullmatch(r"prompt:(0|[1-9][0-9]{0,15})", identity) and int(identity[7:]) <= MAX_INT:
                witnesses.add((identity, "message", "grok_prompt_index"))
        if p.get("promptDropped") is not True:
            for identity, kind, validation in sorted(witnesses):
                snapshot.insert("inputs", run, key, identity, kind, validation, aid, turn, None)
    _grok_call_refs(snapshot, native, tables, grok_turns)


# Native unresolved reasons are open strings. Only known codes can leave the source.
REASONS = frozenset("""
    workflow_member_native_input_boundary_missing owning_child_segment_unresolved
    owning_child_call_missing native_start_call_missing native_start_call_not_observed
    child_native_input_boundary_missing claude_resume_response_boundary_missing
    background_start_call_not_observed background_native_usage_boundary_unavailable
    background_start_not_observed codex_owning_child_turn_unresolved awaiting_initial_native_child_turn
    codex_resume_response_boundary_missing opencode_child_resume_boundary_missing
    awaiting_initial_native_child_input
""".split())


def _source(value):
    s = _obj(value)
    kind = s.get("type")
    if kind in ("app_run", "native_segment"):
        keys = ("threadId", "runId") if kind == "app_run" else ("threadId", "subagentId", "segmentId")
        if all(_id(s.get(k)) for k in keys):
            return {"type": kind, **{k: s[k] for k in keys}}
    return {"type": "unresolved", "reason": _enum(s.get("reason"), REASONS) or "unknown"}


def _boundary(value):
    b = _obj(value)
    if b.get("state") == "native_turns":
        turns = _list(b.get("nativeTurnIds"))
        if turns and all(_id(t) for t in turns):
            return dict(state="native_turns", nativeTurnIds=turns)
    if b.get("state") == "native_input" and _id(b.get("nativeInputId")):
        return dict(state="native_input", nativeInputId=b["nativeInputId"])
    return {"state": "unresolved", "reason": _enum(b.get("reason"), REASONS) or "unknown"}


def _segments(snapshot, rows, runs, children):
    child_boundaries = {}
    # An enclosing subagent's runId names its original launch. Each segment
    # carries its own initiating run or earlier segment, including on resume.
    segments = {}
    for thread, owner, subagent, driver, p in rows:
        sid, operation, segment = (_id(p.get(k)) for k in ("nativeSessionId", "nativeOperationId", "id"))
        kind = _enum(p.get("kind"), ("start", "resume", "workflow_member", "background"))
        if not (_v1(p) and sid and operation and segment and kind and p.get("usageFinality") == "unreconciled"
                and p.get("status") in ("running", "ended", "roster_absent", "interrupted", "unknown")):
            snapshot.reject("segments", "invalid_segment", p.get("id"), thread=thread, purpose=p.get("purpose"))
            continue
        key = thread, owner, segment
        data = Segment(subagent, driver, sid, operation, kind, p, _source(p.get("source")),
                _purpose(p.get("purpose")), _boundary(p.get("boundary")))
        # Conflicting copies of one initiating operation cannot prove inputs.
        if key in segments and segments[key] != data:
            segments[key] = None
        else:
            segments[key] = data

    def destination(run, session):
        return snapshot.con.execute(
            "SELECT 1 FROM t3_source_sessions WHERE source_path=? AND run_id=? AND session_key=?",
            (snapshot.path, run, session)).fetchone()
    resolved = {}
    # Resolve exact predecessor edges independent of projection table order.
    # Unresolved edges, cycles, crossed scopes and crossed sessions stay gaps.
    pending = {k for k, v in segments.items() if v}
    while pending:
        done = set()
        for key in pending:
            subagent, driver, sid, op, kind, p, source, purpose, boundary = segments[key]
            if purpose == INVALID:
                continue
            if source["type"] == "app_run":
                run = source["runId"]
                if (runs.get(run) != (source["threadId"], purpose)
                        or not destination(run, f"{DRIVERS[driver]}:{sid}")):
                    continue
            elif source["type"] == "native_segment":
                parent = source["threadId"], source["subagentId"], source["segmentId"]
                run = resolved.get(parent)
                if run is None:
                    continue
                parent_data = segments[parent]
                if (not parent_data.subagent or parent_data.driver != driver
                        or parent_data.payload.get("nativeChildId") != sid
                        or parent_data.purpose != purpose or parent_data.boundary["state"] == "unresolved"):
                    continue
            else:
                continue
            resolved[key] = run
            done.add(key)
        if not done:
            break
        pending -= done

    for key, data in segments.items():
        thread, owner, segment = key
        if data is None:
            snapshot.reject("segments", "conflicting_copies", segment, thread=thread)
            continue
        subagent, driver, sid, operation, kind, p, source, purpose, boundary = data
        if purpose == INVALID:
            # Mirrored, but no task or run can own it.
            snapshot.reject("segments", "invalid_purpose", segment, thread=thread, purpose=p.get("purpose"))
        child = _id(p.get("nativeChildId"))
        run = resolved.get(key)
        ref = purpose[2]
        snapshot.insert("segments", owner, thread, segment, subagent, run,
                snapshot.task(ref) if ref else None,
                kind, driver, sid, operation, child, _json(source), _json(boundary),
                _enum(p.get("status"), ("running", "ended", "roster_absent", "interrupted", "unknown")),
                _enum(p.get("usageFinality"), ("unreconciled",)),
                _json([i for i in _list(p.get("noticeIds")) if _id(i)]),
                _json([i for i in _list(p.get("wakeDispositions")) if i in (
                    "offered", "consumed_in_active", "dropped_disabled", "dropped_restart", "duplicate")]),
                _json(purpose[3]), _date(p.get("observedAt")))
        if not (run and subagent and child and kind != "background"):
            continue
        if driver not in ("codex", "opencode"):
            continue
        child_key = f"{DRIVERS[driver]}:{child}"
        snapshot.insert("sessions", run, child_key)
        # Current native contracts certify only Codex child turn boundaries
        # and OpenCode child input boundaries. Claude task ids are reusable.
        if driver == "codex" and boundary["state"] == "native_turns":
            ids = boundary["nativeTurnIds"]
            input_kind = "turn"
        elif driver == "opencode" and boundary["state"] == "native_input":
            ids = [boundary["nativeInputId"]]
            input_kind = "message"
        else:
            continue
        child_thread, child_pt = children[(thread, subagent)]
        for identity in sorted(set(ids)):
            snapshot.insert("inputs", run, child_key, identity, input_kind,
                    "segment_" + boundary["state"], None, None, segment)
            if child_thread and child_pt:
                lookup = (child_thread, child_pt, driver, child, identity)
                child_boundaries.setdefault(lookup, set()).add((run, segment))
    return child_boundaries


def _child_turns(snapshot, native, tables, boundaries, providers):
    if not boundaries:
        return
    for row, p in _rows(native, tables, "provider_turns", " WHERE run_attempt_id IS NULL"):
        pt, turn = _id(row.get("provider_thread_id")), _id(row.get("provider_turn_id"))
        provider = providers.get(pt)
        if (not turn or not provider or provider.thread != row.get("thread_id")
                or not _matches(row, p, ("provider_turn_id", "id"), ("node_id", "nodeId"),
                                ("provider_thread_id", "providerThreadId"), ("run_attempt_id", "runAttemptId"))):
            continue
        thread, driver, _, _, provider_sid = provider
        sid = _strong(p["nativeThreadRef"], driver) if "nativeThreadRef" in p else provider_sid
        for i in map(_obj, _list(p.get("nativeInputs"))):
            native_id = _id(i.get("nativeId"))
            if not native_id or not _v1(i) or (i.get("kind"), i.get("validation")) != INPUT_TYPES.get(driver):
                continue
            for run, segment in boundaries.get((thread, pt, driver, sid, native_id), ()):
                snapshot.accounting(thread, "turn", turn, p, harness=DRIVERS[driver],
                                    childInput=native_id, startedAt=_date(p.get("startedAt")),
                                    completedAt=_date(p.get("completedAt")))
                snapshot.insert("child_turns", run, segment, turn, f"{DRIVERS[driver]}:{sid}",
                        _enum(p.get("status"), STATES), _usage(p.get("turnTokenUsage")),
                        _usage(p.get("tokenUsage"), context=True))


# In a snapshot the primary key identifies the native object. Across snapshots
# an object's immutable coordinates must agree. Different mutable readings
# leave that field unknown until the snapshots agree again.
MUTABLE = {
    "accounting": {"data"},
    "runs": {"status", "active_attempt_id", "never_ran"},
    "attempts": {"status"},
    "turns": {"status", "usage_json", "context_usage_json", "native_response_ids_json", "usage_closure_json"},
    "unsupported_turns": {"status"},
    "segments": {"status", "observed_at", "notice_ids_json", "wake_dispositions_json"},
    "child_turns": {"status", "usage_json", "context_usage_json"},
}


def _source_tables(con, path):
    for table, columns in TABLES.items():
        mirror, source = f"t3_purpose_{table}", f"t3_source_{table}"
        con.execute(f"CREATE TABLE IF NOT EXISTS {mirror} ({columns})")
        for name in ADDED.get(table, ()):
            for target in (mirror, source):
                if db._has_table(con, target) and name not in {
                        r[1] for r in con.execute(f"PRAGMA table_info({target})")}:
                    con.execute(f"ALTER TABLE {target} ADD COLUMN {name} TEXT")
        if not db._has_table(con, source):
            con.execute(f"CREATE TABLE {source} AS SELECT CAST(NULL AS TEXT) AS source_path,"
                        f" * FROM {mirror} WHERE 0")
            if table != "classes":  # t3_source_classes_run leads with the path
                con.execute(f"CREATE INDEX {source}_path ON {source}(source_path)")


def _run_record(con):
    """Create the run record and seed it from the runs the ledger already mirrors.

    Seeding runs before this refresh replaces its source's rows, so a ledger
    written by 1.7.0 still knows the runs it mirrored. A record from an
    unreleased earlier head, without classes, is rebuilt from the same rows.
    """
    if db._has_table(con, "t3_seen_runs") and "class" not in {
            r[1] for r in con.execute("PRAGMA table_info(t3_seen_runs)")}:
        con.execute("DROP TABLE t3_seen_runs")
    con.execute("CREATE TABLE IF NOT EXISTS t3_seen_runs(source_path TEXT NOT NULL, run_id TEXT NOT NULL,"
                " thread_id TEXT, class TEXT NOT NULL, task_id TEXT, PRIMARY KEY(source_path,run_id))")
    con.execute("CREATE INDEX IF NOT EXISTS t3_source_classes_run ON t3_source_classes(source_path,run_id)")
    # Every run a source path mirrors has a current class, including paths
    # this code has not refreshed yet (retained or rotated sources): their
    # classes come from the runs they mirror.
    con.execute("""INSERT INTO t3_source_classes SELECT r.source_path,r.run_id,r.thread_id,
        CASE WHEN r.scope='single' AND r.task_id IS NOT NULL THEN 'task' WHEN r.scope='unscoped' THEN 'unscoped'
        ELSE 'invalid' END, CASE WHEN r.scope='single' THEN r.task_id
        ELSE (SELECT s.task_id FROM t3_seen_runs s WHERE s.source_path=r.source_path AND s.run_id=r.run_id
              AND s.class='invalid') END FROM t3_source_runs r
        WHERE NOT EXISTS (SELECT 1 FROM t3_source_classes c WHERE c.source_path=r.source_path
        AND c.run_id=r.run_id)""")
    con.execute("INSERT OR IGNORE INTO t3_seen_runs SELECT source_path,run_id,thread_id,class,task_id"
                " FROM t3_source_classes")
    con.execute("""INSERT OR IGNORE INTO t3_seen_runs SELECT source_path,run_id,thread_id,
        CASE WHEN scope='single' AND task_id IS NOT NULL THEN 'task' WHEN scope='unscoped' THEN 'unscoped'
        ELSE 'invalid' END, CASE WHEN scope='single' THEN task_id END FROM t3_source_runs""")


def _heal_invalid_runs(con, path):
    """Let a run recorded invalid take the class it parses as now, while present.

    The only change the record ever gets. Chromeria refuses to change a run's
    purpose once the run exists, so a run that was invalid and now parses
    can only have changed because Observer's parser learned its variant. A
    stored task reference must agree with the class it heals to; otherwise
    the disagreement stays and is a conflict for both tasks.
    """
    con.execute("""UPDATE t3_seen_runs AS s SET class=c.class, task_id=c.task_id
        FROM t3_source_classes c WHERE s.source_path=? AND c.source_path=s.source_path
        AND c.run_id=s.run_id AND s.class='invalid' AND c.class IN ('task','unscoped')
        AND (s.task_id IS NULL OR (c.class='task' AND c.task_id=s.task_id))""", (path,))


def _clear_source(con, path):
    for table in TABLES:
        con.execute(f"DELETE FROM t3_source_{table} WHERE source_path=?", (path,))


def _materialize(con, table, after=None):
    mirror, source = f"t3_purpose_{table}", f"t3_source_{table}"
    info = con.execute(f"PRAGMA table_info({mirror})").fetchall()
    names = [row["name"] for row in info]
    keys = [row["name"] for row in info if row["pk"]]
    mutable = MUTABLE.get(table, set())
    if after is None:
        con.execute(f"DELETE FROM {mirror}")
    else:
        source += f" WHERE rowid > {after}"
    if not keys:
        con.execute(f"INSERT INTO {mirror} SELECT DISTINCT {','.join(names)} FROM {source}")
        return

    def agreed(name):
        # COUNT ignores NULL. Missing and present values also disagree.
        return (f"CASE WHEN count({name})=count(*) AND min({name})=max({name})"
                f" THEN min({name}) END" if name in mutable else name)

    immutable = [name for name in names if name not in mutable and name not in keys]
    having = (f" HAVING count(DISTINCT json_array({','.join(immutable)}))=1" if immutable else "")
    con.execute(f"INSERT INTO {mirror} SELECT {','.join(map(agreed, names))}"
                f" FROM {source} GROUP BY {','.join(keys)}{having}")


def _reject_disputed_copies(con):
    # A row whose copies disagree on immutable coordinates has no mirror row.
    # It is rejected with the references its copies carry, never absent.
    for table, keys, run, thread, task in (
            ("runs", ("run_id",), "run_id", "thread_id", "task_id"),
            ("attempts", ("attempt_id",), "run_id", "NULL", "NULL"),
            ("turns", ("provider_turn_id",), "run_id", "NULL", "NULL"),
            ("segments", ("thread_id", "owner_id", "segment_id"), "run_id", "thread_id", "task_id")):
        cols = ",".join(keys)
        con.execute(f"""INSERT INTO t3_purpose_rejects SELECT DISTINCT s.source_path,?,'conflicting_copies',
            s.{keys[-1]},s.{run},{'s.' + thread if thread != 'NULL' else 'NULL'},{'s.' + task if task != 'NULL' else 'NULL'}
            FROM t3_source_{table} s WHERE ({cols}) NOT IN (SELECT {cols} FROM t3_purpose_{table})""", (table,))


def _exclude_disputed_inputs(con):
    # Inputs are parsed under source-local parents. Withhold the native input
    # on every path if one parent key has contradictory immutable coordinates.
    # This also prevents a different claimant from winning by elimination.
    con.execute("""WITH disputed_segment_runs AS (
        -- A nested segment can inherit the disputed segment as a predecessor.
        SELECT s.run_id FROM t3_source_segments s LEFT JOIN t3_purpose_segments t
        USING(thread_id,owner_id,segment_id) WHERE t.owner_id IS NULL
    ), turn_sources AS (
        SELECT provider_turn_id,count(DISTINCT source_path) AS copies
        FROM t3_source_turns GROUP BY provider_turn_id
    ), disputed_inputs AS (
        SELECT i.session_key,i.native_id FROM t3_source_inputs i
        LEFT JOIN t3_purpose_runs r ON r.run_id=i.run_id
        LEFT JOIN t3_purpose_attempts a ON a.attempt_id=i.attempt_id
        LEFT JOIN t3_purpose_turns t ON t.provider_turn_id=i.provider_turn_id
        WHERE r.run_id IS NULL OR (i.attempt_id IS NOT NULL AND a.attempt_id IS NULL)
           OR (i.provider_turn_id IS NOT NULL AND t.provider_turn_id IS NULL)
           OR (i.segment_id IS NOT NULL AND i.run_id IN disputed_segment_runs)
        UNION
        -- Only source-local turn/input joins can witness a response. In
        -- particular a Grok call in one copy cannot borrow another copy's
        -- prompt index when its own turn has no such index.
        SELECT i.session_key,i.native_id FROM t3_source_inputs i JOIN turn_sources USING(provider_turn_id)
        GROUP BY i.session_key,i.native_id,i.provider_turn_id
        HAVING count(DISTINCT i.source_path)<copies
    )
    DELETE FROM t3_purpose_inputs WHERE (session_key,native_id) IN disputed_inputs""")


def refresh(con, native, tables, *, full=False, deleted=()):
    """Replace one source and publish the consensus under the caller's savepoint."""
    path = native.execute("PRAGMA database_list").fetchone()[2]
    _source_tables(con, path)
    con.execute("CREATE INDEX IF NOT EXISTS t3_source_runs_task ON t3_source_runs(task_id,run_id)")
    con.execute("CREATE INDEX IF NOT EXISTS t3_source_inputs_session ON t3_source_inputs(session_key,native_id)")
    snapshot = Snapshot(con, path)
    con.execute("CREATE INDEX IF NOT EXISTS t3_purpose_runs_task ON t3_purpose_runs(task_id)")
    con.execute("CREATE INDEX IF NOT EXISTS t3_purpose_inputs_native"
                " ON t3_purpose_inputs(session_key,native_id)")
    db.index_t3_purpose(con)
    con.execute("CREATE INDEX IF NOT EXISTS t3_purpose_inputs_run ON t3_purpose_inputs(run_id)")
    # Record the runs already mirrored, then replace this source.
    threads = t3_delta.changed_threads(con, native, tables, path, full, deleted)
    if threads == set():
        return threads
    t3_delta.prepare(con, COLUMNS)
    limits = t3_delta.clear(con, native, COLUMNS, threads, path) if threads else None
    if limits:
        t3_delta.restrict(native, threads)
    else:
        _run_record(con)
        _clear_source(con, path)
    aware = _deliveries(snapshot, native, tables)
    runs, legacy = _runs(snapshot, native, tables)
    if not limits:
        _heal_invalid_runs(con, path)
    if runs or limits:
        for table in COMPLETENESS_TABLES:
            if PROJECTION + table not in tables:
                # A table that is not there proves nothing; it keeps every task of the source unknown.
                snapshot.reject(table, "table_missing")
        _capabilities(snapshot, native, tables)
        segments = []
        providers = _providers(snapshot, native, tables, runs, legacy, segments)
        attempts, owners, unsupported = _attempts(snapshot, native, tables, runs, legacy, providers)
        children = _subagents(snapshot, native, tables, runs, legacy, segments)
        _turns(snapshot, native, tables, attempts, owners, legacy, children, unsupported)
        _expected_children(snapshot, native, tables, runs, legacy, partial=bool(limits))
        boundaries = _segments(snapshot, segments, runs, children)
        _child_turns(snapshot, native, tables, boundaries, providers)
    con.execute("CREATE TABLE IF NOT EXISTS t3_source_aware_threads("
                "source_path TEXT, thread_id TEXT, PRIMARY KEY(source_path,thread_id))")
    if limits:
        t3_delta.restore(native)
    else:
        con.execute("DELETE FROM t3_source_aware_threads WHERE source_path=?", (path,))
    con.executemany("INSERT INTO t3_source_aware_threads VALUES(?,?)", ((path, t) for t in aware))
    for table in TABLES:
        _materialize(con, table, limits[table] if limits else None)
    if not limits:
        _reject_disputed_copies(con)
        _exclude_disputed_inputs(con)
    return threads if limits else None


def aware_threads(con, scope=None):
    where = "" if scope is None else " WHERE thread_id IN t3_scope"
    return {r[0] for table in ("aware_threads", "runs", "deliveries")
            for r in con.execute(f"SELECT thread_id FROM t3_source_{table}" + where)}
