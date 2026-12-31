"""Judge interventions: where someone acted on an agent in a main session.

Observer runs no model. It selects interventions deterministically, gives an
outside judge (an LLM) each one in context from the native logs, and
stores the judge's verdicts (agent_observer/verdicts.py). An intervention is one
of:

- prompt: a genuine user message (`sub:<user message native id>`);
- interrupt: an interrupt user message, or a Codex `turn_aborted` event
  (`ev:<session_key>/<family>/<native id>`);
- rejection: a denied permission that a person decided: Claude's
  `user-rejected`, or a denial without a kind on another harness.

Hook and rule denials (Claude `permission-rule`) and auto-mode blocks are
policy, never interventions; they are counted separately.

`created_by` says who acted, from evidence only: `user`, `agent` or
`unknown`. Chromeria turn and prompt origins outrank the session's
entrypoint; nothing is guessed.

Intervention text and context are read on request and never stored; secrets
are redacted on the way out.
"""

from __future__ import annotations

import datetime
import json
import re
import sqlite3
from pathlib import Path

from . import codex_order, db, lookup, privacy
from .ingest import iso_ts, text_hash
from .intervention_evidence import HANDOFF_END, HANDOFF_MARKER, restart_message

KINDS = ("prompt", "interrupt", "rejection")
CREATED_BY = ("user", "agent", "unknown")
# Origins whose corrections count toward the Objective (user decision,
# 2026-10-12): a person's and another agent's. Unknown stays out.
COUNTED = ("user", "agent")
# Session entrypoints that prove who typed: a terminal or desktop app is a
# person, a headless run is an agent.
INTERACTIVE_ENTRYPOINTS = frozenset({"cli", "Codex Desktop", "codex-tui"})
HEADLESS_ENTRYPOINTS = frozenset({"sdk-cli", "codex_exec"})
POLICY_DENIALS = {"permission-rule": "hook_or_rule",
                  "automode-blocked": "automode"}
DENIED = ("denied", "deny")
# Context window: whole turns before and after the intervention, and at most
# DEFAULT_ITEMS agent messages and tool calls per turn. Judges vary these
# to measure accuracy against context size.
DEFAULT_TURNS_BEFORE = 1
DEFAULT_TURNS_AFTER = 1
DEFAULT_ITEMS = 8
DEFAULT_CHARS = 2000
# The person's own words (intervention, previous and next prompt) get a separate,
# larger limit: a judge must never lose them to the context limit.
DEFAULT_TEXT_CHARS = 20000


def iso_to_ts(value):
    return iso_ts(value)


def _iso(ts) -> str | None:
    if ts is None:
        return None
    return datetime.datetime.fromtimestamp(
        ts, datetime.timezone.utc).isoformat().replace("+00:00", "Z")


class _Evidence:
    """Chromeria origin evidence and thread positions, loaded once per call."""

    def __init__(self, con: sqlite3.Connection):
        self.con = con
        self.antigravity = {}
        self.has_purpose = bool(self._rows(con, "SELECT 1 FROM t3_purpose_inputs LIMIT 1"))
        self.turns = self._pairs(
            con, "SELECT message_id, actor_kind FROM t3_turn_origins")
        self.prompts = {(r[0], r[1]): r[2] for r in self._rows(
            con, "SELECT session_key, native_id, actor_kind FROM t3_native_prompt_origins")}
        self.restricted_origins = {r[0] for r in self._rows(
            con, "SELECT native_id FROM claude_native_kinds WHERE origin_allowed=0")}
        self.native = {r[0]: (r[1], r[2], r[3]) for r in self._rows(
            con, "SELECT native_id,transport_kind,actor_kind,actor_reason"
                 " FROM intervention_prompt_evidence")}
        self.related: dict[str, list[str]] = {}
        self.grouped: dict[str, str] = {}
        self._group_steers(con)
        # Thread position: root (a top-level thread a person opened),
        # launched (top-level, opened by an agent or without evidence), or
        # child. A session seen in several threads takes the least
        # person-like position.
        self.threads: dict[str, str] = {}
        rank = {"root": 0, "launched": 1, "child": 2}
        # A ledger synced before opened_by existed reads every top-level
        # thread as launched (no evidence), never as person-opened.
        opened = "opened_by" if "opened_by" in {
            r[1] for r in self._rows(con, "PRAGMA table_info(t3_threads)")} \
            else "NULL"
        for session, position in self._rows(
                con, "SELECT native_session,"
                     " CASE WHEN thread_id != root_thread_id THEN 'child'"
                     f" WHEN {opened} = 'client' THEN 'root'"
                     " ELSE 'launched' END FROM t3_threads"):
            if rank[position] >= rank.get(self.threads.get(session), -1):
                self.threads[session] = position

    def _group_steers(self, con):
        # The next substantive native input after Claude's interrupt marker
        # must be an explicit T3 steer. Same-source positions establish the
        # link; proximity alone must never turn a real refusal into a steer.
        steer_ids = [nid for nid, info in self.native.items() if info[0] == 'steer']
        if not steer_ids:
            return
        source_ids = [r[0] for r in con.execute(
            "SELECT DISTINCT source_id FROM user_messages"
            " WHERE native_id IN (SELECT value FROM json_each(?)) AND source_id IS NOT NULL",
            (json.dumps(steer_ids),))]
        if not source_ids:
            return
        previous = {}
        for row in con.execute(
                "SELECT native_id,source_id,session_key,ordinal_num,kind,ts"
                " FROM user_messages"
                " WHERE source_id IN (SELECT value FROM json_each(?))"
                " AND kind NOT IN ('scaffolding','command')"
                " ORDER BY source_id,ordinal_num",
                (json.dumps(source_ids),)):
            prior = previous.get(row['source_id'])
            previous[row['source_id']] = row
            if self.native.get(row['native_id'], (None,))[0] != 'steer' or prior is None \
                    or row['source_id'] is None or row['ordinal_num'] is None \
                    or prior['ordinal_num'] is None or prior['kind'] != 'interrupt' \
                    or prior['session_key'] != row['session_key']:
                continue
            canonical = 'sub:' + row['native_id']
            related = ['sub:' + prior['native_id']]
            for event in con.execute(
                    "SELECT session_key,native_id FROM events WHERE source_id=?"
                    " AND session_key=? AND family='permission' AND status IN ('denied','deny')"
                    " AND json_extract(detail_json,'$.denial')='user-rejected'"
                    " AND ? - ts BETWEEN 0 AND 1.0 AND ordinal_num < ?",
                    (row['source_id'], row['session_key'], prior['ts'], prior['ordinal_num'])):
                related.append(f"ev:{event['session_key']}/permission/{event['native_id']}")
            self.related[canonical] = related
            self.grouped.update((identity, canonical) for identity in related)

    @staticmethod
    def _rows(con, sql) -> list:
        try:
            return con.execute(sql).fetchall()
        except sqlite3.OperationalError:
            return []  # a ledger never synced with T3 has no mirror tables

    def _pairs(self, con, sql) -> dict:
        return {r[0]: r[1] for r in self._rows(con, sql)}

    def thread(self, session_native) -> str:
        return self.threads.get(session_native, "none")

    def prompt_actor(self, harness, native_id, session_native, turn_id):
        actor = None
        if harness == "claude":
            actor = self.turns.get(native_id.partition(":")[2])
            # Claude inputs keep the preceding conversational turn even
            # when their own UUID has no origin. It is not author evidence.
            turn_id = None
        actors = {self.prompts.get((f"{harness}:{session_native}", identity))
                  for identity in (native_id, turn_id)} - {None}
        if harness == "antigravity" and self.has_purpose:
            from . import outcome
            key = f"{harness}:{session_native}"
            if key not in self.antigravity:
                self.antigravity[key] = {
                    f"{key}:{step}": sender
                    for steps in outcome.antigravity_steps(self.con, key).values()
                    for step, sender in steps.items()}
            sender = self.antigravity[key].get(native_id)
            if sender:
                actors.add(sender)
        return actor or (next(iter(actors)) if len(actors) == 1 else None)

    def origin_restricted(self, harness, native_id) -> bool:
        """Claude sidechain and scaffolding rows stay uncounted.

        A server origin would otherwise admit the synthetic row as another
        agent's message. Ordinary SDK messages keep origin_allowed and
        still count."""
        return harness == "claude" and native_id in self.restricted_origins


def _created_by(kind: str, actor, entrypoint, thread: str, denial=None) -> str:
    if actor == "client":
        return "user"
    if actor == "server":
        return "agent"
    if entrypoint in HEADLESS_ENTRYPOINTS:
        return "agent"
    if kind != "prompt" and thread in ("child", "launched"):
        # An agent can stop a thread it spawned or launched, or answer its
        # pending request, so a stop or refusal there is no evidence of a
        # person.
        return "unknown"
    if kind == "rejection" and denial == "user-rejected":
        return "user"
    if entrypoint in INTERACTIVE_ENTRYPOINTS:
        return "user"
    if kind != "prompt" and thread == "root":
        # A stop in a thread a person opened is that person's.
        return "user"
    return "unknown"


_SESSION_COLS = ("s.harness, s.native_id AS session_native, s.project_dir,"
                 " s.entrypoint, s.session_key")


def _scope(harness=None, project=None, attrs=None) -> tuple[str, list]:
    where = ["(s.role IS NULL OR s.role != 'subagent')"]
    args: list = []
    if harness:
        where.append("s.harness = ?")
        args.append(harness)
    if project:
        where.append("s.project_dir LIKE ?")
        args.append(f"%{project}%")
    for name, value in sorted((attrs or {}).items()):
        where.append("EXISTS (SELECT 1 FROM session_attributes a WHERE"
                     " a.session_key = s.session_key AND a.name = ?"
                     " AND a.value = ?)")
        args += [name, value]
    return " AND ".join(where), args


def _base(row, intervention_id: str, kind: str, ts, created_by: str, thread: str) -> dict:
    out = {"id": intervention_id, "kind": kind, "created_by": created_by, "thread": thread,
           "ts": ts, "at": _iso(ts), "session": row["session_key"],
           "harness": row["harness"], "project": row["project_dir"]}
    if created_by == 'unknown':
        out['actor_reason'] = 'actor_evidence_missing'
    return out


def _from_submission(row, ev: _Evidence) -> dict | None:
    """An intervention for a genuine prompt, an interrupt, or a message another
    agent sent (a synthetic user message Chromeria records as agent-sent);
    None for other synthetic input such as reminders."""
    transport, sender, reason = ev.native.get(
        row['native_id'], (None, None, 'origin_evidence_not_imported'))
    kind = "interrupt" if row["kind"] == "interrupt" or transport == 'steer' else "prompt"
    thread = ev.thread(row["session_native"])
    identity = row["native_id"]
    if row["harness"] == "claude":
        from .adapters.claude import prompt_native_id
        identity = prompt_native_id(row)
    actor = ev.prompt_actor(row["harness"], identity,
                            row["session_native"], row["turn_id"]) or sender \
        if kind == "prompt" or transport == 'steer' else None
    if transport == 'completion':
        # A complete notice contains no user instruction. Codex can attach
        # its preceding human turn id to this separate system input.
        actor = sender
    if transport == 'server_envelope':
        # A known server/agent envelope is never user-authored. Keep an
        # explicit Chromeria server origin as agent; otherwise stay unknown
        # instead of trusting a preceding human turn id or interactive entrypoint.
        actor = 'server' if actor == 'server' else None
    if row["kind"] == "synthetic" and (
            actor != "server" or ev.origin_restricted(row["harness"], row["native_id"])):
        return None
    created_by = "unknown" if (row["kind"] == "unknown" or transport == "server_envelope") and not actor \
        else _created_by(kind, actor, row["entrypoint"], thread)
    out = _base(row, f"sub:{row['native_id']}", kind, row["ts"], created_by, thread)
    if created_by == 'unknown':
        out['actor_reason'] = reason
    if out['id'] in ev.related:
        out['related_ids'] = ev.related[out['id']]
    return out


def _denial(row):
    try:
        return (json.loads(row["detail_json"] or "{}") or {}).get("denial")
    except (ValueError, AttributeError):
        return None


def _event_kind(row) -> str | None:
    """interrupt, rejection, policy:<bucket>, or None for no intervention."""
    if row["family"] == "lifecycle":
        return "interrupt"
    denial = _denial(row)
    if denial in POLICY_DENIALS:
        return "policy:" + POLICY_DENIALS[denial]
    if denial == "user-rejected" or (denial is None
                                     and row["harness"] != "claude"):
        return "rejection"
    return None  # `interrupted` is counted from the interrupt itself


def _from_event(row, ev: _Evidence, kind: str) -> dict:
    thread = ev.thread(row["session_native"])
    intervention = _base(row, f"ev:{row['session_key']}/{row['family']}/"
                        f"{row['native_id']}", kind, row["ts"],
                   _created_by(kind, None, row["entrypoint"], thread,
                           _denial(row)), thread)
    if kind == "rejection":
        intervention["tool"] = row["name"]
    return intervention


_SUB_KINDS = "('genuine', 'interrupt', 'synthetic', 'unknown')"
_SUB_SQL = ("SELECT u.native_id, u.alias_id, u.kind, u.ts, u.turn_id, u.ordinal_num,"
            " u.source_id,"
            f" {_SESSION_COLS} FROM user_messages u"
            " JOIN sessions s ON s.session_key = u.session_key")
_EVENT_SQL = ("SELECT e.id, e.family, e.name, e.native_id, e.ts,"
              f" e.detail_json, {_SESSION_COLS} FROM events e"
              " JOIN sessions s ON s.session_key = e.session_key")
_EVENT_WHERE = ("((e.family = 'lifecycle' AND e.name IN ('turn_aborted','turn_ended')"
                " AND e.status IN ('cancelled','interrupted')) OR (e.family = 'permission'"
                f" AND e.status IN ({','.join(repr(d) for d in DENIED)})))")


# Claude writes a rejected tool call twice: the user-rejected denial and,
# within the same second, an interrupt submission. One act, one intervention.
_ECHO_SQL = (
    "SELECT u.native_id FROM user_messages u JOIN events e"
    " ON e.session_key = u.session_key AND e.family = 'permission'"
    f" AND e.status IN ({','.join(repr(d) for d in DENIED)})"
    " AND json_extract(e.detail_json, '$.denial') = 'user-rejected'"
    " AND u.ts - e.ts BETWEEN 0 AND 1.0"
    " WHERE u.kind = 'interrupt'")


def _echoes(con, session_key=None, *, since=None, until=None) -> set:
    sql, args = _ECHO_SQL, []
    if session_key:
        sql += " AND u.session_key = ?"
        args.append(session_key)
    if since is not None:
        sql += " AND COALESCE(u.ts, 0) >= ?"
        args.append(since)
    if until is not None:
        sql += " AND COALESCE(u.ts, 0) < ?"
        args.append(until)
    return {r[0] for r in con.execute(sql, args)}


def _period_sql(col: str, since, until) -> tuple[str, list]:
    clauses, args = [], []
    if since is not None:
        clauses.append(f"COALESCE({col}, 0) >= ?")
        args.append(since)
    if until is not None:
        clauses.append(f"COALESCE({col}, 0) < ?")
        args.append(until)
    return (" AND " + " AND ".join(clauses)) if clauses else "", args


def _all(con, harness=None, project=None, attrs=None, *, since=None, until=None):
    """(interventions, policy denial rows) in scope, optionally bounded by period."""
    ev = _Evidence(con)
    where, args = _scope(harness, project, attrs)
    sub_period, sub_pargs = _period_sql("u.ts", since, until)
    ev_period, ev_pargs = _period_sql("e.ts", since, until)
    found, policy = [], []
    echoes = _echoes(con, since=since, until=until)
    pending_prompts = []
    for row in con.execute(f"{_SUB_SQL} WHERE u.kind IN {_SUB_KINDS}"
                           f" AND {where}{sub_period}", args + sub_pargs):
        intervention = None if row["native_id"] in echoes or 'sub:' + row['native_id'] in ev.grouped \
            else _from_submission(row, ev)
        if intervention is not None:
            if intervention["kind"] == "prompt":
                pending_prompts.append((intervention, row))
            else:
                intervention["opening"] = False
                found.append(intervention)
    if pending_prompts:
        first = _first_activity(con, session_keys={m["session"] for m, _ in pending_prompts})
        for intervention, row in pending_prompts:
            found.append(_mark_opening(intervention, first, row))
    for row in con.execute(f"{_EVENT_SQL} WHERE {_EVENT_WHERE} AND {where}{ev_period}",
                           args + ev_pargs):
        if f"ev:{row['session_key']}/{row['family']}/{row['native_id']}" in ev.grouped:
            continue
        kind = _event_kind(row)
        if kind is None:
            continue
        if kind.startswith("policy:"):
            policy.append((row["ts"], kind[len("policy:"):],
                           row["session_key"]))
        else:
            intervention = _from_event(row, ev, kind)
            intervention["opening"] = False
            found.append(intervention)
    found.sort(key=lambda m: (m["ts"] or 0, m["id"]))
    return found, policy


def _first_activity(con, session_key=None, *, session_keys=None) -> dict:
    # Keep all events at the earliest timestamp: ordinal_num orders a tie
    # only inside the same source, never across different source files.
    where = "family IN ('assistant_message', 'tool_call')"
    args: tuple = ()
    if session_key:
        where += " AND session_key = ?"
        args = (session_key,)
    elif session_keys is not None:
        keys = sorted(session_keys)
        if not keys:
            return {}
        where += " AND session_key IN (SELECT value FROM json_each(?))"
        args = (json.dumps(keys),)
    rows = con.execute(
        "SELECT session_key, ts, source_id, ordinal_num FROM ("
        " SELECT session_key, ts, source_id, ordinal_num,"
        " RANK() OVER (PARTITION BY session_key ORDER BY ts) AS position"
        f" FROM events WHERE {where}) WHERE position = 1", args)
    first = {}
    for row in rows:
        first.setdefault(row["session_key"], []).append(row)
    return first


def _mark_opening(intervention: dict, first: dict, prompt) -> dict:
    """Only prompts proven to precede all agent activity are opening.

    Missing activity or incomparable ordering leaves a prompt unknown.
    Interrupts and rejections are never opening prompts.
    """
    opening = False
    if intervention["kind"] == "prompt":
        comparisons = []
        for activity in first.get(intervention["session"], []):
            if prompt["ts"] is None or activity["ts"] is None:
                comparisons.append(None)
            elif prompt["ts"] != activity["ts"]:
                comparisons.append(prompt["ts"] < activity["ts"])
            elif (prompt["source_id"] is not None
                  and prompt["source_id"] == activity["source_id"]
                  and prompt["ordinal_num"] is not None
                  and activity["ordinal_num"] is not None):
                comparisons.append(prompt["ordinal_num"] < activity["ordinal_num"])
            else:
                comparisons.append(None)
        opening = False if False in comparisons else (
            True if comparisons and None not in comparisons else None)
    intervention["opening"] = opening
    return intervention


def _in_period(ts, since, until) -> bool:
    ts = ts or 0
    return (since is None or ts >= since) and (until is None or ts < until)


def judged_ids(con, behavior: str, judge=None) -> set:
    sql, args = "SELECT DISTINCT intervention_id FROM verdicts WHERE behavior=?", \
        [behavior]
    if judge:
        sql += " AND judge=?"
        args.append(judge)
    ev = _Evidence(con)
    return {ev.grouped.get(r[0], r[0]) for r in con.execute(sql, args)}


def select(con: sqlite3.Connection, since=None, until=None, harness=None,
           project=None, created_by=COUNTED, kinds=None, unjudged=None,
           attrs=None, limit=None, judge=None) -> dict:
    """Interventions in scope. Counts cover every created_by value and kind in scope, so
    interventions the filters leave out stay visible as numbers."""
    found, policy = _all(con, harness, project, attrs, since=since, until=until)
    by_created_by = {o: 0 for o in CREATED_BY}
    by_kind = {k: 0 for k in KINDS}
    for m in found:
        by_created_by[m["created_by"]] += 1
        by_kind[m["kind"]] += 1
    denials = {bucket: 0 for bucket in POLICY_DENIALS.values()}
    for ts, bucket, _ in policy:
        if _in_period(ts, since, until):
            denials[bucket] += 1
    chosen = [m for m in found
              if (not created_by or m["created_by"] in created_by)
              and (not kinds or m["kind"] in kinds)]
    if unjudged:
        done = judged_ids(con, unjudged, judge)
        chosen = [m for m in chosen if m["id"] not in done]
    if limit:
        chosen = chosen[:limit]
    return {"interventions": chosen,
            "counts": {"by_created_by": by_created_by, "by_kind": by_kind,
                       "selected": len(chosen)},
            "policy_denials": denials}


def evidence(con: sqlite3.Connection) -> _Evidence:
    """Origin evidence to share across many resolve() calls."""
    return _Evidence(con)


def resolve(con: sqlite3.Connection, intervention_id, ev=None) -> dict | None:
    """The intervention named by an id, or None when it names no intervention."""
    if not isinstance(intervention_id, str):
        return None
    ev = ev or _Evidence(con)
    intervention_id = ev.grouped.get(intervention_id, intervention_id)
    if intervention_id.startswith("sub:"):
        row = con.execute(f"{_SUB_SQL} WHERE u.native_id = ? AND u.kind IN"
                          f" {_SUB_KINDS}", (intervention_id[4:],)).fetchone()
        if row is None or row["native_id"] in _echoes(con, row["session_key"]):
            return None
        intervention = _from_submission(row, ev)
        return None if intervention is None else _mark_opening(
            intervention, _first_activity(con, row["session_key"]), row)
    if intervention_id.startswith("ev:"):
        session, _, rest = intervention_id[3:].partition("/")
        family, _, native = rest.partition("/")
        if not (session and family and native):
            return None
        row = con.execute(f"{_EVENT_SQL} WHERE e.session_key = ? AND"
                          f" e.family = ? AND e.native_id = ? AND"
                          f" {_EVENT_WHERE}",
                          (session, family, native)).fetchone()
        if row is None:
            return None
        kind = _event_kind(row)
        if kind is None or kind.startswith("policy:"):
            return None
        return _mark_opening(_from_event(row, ev, kind),
                             _first_activity(con, session), row)
    return None


# ---- context -------------------------------------------------------------

def clip(text, chars: int):
    """Keep the head and tail of a long field and say what was cut."""
    if not isinstance(text, str):
        text = json.dumps(text, ensure_ascii=False, default=str)
    if chars <= 0 or len(text) <= chars:
        return text
    half = chars // 2
    return (f"{text[:half]}…[{len(text) - 2 * half} chars cut]…"
            f"{text[len(text) - half:]}")


def _claude_text(content) -> str:
    if isinstance(content, str):
        return content
    parts = []
    for block in content if isinstance(content, list) else []:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(str(block.get("text", "")))
        elif isinstance(block, dict) and block.get("type") == "image":
            parts.append("[image]")
    return "\n".join(parts)


def _codex_identity_keys(native_id) -> list:
    """Exact native id, then its filename and complete-record position."""
    if not isinstance(native_id, str) or not native_id:
        return []
    keys = [native_id]
    bare = native_id[6:] if native_id.startswith("codex:") else native_id
    if bare != native_id:
        keys.append(bare)
    at = bare.rfind(":file:")
    if at >= 0:
        keys.append(bare[at + 1:])
    elif bare.startswith("file:"):
        keys.append(bare)
    return keys


def _codex_submission_record(index, ordinal, native_id):
    """The user record named by native identity. Ordinals are legacy only.

    Id-less rollouts reuse metadata ordinals, so index.records[ordinal]
    can name a different input than the one stored under that ordinal.
    """
    for key in _codex_identity_keys(native_id):
        found = index.records.get(key)
        if isinstance(found, dict):
            return found
    found = index.records.get(ordinal)
    return found if isinstance(found, dict) else None


def _record_text(harness: str, path: str, index, ordinal, native_id):
    """The full user text of one submission record, or None."""
    if harness == "claude":
        rec = index.records.get(ordinal)
        if isinstance(rec, dict) and rec.get("type") == "queue-operation" \
                and rec.get("operation") == "enqueue":
            return rec.get("content") if isinstance(rec.get("content"), str) else None
        message = rec.get("message") if isinstance(rec, dict) else None
        return _claude_text(message.get("content")) \
            if isinstance(message, dict) else None
    if harness == "codex":
        rec = _codex_submission_record(index, ordinal, native_id)
        if not isinstance(rec, dict):
            return None
        payload = rec.get("payload")
        if not isinstance(payload, dict):
            return None
        if isinstance(payload.get("message"), str):
            return payload["message"]
        text = lookup._codex_text(payload.get("content"))
        if not text and isinstance(payload.get("item"), dict):
            text = lookup._codex_text(payload["item"].get("content"))
        return text or None
    if harness == "grok":
        from .adapters.grok import _valid_prompt_index
        chunks, key = [], ordinal
        prompt_index = None
        while True:
            rec = index.records.get(key)
            update = ((rec or {}).get("params") or {}).get("update") \
                if isinstance(rec, dict) else None
            if not isinstance(update, dict) \
                    or update.get("sessionUpdate") != "user_message_chunk":
                break
            meta = update.get("_meta")
            current = _valid_prompt_index(meta.get("promptIndex")) if isinstance(meta, dict) else None
            if chunks and current != prompt_index:
                break
            prompt_index = current
            content = update.get("content") or {}
            chunks.append(str(content.get("text", ""))
                          if isinstance(content, dict) else "")
            key += 1
        return "".join(chunks) or None
    if harness == "opencode":
        db_path = path.partition("#")[0]
        message = native_id.partition(":")[2]
        native = sqlite3.connect(Path(db_path).absolute().as_uri() + "?mode=ro",
                                 uri=True)
        try:
            rows = native.execute(
                "SELECT data FROM part WHERE message_id=?"
                " ORDER BY time_created, id", (message,)).fetchall()
        finally:
            native.close()
        texts = []
        for (raw,) in rows:
            try:
                data = json.loads(raw)
            except (ValueError, TypeError):
                continue
            if isinstance(data, dict) and data.get("type") == "text":
                texts.append(str(data.get("text", "")))
        return "\n".join(texts) or None
    if harness == "antigravity":
        rec = index.records.get(f"step:{ordinal}")
        if not isinstance(rec, dict) and isinstance(native_id, str):
            _, sep, step = native_id.rpartition(":step:")
            if sep:
                rec = index.records.get(f"step:{step}")
        content = rec.get("content") if isinstance(rec, dict) else None
        return content if isinstance(content, str) and content else None
    return None


class _Sources:
    """Native source state and parsed indexes, cached per call."""

    def __init__(self, con):
        self.con = con
        self.names = lookup._NameIndex()
        self.cache: dict[int, tuple[str, object]] = {}
        self.sessions: dict[str, bool] = {}

    def in_chromeria(self, session_key) -> bool:
        """Whether Chromeria ran this session. `t3_threads` keeps only a
        thread's latest session; prompt claims also name the earlier ones."""
        if session_key not in self.sessions:
            self.sessions[session_key] = any(
                db._has_table(self.con, table)
                and self.con.execute(sql, (session_key,)).fetchone()
                for table, sql in (
                    ("t3_threads", "SELECT 1 FROM sessions s JOIN t3_threads t"
                     " ON t.native_session=s.native_id WHERE s.session_key=? LIMIT 1"),
                    ("t3_prompt_claims", "SELECT 1 FROM t3_prompt_claims"
                     " WHERE session_key=? LIMIT 1")))
        return self.sessions[session_key]

    def get(self, source_id):
        if source_id in self.cache:
            return self.cache[source_id]
        row = self.con.execute(
            "SELECT id, harness, path, size_bytes, read_offset, tail_sha256,"
            " ino FROM sources WHERE id=?", (source_id,)).fetchone()
        state, index = "source_missing", None
        source = row
        if row is not None:
            resolved = lookup._with_companion(
                self.con, row, lookup.resolve_source(row, self.names))
            state = resolved["status"]
            read_path = resolved["path"] or row["path"]
            if state == "ok" and row["harness"] in lookup._INDEXERS:
                try:
                    index = lookup._INDEXERS[row["harness"]](read_path)
                except (OSError, sqlite3.Error):
                    state = "source_missing"
            source = dict(row)
            source["path"] = read_path
        self.cache[source_id] = (state, (source, index))
        return self.cache[source_id]


# Chromeria's withInlineContext combines history, side chat and turn notes.
_HISTORY_HEADERS = ("Context handoff (", "Provider context handoff.")
_INLINE_HEADERS = _HISTORY_HEADERS + (
    "You are in a side chat beside the main thread.",
    "The preceding assistant response in this thread",
    "Note: T3 Code stopped your previous turn",
    "Note: Stop on this thread also stopped ",
    "Note: the T3 server restarted,",
    "Note: the agent runtime process exited,",
)


def _request_ends_at(text, end):
    """Provider metadata can follow either the request or a composer context block."""
    suffix = text[end:].lstrip()
    return not suffix or suffix.startswith((
        "[Attached ", "<t3_context ", "<assistant_citations>", "<runtime_info>",
        "<t3_code_tool_use>", "A program reads the result of this turn,"))


def _matches_request(identity, start, fingerprint):
    """Match the original request, allowing provider additions after it."""
    chars, digest, _ = fingerprint
    end = start + chars
    return (end <= len(identity) and text_hash(identity[start:end]) == digest
            and _request_ends_at(identity, end))


def _inline_request_start(body: str, fingerprint=None) -> int:
    context = body.lstrip()
    marker = HANDOFF_MARKER
    boundary = body.find(marker)
    if boundary < 0:
        return 0
    # Match the original message at a candidate start, independently of
    # appended attachments or runtime notes. A whole prompt can itself be
    # a pasted handoff. Check it before looking inside quoted history.
    if fingerprint:
        if _matches_request(body, 0, fingerprint):
            return 0
        # Provider-added annotation comments may themselves quote a marker.
        # Exclude the complete envelope even when attachments follow it.
        stop = len(body)
        opening = body.rfind('\n\n<t3_context version="1">')
        if opening >= 0:
            close = body.find("</t3_context>", opening)
            if close >= 0 and _request_ends_at(body, close + len("</t3_context>")):
                stop = opening
        offsets = [m.end() for m in HANDOFF_END.finditer(body, 0, stop)]
        for offset in reversed(offsets):
            if _matches_request(body, offset, fingerprint):
                return offset
        # Composer chips, citations and skill dispatch can rewrite the words
        # without changing how many handoff markers the user actually typed.
        # Count back from the end of the message, excluding appended metadata.
        if context.startswith(_INLINE_HEADERS):
            quoted = fingerprint[2]
            if len(offsets) > quoted:
                return offsets[-1 - quoted]
            if len(offsets) == quoted:
                return 0
    if not context.startswith(_INLINE_HEADERS):
        return 0
    # renderHistory announces the number of entries. Consume only those
    # headers, so pasted history in the new request cannot move the boundary.
    if context.startswith(_HISTORY_HEADERS):
        selected = re.search(r"\nSelected ([0-9]{1,9}) intact items?; omitted ", body[:boundary])
        if selected:
            pos = selected.end()
            for _ in range(int(selected[1])):
                header = body.find("\n\n[Historical ", pos)
                if header < 0:
                    return 0
                pos = header + 1
            # History and user text are unescaped. Prefer the earliest
            # possible boundary so pasted examples cannot erase the request.
            boundary = body.find(marker, pos)
    return boundary + len(marker) if boundary >= 0 else 0


def _split_request(text: str, fingerprint=None) -> tuple[str, str]:
    """The request and the transport context around it; no context is ""."""
    if fingerprint and _matches_request(text, 0, fingerprint):
        return text, ""
    wrapped = re.match(
        r"<(t3_code(?:_orchestration)?_instructions)>.*?</\1>\s*"
        r"<user_request>(.*)</user_request>(?=\s*(?:\Z|<runtime_info>|<t3_code_tool_use>))",
        text, re.DOTALL)
    body = wrapped[2] if wrapped else text
    if wrapped:
        body = body.removeprefix("\n").removesuffix("\n")
    start = _inline_request_start(body, fingerprint)
    if not wrapped and not start:
        return text, ""
    # Only the wrapper supplies framing newlines. Preserve code indentation.
    request = body[start:]
    if not request.strip():
        return text, ""
    remainder = body[:start]
    if wrapped:
        remainder = text[:wrapped.start(2)] + remainder + text[wrapped.end(2):]
    return request, remainder


def _request_first(text: str, fingerprint=None) -> str:
    """Put the request before transport context, after redaction and before clipping."""
    request, transport = _split_request(text, fingerprint)
    return request + "\n\n" + transport if transport else text


# Chromeria's request-first ACP prompt (t3AcpPromptWithInstructions): the
# request, then instructions that end with their own digest.
_REQUEST_OPEN = "<user_request>\n"
_REQUEST_CLOSE = "\n</user_request>\n\n<t3_code_instructions>\n"
_SIGNED = re.compile(r"(.*?)\n\n\[T3 Code ([0-9a-f]{16})\]\n</t3_code_instructions>\s*",
                     re.DOTALL)
# Chromeria's runtime notes (buildRuntimeInstructions), known by their opener.
_RUNTIME_NOTES = (
    r"<runtime_info>In case you're asked: you are running in Chromeria, the fork of T3 Code"
    r"[^\n]*?</runtime_info>\s*"
    r"(?:<pull_request_linking>(?:(?!</pull_request_linking>).)*</pull_request_linking>\s*)?"
    r"(?:(?:Use )?`t3_feedback`[^\n]*\s*)?"
    r"(?:<workspace_folders>(?:(?!</workspace_folders>).)*</workspace_folders>\s*)?"
    r"(?:<t3_code_tool_use>(?:(?!</t3_code_tool_use>).)*</t3_code_tool_use>\s*)?")
_DIRECTION_OPEN = "<<<AGENTSMD_PROJECT_DIRECTION_V1>>>"
_ADDED_BLOCKS = (
    f"(?:{_DIRECTION_OPEN}(?:(?!{_DIRECTION_OPEN}).)*?"
    rf"<<<END_AGENTSMD_PROJECT_DIRECTION_V1[^>\n]*>>>\s*|{_RUNTIME_NOTES})+")
_RUNTIME_ONLY = re.compile(_RUNTIME_NOTES, re.DOTALL)
_LEADING_BLOCKS = re.compile(r"\s*" + _ADDED_BLOCKS, re.DOTALL)
_TRAILING_BLOCKS = re.compile(_ADDED_BLOCKS + r"\Z", re.DOTALL)


def _signed_request(text: str) -> str | None:
    """The request inside a request-first prompt whose signature is intact."""
    # The last close wins: a request can quote an envelope.
    end = text.rfind(_REQUEST_CLOSE)
    if not text.startswith(_REQUEST_OPEN) or end < len(_REQUEST_OPEN):
        return None
    signed = _SIGNED.match(text, end + len(_REQUEST_CLOSE))
    if not signed or text_hash(signed[1])[:16] != signed[2]:
        return None
    if signed.end() < len(text) and not _RUNTIME_ONLY.fullmatch(text, signed.end()):
        return None
    return text[len(_REQUEST_OPEN):end]


def _strip_transport(text: str, fingerprint=None, sent=False) -> str:
    """The request without the framing Chromeria or AgentsMD added.

    An envelope can be copied, signature included, so text alone proves
    nothing: the ledger must show that Chromeria sent this prompt, by its
    recorded request (`fingerprint`) or otherwise (`sent`). Even then a lone
    block that merely looks like framing stays."""
    if fingerprint is None and not sent:
        return text
    whole = fingerprint and _matches_request(text, 0, fingerprint)
    signed = None if whole else _signed_request(text)
    request, _ = _split_request(text if signed is None else signed, fingerprint)
    own = fingerprint[0] if fingerprint and _matches_request(request, 0, fingerprint) else 0
    enveloped = signed is not None or (
        request != text and text.startswith("<t3_code"))
    if not own and not enveloped:
        lead = _LEADING_BLOCKS.match(request)
        if lead and _DIRECTION_OPEN in lead[0] and lead.end() < len(request):
            request = request[lead.end():]
    if not own:
        request = restart_message(request) or request
    if own or not enveloped:
        tail = _TRAILING_BLOCKS.search(request, own)
        if tail and (own or _DIRECTION_OPEN in tail[0]) and request[:tail.start()].strip():
            request = request[:tail.start()].rstrip()
    return request


def _submission_text(sources: _Sources, sub, chars: int,
                     strip: bool = False) -> tuple[str, str | None]:
    """Status and clipped text. With `strip`, transport boilerplate is replaced
    by a marker added after clipping, so it never uses the text budget."""
    state, (source, index) = sources.get(sub["source_id"])
    if state != "ok":
        return state, None
    try:
        text = _record_text(source["harness"], source["path"], index,
                            sub["ordinal_num"], sub["native_id"])
    except (OSError, sqlite3.Error):
        return "source_missing", None
    if text is None:
        return "not_found", None
    fingerprint = None
    text = privacy.redact_secrets(text)
    outer = None
    if source["harness"] == "antigravity":
        outer = re.match(r"<USER_REQUEST>\n?(.*)</USER_REQUEST>", text, re.DOTALL)
    elif source["harness"] == "claude":
        outer = re.match(r"(?:\[image\]\n)*(?:Ultrathink:\n)?(.*)", text, re.DOTALL)
    body = outer[1] if outer else text
    if outer and source["harness"] == "antigravity":
        body = body.removesuffix("\n")
    if (strip or body.startswith("<t3_code") or HANDOFF_MARKER in body) and db._has_table(
            sources.con, "t3_request_boundaries"):
        matches = sources.con.execute(
            "SELECT DISTINCT chars,digest,markers FROM t3_request_boundaries"
            " WHERE session_key=? AND native_id IN (?,?) LIMIT 2",
            (sub["session_key"], sub["native_id"],
             sub["alias_id"] if source["harness"] == "claude" else sub["turn_id"])).fetchall()
        if len(matches) == 1:
            fingerprint = matches[0]
    if strip:
        # A person can resume a Chromeria session in the native CLI, so the
        # session does not say who sent a prompt. Antigravity is the exception:
        # its framed prompts carry no recorded request (#207), and Chromeria
        # keeps its sessions in a profile the native CLI does not open.
        shown = _strip_transport(body, fingerprint, source["harness"] == "antigravity"
                                 and sources.in_chromeria(sub["session_key"]))
        if source["harness"] == "claude":
            # The prefix says an image was attached: evidence, not boilerplate.
            prefix = text[:len(text) - len(body)]
            omitted = len(body) - len(shown)
            shown = prefix + shown
        else:
            omitted = len(text) - len(shown)
        shown = clip(shown, chars)
        if omitted:
            shown += f"\n\n[transport boilerplate omitted: {omitted} chars]"
        return "ok", shown
    shown = _request_first(body, fingerprint)
    if outer and body != text:
        if shown == body:
            return "ok", clip(text, chars)
        shown += "\n\n" + text[:outer.start(1)] + text[outer.end(1):]
    return "ok", clip(shown, chars)


_TIMELINE_FAMILIES = ("assistant_message", "tool_call", "permission",
                      "lifecycle")


def _timeline(con, session_key: str, ev: _Evidence) -> list:
    """Ordered prompts (from a person or another agent), interrupts and
    agent activity of one session. Every intervention submission is a turn
    boundary."""
    items = []
    echoes = _echoes(con, session_key)
    for row in con.execute(
            f"{_SUB_SQL} WHERE u.session_key = ? AND u.kind IN {_SUB_KINDS}",
            (session_key,)):
        intervention = None if row["native_id"] in echoes or 'sub:' + row['native_id'] in ev.grouped \
            else _from_submission(row, ev)
        if intervention is None:
            continue
        items.append({"key": intervention["id"], "ts": row["ts"],
                      "ordinal": row["ordinal_num"], "boundary": True,
                      "row": row, "what": "submission", "intervention": intervention})
    for row in con.execute(
            "SELECT e.id, e.family, e.name, e.native_id, e.ts, e.ordinal_num,"
            f" e.status, e.detail_json, e.target, {_SESSION_COLS} FROM events e"
            " JOIN sessions s ON s.session_key = e.session_key"
            " WHERE e.session_key=? AND e.family"
            f" IN ({','.join('?' * len(_TIMELINE_FAMILIES))})",
            (session_key, *_TIMELINE_FAMILIES)):
        family = row["family"]
        if family == "lifecycle" and not (row["name"] in ("turn_aborted", "turn_ended")
                                          and row["status"] in ("cancelled", "interrupted")):
            continue
        if family == "permission" and row["status"] not in DENIED:
            continue
        items.append({"key": f"ev:{session_key}/{family}/{row['native_id']}",
                      "ts": row["ts"], "ordinal": row["ordinal_num"],
                      "boundary": family == "lifecycle", "row": row,
                      "what": family,
                      "intervention": _from_event(row, ev, "interrupt")
                      if family == "lifecycle" else None})
    wanted = set()
    for item in items:
        row = item["row"]
        if item["what"] == "submission":
            wanted.add(("user", row["native_id"]))
        else:
            wanted.add(("event", str(row["id"])))
    state, order, sequences = codex_order.resolve(con, session_key, wanted)
    if state == "known":
        index = {}
        for place, group in enumerate(order):
            for ident in group:
                index[ident] = place

        def sort_key(item):
            row = item["row"]
            ident = (("user", row["native_id"]) if item["what"] == "submission"
                     else ("event", str(row["id"])))
            return (index.get(ident, len(index)), item["key"])

        items.sort(key=sort_key)
    elif state == "absent":
        items.sort(key=lambda i: (i["ts"] or 0, i["ordinal"] or 0))
    return items, state, sequences


# One-line tool receipts (compact mode). Failures get the longer excerpt; a
# success still gets one, because `pytest | tail` exits 0 on a failed run.
_RECEIPT_TARGET = 200
_RECEIPT_EXCERPT = 120
_RECEIPT_FAILED_EXCERPT = 300
_LOCATION_KEYS = ("file_path", "path", "filePath", "target_file", "filename")


def _one_line(value, limit: int) -> str:
    if not isinstance(value, str):
        value = json.dumps(value, ensure_ascii=False, default=str)
    return clip(" ".join(value.split()), limit)


def _tool_target(value):
    """The command, or the arguments with any path first."""
    if not isinstance(value, dict):
        return "" if value is None else value
    for key in ("command", "cmd", "CommandLine"):
        if isinstance(value.get(key), str):
            return value[key]
    return {**{k: value[k] for k in _LOCATION_KEYS if k in value}, **value}


_CODEX_HEADER = re.compile(
    r"(?:Chunk ID:|Wall time|Script |(?:Process|Command) exited with code )")


def _codex_exits(result: str) -> list:
    """Exit codes from Codex's own execution metadata: its header, or a
    headerless result that is nothing but shell results. What follows a
    header's `Output:` is printed data, whatever it looks like."""
    head, found, _ = result.partition("Output:\n")
    if found and _CODEX_HEADER.match(head):
        return [int(c) for c in re.findall(
            r"^(?:Process|Command) exited with code (-?\d+)$", head, re.MULTILINE)]
    codes, decoder, at = [], json.JSONDecoder(), 0
    while at < len(result):
        try:
            value, at = decoder.raw_decode(result, at)
        except ValueError:
            return []
        if not isinstance(value, dict):
            return []
        if {"chunk_id", "wall_time_seconds", "output"} <= value.keys():
            code = value.get("exit_code")  # absent while the command still runs
        elif value.keys() == {"output", "metadata"} and isinstance(value["metadata"], dict):
            code = value["metadata"].get("exit_code")
        else:
            return []
        if type(code) is int:
            codes.append(code)
        while at < len(result) and result[at].isspace():
            at += 1
    return codes


def _tool_outcome(harness, ledger, result) -> tuple[str, int | None]:
    """ok, error, denied, another native status, unknown (the harness states
    none) or no_result (the call has no recorded result), and the exit code."""
    detail = _detail(ledger) if ledger else {}
    status = ledger["status"] if ledger else None
    code = next((detail[k] for k in ("exit_code", "exitCode")
                 if type(detail.get(k)) is int), None)
    if code is None and isinstance(result, str):
        if harness == "codex":
            codes = _codex_exits(result)
            code = next((c for c in codes if c), codes[0] if codes else None)
            if code is None and result.startswith("Script failed"):
                status = "error"
        elif harness == "claude" and status == "error":
            stated = re.match(r"Exit code (\d+)\b", result)
            code = int(stated[1]) if stated else None
    if status in DENIED:
        return "denied", code
    if code or status in ("error", "failed", "failure"):
        return "error", code
    if code == 0 or status in ("ok", "completed", "success"):
        return "ok", code
    if status:
        return status, code
    return ("unknown" if ledger or result is not None else "no_result"), code


def _receipt(row, content: dict, ledger, chars: int) -> str:
    """tool target -> outcome, output size: excerpt, on one line."""
    def limit(most):
        return min(chars, most) if chars > 0 else most
    readable = content.get("status") == "ok"
    result = content.get("result") if readable else None
    target = _one_line(_tool_target(content.get("input")) if readable
                       else row["target"] or "", limit(_RECEIPT_TARGET))
    outcome, code = _tool_outcome(row["harness"], ledger, result)
    line = f"{row['name'] or 'unknown'} {target}".rstrip() + f" -> {outcome}"
    if code is not None:
        line += f", exit {code}"
    if result is not None:
        text = result if isinstance(result, str) else json.dumps(
            result, ensure_ascii=False, default=str)
        line += f", {len(text.encode('utf-8', 'replace'))} bytes"
        excerpt = _one_line(text, limit(
            _RECEIPT_EXCERPT if outcome == "ok" else _RECEIPT_FAILED_EXCERPT))
        if excerpt:
            line += f": {excerpt}"
    elif ledger and ledger["size_bytes"] is not None:
        line += f", {ledger['size_bytes']} bytes"
    return line


def _agent_item(item, content: dict, chars: int) -> dict:
    row = item["row"]
    out = {"type": None, "at": _iso(row["ts"])}
    if item["what"] == "assistant_message":
        out["type"] = "assistant"
        if content.get("status") == "ok":
            out["text"] = clip(content.get("text"), chars)
        else:
            out["status"] = content.get("status")
            out["text"] = clip(_excerpt(row), chars)
    elif item["what"] == "tool_call":
        out.update({"type": "tool", "tool": row["name"]})
        if content.get("status") == "ok":
            value = content.get("input")
            command = value.get("command") if isinstance(value, dict) else None
            out["input"] = clip(command if isinstance(command, str)
                                else value, chars)
            out["output"] = clip(content.get("result"), chars)
        else:
            out["status"] = content.get("status")
            out["input"] = clip(row["target"] or "", chars)
    else:  # a denied permission inside the turn
        out.update({"type": "denied", "tool": row["name"],
                    "denial": _denial(row)})
    return out


def _detail(row) -> dict:
    try:
        found = json.loads(row["detail_json"] or "{}")
    except ValueError:
        return {}
    return found if isinstance(found, dict) else {}


def _excerpt(row) -> str:
    try:
        return (json.loads(row["detail_json"] or "{}") or {}).get("excerpt") \
            or ""
    except (ValueError, AttributeError):
        return ""


def _prompt(sources, item, chars, strip=False) -> dict:
    """A turn boundary: a prompt (with its text and who sent it) or an
    interrupt."""
    intervention = item["intervention"]
    if item["what"] != "submission":
        return {"id": item["key"], "kind": "interrupt",
                "created_by": intervention["created_by"] if intervention else None,
                "at": _iso(item["row"]["ts"])}
    status, text = _submission_text(sources, item["row"], chars, strip)
    out = {"id": item["key"], "kind": intervention["kind"],
           "created_by": intervention["created_by"], "at": _iso(item["row"]["ts"])}
    if status == "ok":
        out["text"] = text
    else:
        out["status"] = status
    return out


def _turns(line, at: int, turns_before: int, turns_after: int, items: int):
    """Index ranges of whole turns around position `at`.

    A turn runs from one boundary to the next. Before turns are
    (opening boundary or None at session start, kept activity, omitted
    count); after turns are (kept activity, omitted count, closing
    boundary or None at session end), the first being the intervention's own
    turn. `items` keeps the last activity of a before turn and the first
    of an after turn."""
    bounds = [i for i, item in enumerate(line) if item["boundary"]]
    earlier = [i for i in bounds if i < at]
    later = [i for i in bounds if i > at]
    before = []
    starts = ([None] if (not earlier or earlier[0] > 0) else []) + earlier
    for n, opening in enumerate(starts):
        first = 0 if opening is None else opening + 1
        stop = starts[n + 1] if n + 1 < len(starts) else at
        span = [i for i in range(first, stop) if not line[i]["boundary"]]
        if opening is None and not span:
            continue
        kept = span[-items:] if items else []
        before.append((opening, kept, len(span) - len(kept)))
    before = before[-turns_before:] if turns_before else []
    after = []
    edge = at
    for closing in later[:turns_after] if turns_after else []:
        span = list(range(edge + 1, closing))
        kept = span[:items] if items else []
        after.append((kept, len(span) - len(kept), closing))
        edge = closing
    if turns_after and len(after) < turns_after:
        span = list(range(edge + 1, len(line)))
        if span or not after:
            kept = span[:items] if items else []
            after.append((kept, len(span) - len(kept), None))
    return before, after


class _Reader:
    """Interventions placed in their sessions, with the native content of
    every window read by one `lookup.show` call."""

    def __init__(self, con, intervention_ids, window, strip, compact):
        self.con, self.window, self.compact = con, window, compact
        self.strip = strip or compact
        self.sources = _Sources(con)
        self.contents: dict = {}
        self.results: dict = {}
        ev = _Evidence(con)
        timelines: dict[str, tuple] = {}
        # (item, timeline, position, turns before, turns after); the last
        # three are None when the intervention has no readable context.
        self.placed = [self._place(i, ev, timelines) for i in intervention_ids]
        self._read()

    def _place(self, intervention_id, ev, timelines):
        intervention = resolve(self.con, intervention_id, ev)
        if intervention is None:
            return ({"id": intervention_id, "status": "no_such_intervention"},
                    None, None, None, None)
        session = intervention["session"]
        if session not in timelines:
            timelines[session] = _timeline(self.con, session, ev)
        line, order_state, sequences = timelines[session]
        at = next(i for i, item in enumerate(line)
                  if item["key"] == intervention["id"])
        row, text = line[at]["row"], None
        if intervention["id"].startswith("sub:"):
            status, text = _submission_text(
                self.sources, row, self.window["text_chars"], self.strip)
        else:
            source = self.con.execute("SELECT source_id FROM events WHERE id=?",
                                      (row["id"],)).fetchone()
            status = self.sources.get(source["source_id"])[0] if source else \
                "source_missing"
        item = {**intervention, "status": status, "window": self.window}
        if status == "ok" and text is not None:
            item["text"] = text
        if order_state in ("partial", "conflict"):
            if status == "ok":
                item["status"] = "order_unknown"
            item["source_sequences"] = [
                [[list(ident) for ident in sorted(group)] for group in sequence]
                for sequence in sequences]
            return item, line, None, None, None
        if status != "ok":
            return item, line, at, None, None
        before, after = _turns(line, at, self.window["turns_before"],
                               self.window["turns_after"], self.window["items"])
        return item, line, at, before, after

    def _read(self):
        ids, calls = set(), set()
        for _, line, _, before, after in self.placed:
            for span in [t[1] for t in before or []] + [t[0] for t in after or []]:
                for i in span:
                    if line[i]["what"] in ("assistant_message", "tool_call"):
                        ids.add(line[i]["row"]["id"])
                    if line[i]["what"] == "tool_call":
                        calls.add(line[i]["row"]["id"])
        if ids:
            self.contents = {c["id"]: c for c in lookup.show(self.con, sorted(ids))}
        if self.compact and calls:
            self.results = {r["call"]: r for r in self.con.execute(
                "SELECT c.id call, r.status, r.size_bytes, r.detail_json"
                " FROM events c JOIN events r ON r.session_key = c.session_key"
                " AND r.family = 'tool_result' AND r.native_id = c.native_id"
                " WHERE c.id IN (SELECT value FROM json_each(?))",
                (json.dumps(sorted(calls)),))}

    def activity(self, item) -> dict:
        row, chars = item["row"], self.window["chars"]
        content = self.contents.get(row["id"], {})
        if not self.compact:
            return _agent_item(item, content, chars)
        if item["what"] == "tool_call":
            out = {"type": "tool", "at": _iso(row["ts"]), "receipt": _receipt(
                row, content, self.results.get(row["id"]), chars)}
            if content.get("status") != "ok":
                out["status"] = content.get("status")
        else:
            out = _agent_item(item, content, chars)
        out["event"] = row["id"]  # `event show` reads the full content
        return out

    def prompt(self, item) -> dict:
        return _prompt(self.sources, item, self.window["text_chars"], self.strip)


def _window(turns_before, turns_after, items, chars, text_chars) -> dict:
    window = {"turns_before": turns_before, "turns_after": turns_after,
              "items": items, "chars": chars, "text_chars": text_chars}
    if min(window.values()) < 0:
        raise ValueError("window values must be 0 or more")
    return window


def show(con: sqlite3.Connection, intervention_ids: list,
         turns_before=DEFAULT_TURNS_BEFORE, turns_after=DEFAULT_TURNS_AFTER,
         items=DEFAULT_ITEMS, chars=DEFAULT_CHARS,
         text_chars=DEFAULT_TEXT_CHARS, strip_boilerplate=False,
         compact=False) -> list[dict]:
    """Each intervention in context: its full text, and whole turns before and
    after it (each a prompt from a person or agent plus the agent's
    messages and tool calls). The window is a parameter, echoed back, so a
    judge can measure accuracy against context size. Status per intervention is
    ok, source_missing, source_changed, not_found, no_such_intervention, or
    order_unknown when no source sequence covers the turn.

    `strip_boilerplate` replaces transport boilerplate in prompts with a
    marker. `compact` does that and makes each tool call a one-line receipt."""
    reader = _Reader(con, intervention_ids, _window(
        turns_before, turns_after, items, chars, text_chars),
        strip_boilerplate, compact)
    out = []
    for item, line, _, before, after in reader.placed:
        if before is not None:
            item["before"] = [
                {"prompt": None if opening is None else reader.prompt(line[opening]),
                 "activity": [reader.activity(line[i]) for i in span],
                 "omitted": omitted}
                for opening, span, omitted in before]
            item["after"] = [
                {"activity": [reader.activity(line[i]) for i in span],
                 "omitted": omitted,
                 "prompt": None if closing is None else reader.prompt(line[closing])}
                for span, omitted, closing in after]
        out.append(item)
    return out


def show_sessions(con: sqlite3.Connection, intervention_ids: list,
                  turns_before=DEFAULT_TURNS_BEFORE,
                  turns_after=DEFAULT_TURNS_AFTER, items=DEFAULT_ITEMS,
                  chars=DEFAULT_CHARS, text_chars=DEFAULT_TEXT_CHARS,
                  strip_boilerplate=False, compact=False) -> dict:
    """The same windows as `show`, one entry per session. `interventions`
    holds each intervention's own record in session order; `timeline` merges
    their windows, so a turn several of them share appears once. An
    `intervention` entry marks where a record belongs, and an `omitted` entry
    counts the session entries left out at that point."""
    window = _window(turns_before, turns_after, items, chars, text_chars)
    reader = _Reader(con, intervention_ids, window, strip_boilerplate, compact)
    grouped: dict[str, list] = {}
    unresolved = []
    for placed in reader.placed:
        if placed[1] is None:
            unresolved.append(placed[0])
        else:
            grouped.setdefault(placed[0]["session"], []).append(placed)
    shared = ("session", "harness", "project", "thread")
    sessions = []
    for members in grouped.values():
        # An alias resolves to its canonical intervention: keep one record.
        members = list({m[0]["id"]: m for m in members}.values())
        # Without a known order there is no position: keep the caller's order.
        members.sort(key=lambda m: -1 if m[2] is None else m[2])
        line = members[0][1]
        entry = {key: members[0][0][key] for key in shared}
        records, own, wanted = [], {}, set()
        for item, _, at, before, after in members:
            if "source_sequences" in item:
                entry["source_sequences"] = item["source_sequences"]
            records.append({k: v for k, v in item.items()
                            if k not in (*shared, "window", "source_sequences")})
            if before is None:
                continue
            own[at] = item["id"]
            wanted.add(at)
            for opening, span, _ in before:
                wanted.update(span if opening is None else (opening, *span))
            for span, _, closing in after:
                wanted.update(span if closing is None else (*span, closing))
        entry["interventions"] = records
        entry["timeline"] = timeline = []
        last = -1
        for i in sorted(wanted):
            if i - last > 1:
                timeline.append({"type": "omitted", "count": i - last - 1})
            last = i
            if i in own:
                timeline.append({"type": "intervention", "id": own[i]})
            elif line[i]["boundary"]:
                timeline.append({"type": "prompt", **reader.prompt(line[i])})
            else:
                timeline.append(reader.activity(line[i]))
        if wanted and last < len(line) - 1:
            timeline.append({"type": "omitted", "count": len(line) - 1 - last})
        sessions.append(entry)
    return {"window": window, "sessions": sessions, "unresolved": unresolved}


def render(items: list[dict]) -> str:
    parts = []
    for item in items:
        lines = [f"== {item['id']} [{item['status']}]"]
        if item["status"] == "no_such_intervention":
            parts.append(lines[0])
            continue
        lines.append(f"{item['kind']} by {item['created_by']} in {item['session']}"
                     f" ({item['harness']}, thread {item['thread']}) at"
                     f" {item['at']} opening={json.dumps(item['opening'])}")
        if item.get('actor_reason'):
            lines.append(f"actor_reason={item['actor_reason']}")
        for turn in item.get("before", []):
            if turn["prompt"]:
                lines.append(_render_prompt(turn["prompt"]))
            lines += [_render_entry(e) for e in turn["activity"]]
        if "text" in item:
            lines += ["--- intervention", item["text"]]
        for turn in item.get("after", []):
            lines += [_render_entry(e) for e in turn["activity"]]
            if turn["prompt"]:
                lines.append(_render_prompt(turn["prompt"]))
        parts.append("\n".join(lines))
    return "\n\n".join(parts)


def render_sessions(report: dict) -> str:
    parts = [f"== {item['id']} [{item['status']}]" for item in report["unresolved"]]
    for session in report["sessions"]:
        lines = [f"== session {session['session']} ({session['harness']},"
                 f" thread {session['thread']})"]
        records = {r["id"]: r for r in session["interventions"]}
        placed = {e["id"] for e in session["timeline"] if e["type"] == "intervention"}
        for identity, record in records.items():
            lines.append(f"{identity} [{record['status']}] {record['kind']} by"
                         f" {record['created_by']} at {record['at']}"
                         f" opening={json.dumps(record['opening'])}"
                         + (f" actor_reason={record['actor_reason']}"
                            if record.get("actor_reason") else ""))
            if identity not in placed and "text" in record:
                lines.append(record["text"])
        for entry in session["timeline"]:
            if entry["type"] == "omitted":
                lines.append(f"--- {entry['count']} omitted")
            elif entry["type"] == "intervention":
                lines.append(f"--- intervention {entry['id']}")
                if "text" in records[entry["id"]]:
                    lines.append(records[entry["id"]]["text"])
            elif entry["type"] == "prompt":
                lines.append(_render_prompt(entry))
            else:
                lines.append(_render_entry(entry))
        parts.append("\n".join(lines))
    return "\n\n".join(parts)


def _render_prompt(prompt: dict) -> str:
    return (f"--- {prompt['kind']} by {prompt.get('created_by') or 'unknown'}"
            f"\n{prompt.get('text') or ''}").rstrip()


def _render_entry(entry: dict) -> str:
    if entry["type"] == "assistant":
        return f"--- assistant\n{entry.get('text') or ''}"
    if "receipt" in entry:
        return (f"--- tool [event {entry['event']}] {entry['receipt']}"
                + (f" [{entry['status']}]" if entry.get("status") else ""))
    if entry["type"] == "tool":
        return (f"--- tool {entry['tool']}\n{entry.get('input') or ''}"
                f"\n>>> {entry.get('output') or ''}")
    return f"--- denied {entry['tool']} ({entry.get('denial') or 'no kind'})"
