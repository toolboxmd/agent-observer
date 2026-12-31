"""Chromeria/T3 Code attribution adapter: Issues and PRs from T3 state.

Reads T3 state strictly read-only (SQLite URI ``mode=ro``; never writes,
never deletes) from ``$T3CODE_HOME/userdata`` (default ``~/.t3``):
Chromeria V2's ``chromeria-v2.sqlite`` when present, else the V1
``state.sqlite``. Chromeria seeded the V2 file from ``state.sqlite``, so it
also holds the frozen V1 tables: one read covers history before the
migration and V2 threads after it, and legacy threads keep their V1 ids
in both, so every mirror row and binding is written once. It maps state
onto the existing workload tables:

- turn origin: ``orchestration_events`` ``thread.turn-start-requested``
  rows carry ``actor_kind`` ``client`` (a person typed the prompt) or
  ``server`` (a spawn or ``message_thread`` dispatch). The T3-side message
  id joins through ``projection_turns`` (``turn_id`` is the native Claude
  user-message uuid, ``pending_message_id`` the T3 message id), so a
  Claude ``promptSource: "sdk"`` submission is ``genuine`` when its turn
  was client-originated and ``synthetic`` when server-originated. Router
  ``claude -p`` workers (``sdk-cli``) never appear as T3 turn starts, so
  they are unaffected. Unknown stays unknown: a turn id with no
  client/server evidence is never flipped.
- thread to native session: ``provider_session_runtime.resume_cursor_json``
  (``resume`` for Claude, ``threadId`` for Codex, ``sessionId`` for
  OpenCode). Claude sessions rotated under one thread are also found
  through their turn-start uuids in ``submissions``.
- legacy thread trees: child ids of the form ``sub.<parentThreadId>.<suffix>``
  (nesting allowed) group under their root. Every PR or Issue linked
  anywhere in a tree becomes one task (host and kind qualify non-GitHub keys); every native
  session in the tree is wholly bound to every tree task through
  ``session_assignments``. A one-link tree attributes exclusively; a
  multi-link tree lands in the shared joint bucket under the existing
  semantics and is never divided. Purpose-aware trees instead use the run,
  attempt, provider input and segment mirrors in t3_purpose. Their session
  evidence records participation independently of response ownership.
- acceptance: the PR snapshot ``state``; ``merged`` completes the task
  outcome, every other state stays explicit, and nothing is inferred
  from exit codes (which are never read).
- Ghostty bodies and unknown provider shapes are out of scope: their
  rows are skipped, never guessed.
- Chromeria V2 (#53, #85): thread lineage and PR links come from V2
  projections. Strong nativeThreadRef maps each provider thread to its
  harness session. Runs name their userMessageId; run attempts name their
  provider turns, whose nativeTurnRef joins the imported native message or
  turn. Equal text is never an attribution key. Missing or ambiguous native
  identity stays unknown, including older V2 records without native refs.
- spawns and cross-thread messages (#42): every ``sub.`` thread in
  ``projection_threads`` mirrors its parent, depth and creation time;
  every delivered message Chromeria prefixed with ``[Message from <title>
  (thread <id>)]`` (``message_thread`` into a thread that is not the
  sender's child) mirrors its sender id, target id and time. Titles and
  message text are never stored.

Privacy (fail closed): only identifiers (thread, message and session
ids), link coordinates (host, repository, number, url), PR snapshot
state and validated actor kinds reach the ledger. No prompt, title or
other free text is stored: task titles are the ``repo#N`` identifier
itself. Excerpts come only from the native transcript adapter; retiring an
agent origin may reread an affected native source to restore permitted text.

Stdlib only. Never writes the T3 database.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3

from .. import db, privacy
from ..ingest import iso_ts, text_hash
from ..intervention_evidence import HANDOFF_END
from . import t3_purpose, t3_delta
from .discovery import path_info

# A PR head branch as T3 snapshots it; anything else is not stored.
BRANCH_RE = re.compile(r"^[A-Za-z0-9._/-]{1,200}$")

HARNESS = "t3"

CAPABILITIES = [
    ("turn_origin", True, "T3 turn-start actor_kind maps Claude sdk prompts to genuine (client) or synthetic (server)"),
    ("thread_sessions", True, "provider resume cursors map T3 threads to native Claude, Codex and OpenCode sessions"),
    ("workload_binding", True, "v1 run purposes and native input identities; legacy-only trees retain linked sessions"),
    ("acceptance", True, "merged PR snapshots complete task outcomes; other states stay explicit"),
    ("tool_calls", False, "no tool evidence is imported from T3 state"),
    ("human_input", False, "no user messages are synthesized; existing user messages are only reclassified"),
]

STATE_RELATIVE = os.path.join("userdata", "state.sqlite")
V2_RELATIVE = os.path.join("userdata", "chromeria-v2.sqlite")
V2_THREADS = "orchestration_v2_projection_threads"
V2_PROVIDER_THREADS = "orchestration_v2_projection_provider_threads"
V2_MESSAGES = "orchestration_v2_projection_messages"
V2_RUNS = "orchestration_v2_projection_runs"
V2_LEGACY_IMPORTS = "orchestration_v2_legacy_imports"
# V2 drivers whose nativeThreadRef is the ledger's native session id.
DRIVER_HARNESSES = t3_purpose.DRIVERS
V2_PROVIDER_TURNS = "orchestration_v2_projection_provider_turns"
V2_RUN_ATTEMPTS = "orchestration_v2_projection_run_attempts"
# Chromeria surfaces where a person types; any other source is no evidence.
CLIENT_SOURCES = ("web", "mobile")
_PROMPT_ORIGIN_VERSION = 7  # Preserve validated historical session_key across rotated sessions.
_HISTORICAL_VALIDATIONS = {
    "antigravity_acp_turn": ("antigravity", "antigravity"),
    "antigravity_user_input": ("antigravity", "antigravity"),
    "claude_prompt_echo": ("claudeAgent", "claude"),
    "codex_turn_started": ("codex", "codex"),
    "grok_prompt_index": ("grok", "grok"),
    "opencode_admitted_message": ("opencode", "opencode"),
}
TURN_START_EVENT = "thread.turn-start-requested"

# Chromeria's attribution line on a message_thread delivery whose target
# is not the sender's child; group 1 is the sender thread id.
MESSAGE_FROM_RE = re.compile(r"^\[Message from .* \(thread ([^\s()]+)\)\]$")
SUB_PREFIX = "sub."

# Closed native vocabularies. Anything outside is skipped, never stored.
ACTORS = ("client", "server")
LINK_SOURCES = ("agent", "user", "system")
MERGED_STATE = "merged"


def t3_home(root: str | None = None) -> str:
    """The T3 home directory: explicit root, $T3CODE_HOME, or ~/.t3."""
    if root:
        return root
    return os.environ.get("T3CODE_HOME") or os.path.expanduser("~/.t3")


def state_path(root: str | None = None, source: str | None = None, *,
               strict: bool = False) -> str:
    """The T3 state database: explicit source, else Chromeria V2, else V1."""
    if source:
        return source
    v2 = os.path.join(t3_home(root), V2_RELATIVE)
    exists = path_info(v2) is not None if strict else os.path.exists(v2)
    if exists:
        return v2
    return os.path.join(t3_home(root), STATE_RELATIVE)


def _ensure_tables(con: sqlite3.Connection) -> None:
    """Adapter-local T3 mirror tables. Created here so db.py stays untouched."""
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_turn_origins("
        " message_id TEXT PRIMARY KEY,"
        " thread_id TEXT NOT NULL,"
        " actor_kind TEXT NOT NULL,"
        " occurred_at TEXT)")
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_threads("
        " thread_id TEXT PRIMARY KEY,"
        " root_thread_id TEXT NOT NULL,"
        " provider TEXT,"
        " adapter_key TEXT,"
        " native_session TEXT NOT NULL)")
    links_schema = (
        "CREATE TABLE IF NOT EXISTS t3_links("
        " thread_id TEXT NOT NULL, kind TEXT NOT NULL, host TEXT NOT NULL,"
        " repository TEXT NOT NULL, number INTEGER NOT NULL, url TEXT NOT NULL,"
        " source TEXT, state TEXT, linked_at TEXT, head_branch TEXT,"
        " PRIMARY KEY (thread_id, kind, host, repository, number))")
    con.execute(links_schema)
    link_columns = {r["name"]: r["pk"] for r in con.execute("PRAGMA table_info(t3_links)")}
    if not link_columns["host"]:
        # Old navigation mirrors keyed only on repository and number.
        head = "head_branch" if "head_branch" in link_columns else "NULL"
        con.execute("ALTER TABLE t3_links RENAME TO t3_links_old_key")
        con.execute(links_schema)
        con.execute("INSERT INTO t3_links SELECT thread_id,kind,host,repository,number,"
                    f"url,source,state,linked_at,{head} FROM t3_links_old_key")
        con.execute("DROP TABLE t3_links_old_key")
    con.execute(
        "CREATE INDEX IF NOT EXISTS idx_t3_links_lookup"
        " ON t3_links(kind, number, repository COLLATE NOCASE, host COLLATE NOCASE)")
    if "opened_by" not in {r["name"] for r in con.execute("PRAGMA table_info(t3_threads)")}:
        # Who created the thread: client (a person), server (an agent or
        # the system), or NULL without evidence (V1 threads).
        con.execute("ALTER TABLE t3_threads ADD COLUMN opened_by TEXT")
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_spawns("
        " thread_id TEXT PRIMARY KEY,"
        " parent_thread_id TEXT NOT NULL,"
        " depth INTEGER NOT NULL,"
        " created_at TEXT)")
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_messages("
        " message_id TEXT PRIMARY KEY,"
        " sender_thread_id TEXT NOT NULL,"
        " target_thread_id TEXT NOT NULL,"
        " sent_at TEXT)")
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_native_prompt_origins("
        " session_key TEXT NOT NULL, native_id TEXT NOT NULL,"
        " actor_kind TEXT NOT NULL, PRIMARY KEY(session_key, native_id))")
    con.execute(
        "CREATE TABLE IF NOT EXISTS checkouts("
        " root TEXT PRIMARY KEY,"
        " repository TEXT NOT NULL,"
        " branch TEXT,"
        " seen_at REAL NOT NULL)")
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_outcome_provenance("
        " task_id TEXT PRIMARY KEY,"
        " acceptance_state TEXT, proof_ref TEXT)")


def turn_actor(con: sqlite3.Connection, message_id: str) -> str | None:
    """The T3 turn origin for one native message uuid, or None.

    Missing table (a ledger synced before this adapter existed) and
    unknown ids both read as None, never as a guessed origin.
    """
    if not isinstance(message_id, str) or not message_id:
        return None
    try:
        row = con.execute(
            "SELECT actor_kind FROM t3_turn_origins WHERE message_id=?",
            (message_id,)).fetchone()
    except sqlite3.DatabaseError:
        return None
    if row is None:
        return None
    try:
        actor = row["actor_kind"]
    except (KeyError, TypeError, IndexError):
        return None
    return actor if actor in ACTORS else None


def prompt_actor(con: sqlite3.Connection, session_key,
                 native_id: str, turn_id=None) -> str | None:
    """Origin from exact native message/turn identity; ambiguous stays unknown."""
    if not isinstance(session_key, str) or not session_key:
        return None
    if session_key.startswith("claude:"):
        turn_id = None  # Claude authorship belongs to the input's own UUID.
    try:
        actors = {r[0] for r in con.execute(
            "SELECT actor_kind FROM t3_native_prompt_origins"
            " WHERE session_key=? AND native_id IN (?,?)",
            (session_key, native_id, turn_id))}
    except sqlite3.DatabaseError:
        return None
    return next(iter(actors)) if len(actors) == 1 and actors <= set(ACTORS) else None


def thread_root(thread_id: str) -> str:
    """The tree root of a T3 thread id.

    Children nest as ``sub.<parent>.<suffix>``; stripping every leading
    ``sub.`` segment and taking the first dotted component reaches the
    root. Plain thread ids (including ``import:`` ids) are their own root.
    """
    rest = thread_id
    while rest.startswith("sub."):
        rest = rest[len("sub."):]
    return rest.split(".")[0]


def parent_thread(thread_id: str) -> str | None:
    """The spawning thread of a ``sub.<parent>.<suffix>`` id, or None.

    Mirrors Chromeria's ``parentThreadIdOf``: the parent is everything
    between the first ``sub.`` and the last dot.
    """
    if not thread_id.startswith(SUB_PREFIX) \
            or thread_id.rfind(".") <= len(SUB_PREFIX):
        return None
    return thread_id[len(SUB_PREFIX):thread_id.rfind(".")]


def spawn_depth(thread_id: str) -> int:
    """Spawn levels below the root: 0 for a user thread, 1 for its child."""
    depth = 0
    parent = parent_thread(thread_id)
    while parent is not None:
        depth += 1
        parent = parent_thread(parent)
    return depth


def _lineage_parent(thread_id: str, lineage: dict) -> str | None:
    """A thread's parent: V2 lineage when T3 recorded one, else its id."""
    entry = lineage.get(thread_id)
    if entry is not None:
        return entry["parent"]
    return parent_thread(thread_id)


def _lineage_root(thread_id: str, lineage: dict) -> str:
    """A thread's tree root: V2 lineage when T3 recorded one, else its id."""
    entry = lineage.get(thread_id)
    if entry is not None:
        return entry["root"] or thread_id
    return thread_root(thread_id)


def _lineage_depth(thread_id: str, lineage: dict) -> int:
    depth, seen = 0, {thread_id}
    parent = _lineage_parent(thread_id, lineage)
    while parent is not None and parent not in seen:
        depth += 1
        seen.add(parent)
        parent = _lineage_parent(parent, lineage)
    return depth


# Chromeria V2 thread ids nest encoded parent ids and pass 200 characters.
MAX_ID = 500


def _valid_id(value) -> str | None:
    if not isinstance(value, str) or not value or len(value) > MAX_ID:
        return None
    if any(ord(c) < 32 for c in value):
        return None
    return value


def _valid_link(host, repository, number, url) -> tuple | None:
    if not isinstance(host, str) or not host or "/" in host or len(host) > 253:
        return None
    if not isinstance(repository, str) or not repository \
            or len(repository) > 200 or "/" not in repository:
        return None
    # A GitHub link must not impersonate a host-prefixed task ID.
    if host.lower() in ("github", "github.com") and repository.count("/") != 1:
        return None
    if isinstance(number, bool) or not isinstance(number, int) or number <= 0:
        return None
    if not isinstance(url, str) or not url.startswith("https://") \
            or len(url) > 500:
        return None
    return ("github.com" if host.lower() == "github" else host, repository, number, url)


def _open_read_only(path: str) -> sqlite3.Connection:
    """Open a T3 state database read-only; raises on any failure."""
    uri = "file:" + path + "?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    con.row_factory = sqlite3.Row
    return con


def sync(con: sqlite3.Connection, root: str | None = None,
         full: bool = False, source: str | None = None, *, rebind_only: bool = False) -> dict:
    """Mirror Chromeria and bind its threads to imported sessions.

    ``rebind_only`` is for a second pass in one run: the mirror just taken
    stays, and only bindings of sessions imported since are refreshed. A
    source that moved on meanwhile is picked up by the next sync.
    """
    totals = {"harness": HARNESS, "sources": 0, "unchanged": 0,
              "responses_inserted": 0, "events_inserted": 0,
              "user_messages_inserted": 0, "malformed": 0, "failed": []}
    path = state_path(root=root, source=source)
    if not os.path.exists(path):
        totals["skipped"] = f"no T3 state at {path}"
        return totals
    try:
        native = _open_read_only(path)
    except (sqlite3.Error, OSError, ValueError) as exc:
        totals["failed"].append({"path": path, "error": str(exc)})
        return totals
    # Keep the source at one WAL snapshot and the ledger under its caller's
    # transaction. A failed refresh must preserve the previous complete mirror.
    if not con.in_transaction:
        con.execute("BEGIN")
    con.execute("SAVEPOINT t3_refresh")
    try:
        native.execute("BEGIN")
        _ensure_tables(con)
        tables = {r[0] for r in native.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        task_count_before = con.execute("SELECT count(*) FROM tasks").fetchone()[0]
        indexed = db._has_table(con, "t3_members") and db._has_table(con, "t3_prompt_claims")
        origin_ver = con.execute(
            "SELECT value FROM schema_meta WHERE key='t3_prompt_origin_version'").fetchone()
        origin_stale = (origin_ver is None or origin_ver[0] != str(_PROMPT_ORIGIN_VERSION))
        deleted = set()
        reuse = rebind_only and indexed and not origin_stale and V2_PROVIDER_THREADS in tables
        if reuse:
            changed = set()
        else:
            # Deletion is an event, but its deferred purge need not be.
            # Revisit pending tombstones until the source drops them.
            pending = con.execute("SELECT value FROM schema_meta WHERE key='t3_pending_purges'").fetchone()
            schema = native.execute("PRAGMA schema_version").fetchone()[0]
            previous, tombstones = json.loads(pending[0]) if pending else (None, [])
            changed = t3_purpose.refresh(con, native, tables, full=full or origin_stale or previous != schema,
                                         deleted=tombstones)
        t3_delta.track(con)
        if not indexed or origin_stale:
            changed = None
        scope = changed
        if not reuse:
            external = _changed_links(con, native, tables)
            if scope is not None:
                scope = scope | external
            if changed is None:
                _import_turn_origins(con, native, path, totals)
            if changed:
                t3_delta.restrict(native, changed, prompt_only=True)
            if changed != set():
                _import_prompt_origins(con, native, totals, changed)
            if changed:
                t3_delta.restore(native, prompt_only=True)
        if con.execute("SELECT 1 FROM t3_purpose_rejects LIMIT 1").fetchone():
            scope = None
        if scope is not None:
            incoming = _v2_lineage(native, deleted, scope)
            bindings = set()
            for row in native.execute(f"SELECT * FROM {V2_PROVIDER_THREADS} WHERE thread_id IN"
                                      " (SELECT value FROM json_each(?))", (json.dumps(list(scope)),)):
                binding = _v2_native_ref(row)
                if binding:
                    bindings.add(binding[1])
            scope = t3_delta.tree_scope(con, scope, incoming, bindings)
        lineage = _v2_lineage(native, deleted, scope)
        if not reuse:
            con.execute("INSERT OR REPLACE INTO schema_meta VALUES('t3_pending_purges',?)",
                        (json.dumps([schema, sorted(deleted)]),))
            con.execute("INSERT OR REPLACE INTO schema_meta VALUES('t3_prompt_origin_version',?)",
                        (str(_PROMPT_ORIGIN_VERSION),))
        threads = _import_threads(con, native, totals, lineage, scope)
        links = _import_links(con, native, totals, lineage, scope)
        t3_delta.remember(con, scope, lineage, threads, _lineage_root)
        if not reuse:
            _import_spawns(con, native, totals, lineage)
            if changed:
                t3_delta.restrict(native, changed, prompt_only=True)
            if changed != set():
                _import_messages(con, native, totals, lineage)
            totals["prompt_origins"] = con.execute("SELECT count(*) FROM t3_native_prompt_origins").fetchone()[0]
        totals["user_messages_reclassified"] = _backfill_prompt_origins(con, scope)
        totals["responses_retouched"] = _retouch_response_turns(con, scope)
        from .. import intervention_evidence
        if scope is not None:
            con.execute("INSERT OR IGNORE INTO t3_dirty SELECT s.session_key FROM t3_scope x"
                        " CROSS JOIN t3_threads t ON t.thread_id=x.id JOIN sessions s ON s.native_id=t.native_session")
        intervention_evidence.backfill_root_reasons(con, scoped=scope is not None)
        aware = t3_purpose.aware_threads(con, scope)
        bound = _bind_trees(con, threads, links, lineage, aware, scope)
        totals["outcomes"] = _write_outcomes(con, links, scope)
        con.execute("DELETE FROM t3_dirty")
        if scope is not None:
            con.execute("DROP TABLE t3_scope")
        totals["v2_threads"] = len(lineage)
        if scope is not None:
            for field, table in (("threads", "cursors"), ("v2_threads", "members"), ("messages", "messages"),
                                 ("links", "active_links"), ("spawns", "spawns")):
                totals[field] = con.execute(f"SELECT count(*) FROM t3_{table}").fetchone()[0]
        totals["tasks"] = con.execute("SELECT count(*) FROM tasks").fetchone()[0] - task_count_before
        totals["sessions_bound"] = bound["sessions_bound"]
        con.execute(
            "INSERT INTO sources(harness, path, sha256, imported_at)"
            " VALUES(?,?,?,?) ON CONFLICT(harness, path) DO UPDATE SET"
            " imported_at=excluded.imported_at",
            (HARNESS, path, _state_marker(path), db.now()))
        totals["sources"] = 1
    except sqlite3.DatabaseError as exc:
        con.execute("ROLLBACK TO t3_refresh")
        totals["failed"].append({"path": path, "error": str(exc)})
    except BaseException:
        con.execute("ROLLBACK TO t3_refresh")
        raise
    finally:
        con.execute("RELEASE t3_refresh")
        try:
            native.close()
        except sqlite3.Error:
            pass
    return totals


def _state_marker(path: str) -> str:
    """A cheap change marker for the state file; never its contents."""
    try:
        st = os.stat(path)
    except OSError:
        return ""
    return f"size:{st.st_size}:mtime:{st.st_mtime_ns}"


def _record_malformed(con: sqlite3.Connection, path: str, totals: dict) -> None:
    totals["malformed"] += 1
    exists = con.execute(
        "SELECT 1 FROM import_errors WHERE harness=? AND source_path=?"
        " AND ordinal_num IS NULL AND error=?",
        (HARNESS, path, "unsupported_schema")).fetchone()
    if exists is None:
        con.execute(
            "INSERT INTO import_errors(harness, source_path, ordinal_num,"
            " error, line_excerpt, created_at) VALUES(?,?,?,?,?,?)",
            (HARNESS, path, None, "unsupported_schema", "", db.now()))


def _tables(native: sqlite3.Connection) -> set:
    try:
        return {r[0] for r in native.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
    except sqlite3.DatabaseError:
        return set()


def _legacy_events(native):
    # Only the V1 event vocabulary has thread.turn-start-requested.
    # The version index avoids reading V2 tool payloads on every refresh.
    if any(row[1] == "application_event_version" for row in native.execute("PRAGMA table_info(orchestration_events)")):
        return " AND application_event_version=1"
    return ""


def _import_turn_origins(con: sqlite3.Connection, native: sqlite3.Connection,
                         path: str, totals: dict) -> int:
    """Mirror client/server origin per native turn-start uuid.

    Joins ``projection_turns`` (native ``turn_id`` to T3
    ``pending_message_id``) against ``thread.turn-start-requested``
    events (T3 message id to ``actor_kind``). A native id is
    client-originated when any same-thread client event names its
    pending id, server-originated on an explicit server event, and
    otherwise absent: unknown stays unknown and is never stored.
    """
    tables = _tables(native)
    if "projection_turns" not in tables or "orchestration_events" not in tables:
        return 0
    try:
        turns = native.execute(
            "SELECT thread_id, turn_id, pending_message_id"
            " FROM projection_turns").fetchall()
        starts = native.execute(
            "SELECT stream_id, actor_kind, payload_json, occurred_at"
            " FROM orchestration_events WHERE event_type=?" + _legacy_events(native),
            (TURN_START_EVENT,)).fetchall()
    except sqlite3.DatabaseError:
        return 0
    # T3 message id -> (thread, actor, occurred_at) for well-formed
    # turn-start events.
    actors: dict[str, tuple[str, str, str | None]] = {}
    for row in starts:
        try:
            payload = json.loads(row["payload_json"] or "{}")
        except (ValueError, TypeError):
            _record_malformed(con, path, totals)
            continue
        actor = row["actor_kind"]
        message_id = payload.get("messageId") if isinstance(payload, dict) else None
        thread = payload.get("threadId") if isinstance(payload, dict) else None
        if actor not in ACTORS or not _valid_id(message_id) \
                or not _valid_id(thread):
            _record_malformed(con, path, totals)
            continue
        occurred = row["occurred_at"] \
            if isinstance(row["occurred_at"], str) else None
        key = (message_id, thread)
        if key not in actors:
            actors[key] = (thread, actor, occurred)
        elif actors[key][1] == "server" and actor == "client":
            # A human turn wins over a server dispatch for the same id.
            actors[key] = (thread, actor, occurred)
    mapped = 0
    for row in turns:
        turn_id = _valid_id(row["turn_id"])
        pending = row["pending_message_id"]
        thread = _valid_id(row["thread_id"])
        if turn_id is None or thread is None:
            _record_malformed(con, path, totals)
            continue
        if not _valid_id(pending):
            # No T3 message: no origin evidence (a continuation or a
            # rotated session fragment). Unknown stays unknown.
            continue
        hit = actors.get((pending, thread))
        if hit is None:
            continue
        _, actor, occurred_at = hit
        con.execute(
            "INSERT INTO t3_turn_origins(message_id, thread_id, actor_kind,"
            " occurred_at) VALUES(?,?,?,?)"
            " ON CONFLICT(message_id) DO UPDATE SET"
            " actor_kind=CASE WHEN excluded.actor_kind='client'"
            " THEN 'client' ELSE t3_turn_origins.actor_kind END,"
            " thread_id=excluded.thread_id,"
            " occurred_at=COALESCE(excluded.occurred_at,"
            " t3_turn_origins.occurred_at)",
            (turn_id, thread, actor, occurred_at))
        mapped += 1
    totals["turns_mapped"] = mapped
    return mapped


def _changed_links(con, native, tables):
    """These independent tables have no event anchor. Compare per owner."""
    hashes = {}
    for table in ("fork_thread_issue_links", "projection_thread_pull_requests", "provider_session_runtime"):
        if table in tables:
            for row in native.execute(f"SELECT * FROM {table}"):
                thread = _valid_id(row["thread_id"])
                if thread:
                    hashes.setdefault(thread, hashlib.sha256()).update(repr(tuple(row)).encode())
    current = {t: h.hexdigest() for t, h in hashes.items()}
    old = con.execute("SELECT value FROM schema_meta WHERE key='t3_links_digest'").fetchone()
    previous = json.loads(old[0]) if old else {}
    con.execute("INSERT OR REPLACE INTO schema_meta VALUES('t3_links_digest',?)", (json.dumps(current),))
    return {t for t in previous.keys() | current.keys() if previous.get(t) != current.get(t)}


def _restriction(scope):
    if scope is None:
        return "", ()
    return " WHERE thread_id IN (SELECT value FROM json_each(?))", (json.dumps(list(scope)),)


def _v2_lineage(native: sqlite3.Connection, deleted: set, scope=None) -> dict:
    """V2 thread id -> parent, root, creation time, PR link payloads and
    who opened it (client, server or None, as for prompt origins).

    Empty when the database has no V2 tables (a V1 ``state.sqlite``).
    """
    out: dict = {}
    if V2_THREADS not in _tables(native):
        return out
    try:
        cols = {r[1] for r in native.execute(f"PRAGMA table_info({V2_THREADS})")}
        where, args = _restriction(scope)
        tombstone = "deleted_at" if "deleted_at" in cols else "NULL"
        rows = native.execute(
            f"SELECT thread_id, created_at, {tombstone} AS deleted_at,"
            " json_extract(payload_json, '$.createdBy') AS created_by,"
            " json_extract(payload_json, '$.creationSource') AS source,"
            " json_extract(payload_json, '$.lineage') AS lineage,"
            " json_extract(payload_json, '$.pullRequests') AS prs"
            f" FROM {V2_THREADS}" + where, args).fetchall()
    except sqlite3.DatabaseError:
        return out
    legacy = set()
    if V2_LEGACY_IMPORTS in _tables(native):
        try:
            legacy = {r[0] for r in native.execute(
                f"SELECT thread_id FROM {V2_LEGACY_IMPORTS}")}
        except sqlite3.DatabaseError:
            legacy = set()
    for row in rows:
        if row["deleted_at"] is not None:
            deleted.add(row["thread_id"])
        thread_id = _valid_id(row["thread_id"])
        if thread_id is None:
            continue
        parent = root = None
        try:
            lineage = json.loads(row["lineage"]) if row["lineage"] else None
        except (ValueError, TypeError):
            lineage = None
        try:
            prs = json.loads(row["prs"]) if isinstance(row["prs"], str) else []
        except (ValueError, TypeError):
            prs = []
        if isinstance(lineage, dict):
            parent = _valid_id(lineage.get("parentThreadId"))
            root = _valid_id(lineage.get("rootThreadId"))
        out[thread_id] = {
            "parent": parent if parent != thread_id else None,
            "root": root or (None if parent else thread_id),
            "created_at": row["created_at"]
            if isinstance(row["created_at"], str) else None,
            "prs": prs if isinstance(prs, list) else [],
            # Chromeria's legacy import marks every V1 thread created by
            # the system from the server: no evidence of who opened it.
            "opened_by": None if thread_id in legacy
            else _prompt_actor_of(row["created_by"], row["source"])}
    # A child whose lineage names no root inherits its parent's.
    for thread_id, entry in out.items():
        if entry["root"] is None:
            entry["root"] = _lineage_root(entry["parent"], out) \
                if entry["parent"] not in (None, thread_id) else thread_id
    return out


def _v2_native_ref(row) -> tuple[str, str] | None:
    """The driver and native session ID of a consistent, strong V2 reference."""
    try:
        payload = json.loads(row["payload_json"] or "{}")
    except (ValueError, TypeError):
        return None
    ref = payload.get("nativeThreadRef") if isinstance(payload, dict) else None
    if not isinstance(ref, dict) or ref.get("strength") != "strong":
        return None
    column = row["driver"] if "driver" in row.keys() else None
    driver = column or payload.get("driver") or ref.get("driver") or row["provider"]
    if (not isinstance(driver, str) or driver not in DRIVER_HARNESSES
            or payload.get("driver", driver) != driver or ref.get("driver", driver) != driver):
        return None
    sid = _valid_id(ref.get("nativeId"))
    return (driver, sid) if sid else None


def _prompt_actor_of(created_by, source, *, payload=None, harness=None) -> str | None:
    """V2 message authorship as a turn origin; unknown stays None.

    Only ``createdBy=user`` from a known client surface is a person.
    Chromeria's legacy import labels every copied V1 user message
    ``createdBy=user`` from ``server``; that is no human evidence.
    A message carrying a Chromeria sender thread, linked sender or
    scheduled task id is server-originated. Antigravity can distinguish a
    literal client paste from a sender header added during delivery.
    """
    if isinstance(payload, dict) and (
            _valid_id(payload.get("senderThreadId"))
            or isinstance(payload.get("linkedSender"), dict)
            or _valid_id(payload.get("scheduledTaskId"))):
        return "server"
    if created_by in ("agent", "system"):
        return "server"
    if created_by == "user" and source in CLIENT_SOURCES:
        if isinstance(payload, dict):
            from .. import intervention_evidence
            text = payload.get("text")
            reason = intervention_evidence.server_envelope_reason(text)
            if reason and not (harness == "antigravity" and reason == "t3_agent_envelope"):
                return None
        return "client"
    return None


def _claim_owner(thread):
    # Delegated thread IDs can exceed MAX_ID. Only equality is needed to
    # retire claims, so the owner key need not retain the native string.
    return hashlib.sha256(thread.encode()).hexdigest()


PROMPT_BATCH = 500


def _collect_claims(native, historical, claims, fingerprints, threads=None) -> bool:
    """Add the prompt claims of these threads, or of every thread the connection shows.

    False when the source lacks a column these joins need.
    """
    batch, among = (), ""
    if threads is not None:
        batch, among = (json.dumps(threads),), "thread_id IN (SELECT value FROM json_each(?))"
    where = " WHERE " + among if among else ""
    try:
        providers = native.execute(
            f"SELECT * FROM {V2_PROVIDER_THREADS}{where}", batch).fetchall()
        runs = {r["run_id"]: r for r in native.execute(
            f"SELECT run_id, thread_id, payload_json FROM {V2_RUNS}{where}", batch)}
        attempts = {r["attempt_id"]: r for r in native.execute(
            f"SELECT attempt_id, run_id, thread_id, provider_thread_id FROM {V2_RUN_ATTEMPTS}{where}", batch)}
        messages = {r["message_id"]: r for r in native.execute(
            f"SELECT * FROM {V2_MESSAGES} WHERE role='user'{' AND ' + among if among else ''}", batch)}
        turns = native.execute(
            f"SELECT * FROM {V2_PROVIDER_TURNS}"
            + (f" WHERE run_attempt_id IN (SELECT attempt_id FROM {V2_RUN_ATTEMPTS}{where})" if among else ""),
            batch).fetchall()
    except sqlite3.DatabaseError:
        return False
    sessions = {}
    for row in providers:
        binding = _v2_native_ref(row)
        if binding and binding[0] != "antigravity":
            driver, sid = binding
            sessions[row["provider_thread_id"]] = (DRIVER_HARNESSES[driver], sid, row["thread_id"], driver)
    by_run = {}
    for message in messages.values():
        by_run.setdefault((message["thread_id"], message["run_id"]), []).append(message)
    for turn in turns:
        attempt = attempts.get(turn["run_attempt_id"])
        provider = sessions.get(turn["provider_thread_id"])
        if attempt is None:
            continue
        coord = ((turn["provider_turn_id"], turn["run_attempt_id"],
                  attempt["run_id"], turn["provider_thread_id"])
                 if "provider_turn_id" in turn.keys() else None)
        if coord is not None and coord in historical:
            evidence = historical[coord]
            if evidence is None:
                continue
            key, thread, validation, expected_ids = evidence
            driver, harness = _HISTORICAL_VALIDATIONS[validation]
            prefix = harness + ":"
            if not key.startswith(prefix):
                continue
            session = key[len(prefix):]
        elif provider is not None:
            harness, session, thread, driver = provider
            expected_ids = None
        else:
            continue
        run = runs.get(attempt["run_id"])
        if run is None or run["thread_id"] != thread or attempt["thread_id"] != thread \
                or attempt["provider_thread_id"] != turn["provider_thread_id"]:
            continue
        try:
            run_data = json.loads(run["payload_json"])
            mid = run_data.get("userMessageId")
            message = messages.get(mid)
            turn_data = json.loads(turn["payload_json"])
            ref = turn_data.get("nativeTurnRef")
            candidates = by_run.get((thread, run["run_id"]), [])
            if message is None or message["thread_id"] != thread or message["run_id"] != run["run_id"]:
                continue
            message = t3_purpose.turn_message(candidates, turn_data.get("startedAt") or dict(turn).get("started_at"))
            if harness == "antigravity" and message is not None:
                message = t3_purpose.antigravity_message(native, thread, run_data, turn["run_attempt_id"], message)
            if message is None:
                continue
            if (not isinstance(ref, dict) or ref.get("driver") != driver
                    or ref.get("strength") not in ("strong", "weak")):
                continue
            native_id = _valid_id(ref.get("nativeId"))
            payload = json.loads(message["payload_json"])
            actor = _prompt_actor_of(
                payload.get("createdBy"), payload.get("creationSource"), payload=payload, harness=harness)
        except (ValueError, TypeError, AttributeError):
            continue
        if native_id is None or actor is None:
            continue
        local = harness == "grok" or (harness == "antigravity" and native_id.startswith("step:"))
        if expected_ids is not None and native_id not in expected_ids:
            continue
        identity = f"{harness}:{session}:{native_id}" if local else f"{harness}:{native_id}"
        if isinstance(thread, str):
            claim = (_claim_owner(thread), f"{harness}:{session}", identity, actor)
            claims.add(claim)
            text = payload.get("text")
            if isinstance(text, str) and text:
                redacted = privacy.redact_secrets(text)
                fingerprints.add((*claim, len(redacted), text_hash(redacted),
                                  len(HANDOFF_END.findall(redacted))))
    return True


def _import_prompt_origins(con: sqlite3.Connection,
                           native: sqlite3.Connection, totals: dict, changed=()) -> None:
    """Join each run's author to its provider turn's native identity.

    Run attempts retain retries and rotated sessions. No text, positional
    matching or synthetic turn-id interpretation is evidence of authorship.
    A reference that no native message or turn has is simply unmatched.
    """
    def previous_messages():
        return con.execute(
            "SELECT DISTINCT u.native_id,u.alias_id,u.session_key FROM user_messages u"
            " JOIN t3_native_prompt_origins o ON o.session_key=u.session_key"
            " AND o.native_id IN (u.native_id,u.alias_id)"
            " WHERE u.session_key LIKE 'claude:%' AND u.kind IN ('genuine','synthetic')"
            + (" AND u.session_key IN (SELECT session_key FROM affected_origins)" if changed else "")
        ).fetchall()

    previous = [] if changed else previous_messages()
    # Native identities can be claimed by more than one thread. Keep each
    # claim so revisiting one thread cannot erase another thread's evidence.
    con.execute("CREATE TABLE IF NOT EXISTS t3_prompt_claims(thread_id TEXT,session_key TEXT,"
                "native_id TEXT,actor_kind TEXT,PRIMARY KEY(thread_id,session_key,native_id,actor_kind))")
    con.execute("CREATE INDEX IF NOT EXISTS t3_claim_identity ON t3_prompt_claims(session_key,native_id)")
    # Retire request fingerprints with their owner on full and delta imports.
    con.execute("CREATE TABLE IF NOT EXISTS t3_request_boundaries("
                "thread_id TEXT,session_key TEXT,native_id TEXT,actor_kind TEXT,"
                "chars INTEGER,digest TEXT,markers INTEGER,"
                "PRIMARY KEY(session_key,native_id,thread_id,actor_kind,chars,digest),"
                "FOREIGN KEY(thread_id,session_key,native_id,actor_kind)"
                " REFERENCES t3_prompt_claims ON DELETE CASCADE)")
    if changed:
        ids = (json.dumps([_claim_owner(t) for t in changed]),)
        affected = set(map(tuple, con.execute("SELECT session_key,native_id FROM t3_prompt_claims"
                         " WHERE thread_id IN (SELECT value FROM json_each(?))", ids)))
        con.execute("DELETE FROM t3_prompt_claims WHERE thread_id IN (SELECT value FROM json_each(?))", ids)
    else:
        con.execute("DELETE FROM t3_prompt_claims")
        con.execute("DELETE FROM t3_native_prompt_origins")
    totals["prompt_origins"] = 0
    tables = _tables(native)
    required = {V2_MESSAGES, V2_RUNS, V2_PROVIDER_THREADS,
                V2_PROVIDER_TURNS, V2_RUN_ATTEMPTS}
    if not required <= tables:
        _clear_retired_actors(con, previous)
        return
    # A resumed or rotated provider thread can point at a replacement session.
    # Use the same validated attempt and turn as usage across all harnesses,
    # even if the current cursor changed or is absent. Never move a validated
    # historical turn onto a later rotated session.
    placeholders = ",".join("?" for _ in _HISTORICAL_VALIDATIONS)
    params = list(_HISTORICAL_VALIDATIONS)
    thread_filter = ""
    if changed:
        thread_filter = " AND r.thread_id IN (SELECT value FROM json_each(?))"
        params.append(json.dumps(list(changed)))
    historical = {}
    for turn, aid, run, pt, key, thread, identity, validation in con.execute(
            "SELECT i.provider_turn_id,i.attempt_id,i.run_id,a.provider_thread_id,"
            " i.session_key,r.thread_id,i.native_id,i.validation FROM t3_purpose_inputs i"
            " JOIN t3_purpose_attempts a USING(attempt_id,run_id)"
            " JOIN t3_purpose_runs r USING(run_id)"
            f" WHERE i.validation IN ({placeholders}){thread_filter}",
            params):
        coord = (turn, aid, run, pt)
        prev = historical.get(coord)
        if prev is None:
            if coord not in historical:
                historical[coord] = (key, thread, validation, {identity})
        elif prev[:3] == (key, thread, validation):
            prev[3].add(identity)
        else:
            historical[coord] = None
    claims, fingerprints = set(), set()
    if changed:
        readable = _collect_claims(native, historical, claims, fingerprints)
    else:
        # Every join stays inside one thread, so message bodies are held for
        # a batch of threads and never for the whole database.
        try:
            threads = [r[0] for r in native.execute(
                f"SELECT DISTINCT thread_id FROM {V2_RUN_ATTEMPTS} WHERE thread_id IS NOT NULL")]
            readable = True
        except sqlite3.DatabaseError:
            threads, readable = [], False
        for start in range(0, len(threads), PROMPT_BATCH):
            readable = _collect_claims(native, historical, claims, fingerprints,
                                       threads[start:start + PROMPT_BATCH])
            if not readable:
                break
    if not readable:
        _clear_retired_actors(con, previous)
        return
    con.executemany("INSERT INTO t3_prompt_claims VALUES(?,?,?,?)", claims)
    con.executemany("INSERT INTO t3_request_boundaries VALUES(?,?,?,?,?,?,?)", fingerprints)
    scope = ""
    if changed:
        affected.update((key, nid) for _, key, nid, _ in claims)
        con.execute("CREATE TEMP TABLE affected_origins(session_key,native_id,PRIMARY KEY(session_key,native_id))")
        con.executemany("INSERT INTO affected_origins VALUES(?,?)", affected)
        # A first claim by another thread can invalidate an existing origin.
        # Capture prior matches after collecting both old and incoming IDs.
        previous = previous_messages()
        scope = " WHERE (session_key,native_id) IN affected_origins"
        con.execute("DELETE FROM t3_native_prompt_origins" + scope)
    con.execute("INSERT INTO t3_native_prompt_origins SELECT session_key,native_id,min(actor_kind)"
                " FROM t3_prompt_claims" + scope + " GROUP BY session_key,native_id"
                " HAVING min(actor_kind)=max(actor_kind)")
    if changed:
        con.execute("DROP TABLE affected_origins")
        totals["messages"] = con.execute("SELECT count(*) FROM t3_messages").fetchone()[0]
    totals["prompt_origins"] = con.execute("SELECT count(*) FROM t3_native_prompt_origins").fetchone()[0]
    totals["v2_runs"] = native.execute(f"SELECT count(*) FROM main.{V2_RUNS}").fetchone()[0]
    _clear_retired_actors(con, previous)


def _clear_retired_actors(con: sqlite3.Connection, previous: list) -> None:
    """A formerly matched SDK input stays counted when its origin is removed."""
    from .claude import native_kind, prompt_native_id, restore_native_excerpts

    retired = []
    for row in previous:
        identity = prompt_native_id(row)
        if turn_actor(con, identity.partition(":")[2]) or prompt_actor(
                con, row["session_key"], identity):
            continue
        kind = native_kind(con, row["native_id"]) or "unknown"
        con.execute("UPDATE user_messages SET kind=?,is_genuine=?,"
                    " text_excerpt=CASE WHEN ?='genuine' THEN text_excerpt ELSE '' END"
                    " WHERE native_id=?", (kind, 1 if kind == "genuine" else 0, kind, row["native_id"]))
        if kind == "genuine":
            retired.append(row["native_id"])
    restore_native_excerpts(con, retired)


def _cursor_session(adapter_key, cursor: dict) -> str | None:
    """The native session id inside a resume cursor, or None."""
    if not isinstance(cursor, dict):
        return None
    if adapter_key == "claudeAgent":
        return _valid_id(cursor.get("resume"))
    if adapter_key == "codex":
        return _valid_id(cursor.get("threadId"))
    if adapter_key == "opencode":
        return _valid_id(cursor.get("sessionId"))
    return None


def _import_threads(con: sqlite3.Connection, native: sqlite3.Connection,
                    totals: dict, lineage: dict | None = None, scope=None) -> dict:
    """Mirror thread to native-session rows. Returns thread -> sessions.

    ``t3_threads`` keeps one row per thread (the latest V2 provider
    thread, else the V1 cursor); the returned map holds every native
    session a thread ran, which is what binding uses.
    """
    lineage = lineage or {}
    result: dict[str, list] = {}
    # Without V2 creation evidence (V1 threads, legacy imports), the first
    # turn start says who opened the thread.
    first_turn = {}
    if "orchestration_events" in _tables(native):
        for r in native.execute(
                "SELECT stream_id, actor_kind FROM orchestration_events"
                " WHERE event_type=? AND occurred_at IS NOT NULL" + _legacy_events(native) +
                " ORDER BY occurred_at, sequence", (TURN_START_EVENT,)):
            # Read the raw first turn even when it has no projection/native
            # mapping. An unknown first actor cannot be replaced by a later one.
            first_turn.setdefault(r["stream_id"],
                                  r["actor_kind"] if r["actor_kind"] in ACTORS else None)

    def opened_by(thread_id):
        evidence = (lineage.get(thread_id) or {}).get("opened_by")
        return evidence or first_turn.get(thread_id)
    rows = []
    if "provider_session_runtime" in _tables(native):
        try:
            rows = native.execute(
                "SELECT thread_id, provider_name, adapter_key,"
                " resume_cursor_json FROM provider_session_runtime").fetchall()
        except sqlite3.DatabaseError:
            rows = []
    seen = 0
    for row in rows:
        thread_id = _valid_id(row["thread_id"])
        if thread_id is None:
            totals["malformed"] += 1
            continue
        try:
            cursor = json.loads(row["resume_cursor_json"] or "{}")
        except (ValueError, TypeError):
            totals["malformed"] += 1
            continue
        if scope is not None and thread_id not in scope:
            continue
        native_session = _cursor_session(row["adapter_key"], cursor)
        if native_session is None:
            # Unknown provider or cursor shape (Ghostty bodies, future
            # adapters): out of scope, skipped without guessing.
            totals["malformed"] += 1
            continue
        provider = row["provider_name"]
        con.execute(
            "INSERT INTO t3_threads(thread_id, root_thread_id, provider,"
            " adapter_key, native_session, opened_by) VALUES(?,?,?,?,?,?)"
            " ON CONFLICT(thread_id) DO UPDATE SET"
            " root_thread_id=excluded.root_thread_id,"
            " provider=excluded.provider, adapter_key=excluded.adapter_key,"
            " native_session=excluded.native_session,"
            " opened_by=excluded.opened_by",
            (thread_id, _lineage_root(thread_id, lineage),
             provider if isinstance(provider, str) else None,
             row["adapter_key"]
             if isinstance(row["adapter_key"], str) else None,
             native_session, opened_by(thread_id)))
        result.setdefault(thread_id, []).append(native_session)
        seen += 1
    if V2_PROVIDER_THREADS in _tables(native):
        try:
            where, args = _restriction(scope)
            v2_rows = native.execute(
                f"SELECT * FROM {V2_PROVIDER_THREADS}" + where +
                " ORDER BY updated_at, provider_thread_id", args).fetchall()
        except sqlite3.DatabaseError:
            v2_rows = []
        for row in v2_rows:
            thread_id = _valid_id(row["thread_id"])
            binding = _v2_native_ref(row)
            if thread_id is None or binding is None:
                totals["malformed"] += 1
                continue
            con.execute(
                "INSERT INTO t3_threads(thread_id, root_thread_id, provider,"
                " adapter_key, native_session, opened_by) VALUES(?,?,?,?,?,?)"
                " ON CONFLICT(thread_id) DO UPDATE SET"
                " root_thread_id=excluded.root_thread_id,"
                " provider=excluded.provider,"
                " adapter_key=excluded.adapter_key,"
                " native_session=excluded.native_session,"
                " opened_by=excluded.opened_by",
                (thread_id, _lineage_root(thread_id, lineage), row["provider"],
                 row["provider"], binding[1], opened_by(thread_id)))
            sessions = result.setdefault(thread_id, [])
            sessions.append((DRIVER_HARNESSES[binding[0]], binding[1]))
            seen += 1
    totals["threads"] = seen
    return result


def _pr_link(thread_id, host, repository, number, url, source, linked_at,
             snapshot) -> dict | None:
    valid = _valid_link(host, repository, number, url)
    if thread_id is None or valid is None:
        return None
    host, repository, number, url = valid
    state = head = None
    if isinstance(snapshot, dict) and isinstance(snapshot.get("state"), str):
        state = snapshot["state"][:32] or None
    if isinstance(snapshot, dict) and isinstance(snapshot.get("headBranch"), str) \
            and BRANCH_RE.match(snapshot["headBranch"]):
        head = snapshot["headBranch"]
    return {"thread_id": thread_id, "kind": "pr", "host": host,
            "repository": repository, "number": number, "url": url,
            "source": source if source in LINK_SOURCES else None,
            "state": state, "head_branch": head,
            "linked_at": linked_at if isinstance(linked_at, str) else None}


def _import_links(con: sqlite3.Connection, native: sqlite3.Connection,
                  totals: dict, lineage: dict | None = None, scope=None) -> list:
    """Mirror PR and Issue links with PR snapshot state.

    V2 thread ``pullRequests`` follow the frozen V1 rows; for the same
    thread and PR the V2 snapshot wins, so each link is written once.
    """
    links = []
    tables = _tables(native)
    if "projection_thread_pull_requests" in tables:
        try:
            rows = native.execute(
                "SELECT thread_id, host, repository, number, url, source,"
                " linked_at, snapshot_json"
                " FROM projection_thread_pull_requests").fetchall()
        except sqlite3.DatabaseError:
            rows = []
        for row in rows:
            try:
                snapshot = json.loads(row["snapshot_json"] or "{}")
            except (ValueError, TypeError):
                snapshot = None
            link = _pr_link(_valid_id(row["thread_id"]), row["host"],
                            row["repository"], row["number"], row["url"],
                            row["source"], row["linked_at"], snapshot)
            if link is None:
                totals["malformed"] += 1
                continue
            links.append(link)
    for thread_id, entry in sorted((lineage or {}).items()):
        for pr in entry["prs"]:
            link = _pr_link(thread_id, *(
                pr.get(k) if isinstance(pr, dict) else None
                for k in ("host", "repository", "number", "url", "source",
                          "linkedAt", "snapshot")))
            if link is None:
                totals["malformed"] += 1
                continue
            links.append(link)
    if "fork_thread_issue_links" in tables:
        try:
            rows = native.execute(
                "SELECT thread_id, host, repository, number, url, source,"
                " linked_at FROM fork_thread_issue_links").fetchall()
        except sqlite3.DatabaseError:
            rows = []
        for row in rows:
            thread_id = _valid_id(row["thread_id"])
            valid = _valid_link(row["host"], row["repository"],
                                row["number"], row["url"])
            if thread_id is None or valid is None:
                totals["malformed"] += 1
                continue
            host, repository, number, url = valid
            source = row["source"]
            links.append({"thread_id": thread_id, "kind": "issue",
                          "host": host, "repository": repository,
                          "number": number, "url": url,
                          "source": source if source in LINK_SOURCES else None,
                          "state": None, "linked_at": row["linked_at"]
                          if isinstance(row["linked_at"], str) else None})
    unique: dict[tuple, dict] = {}
    for link in links:
        unique[(link["thread_id"], link["kind"], link["host"], link["repository"],
                link["number"])] = link
    links = [link for link in unique.values() if scope is None or link["thread_id"] in scope]
    for link in links:
        con.execute(
            "INSERT INTO t3_links(thread_id, kind, host, repository, number,"
            " url, source, state, linked_at, head_branch) VALUES(?,?,?,?,?,?,?,?,?,?)"
            " ON CONFLICT(thread_id, kind, host, repository, number) DO UPDATE SET"
            " host=excluded.host, url=excluded.url, source=excluded.source,"
            " state=excluded.state, linked_at=excluded.linked_at,"
            " head_branch=COALESCE(excluded.head_branch, t3_links.head_branch)",
            (link["thread_id"], link["kind"], link["host"],
             link["repository"], link["number"], link["url"],
             link["source"], link["state"], link["linked_at"],
             link.get("head_branch")))
    totals["links"] = len(links)
    return links


def _import_spawns(con: sqlite3.Connection, native: sqlite3.Connection,
                   totals: dict, lineage: dict | None = None) -> None:
    """Mirror every child thread's parent, depth and creation time.

    V1 ``sub.`` ids carry their parent; V2 children carry it in lineage.
    """
    lineage = lineage or {}
    totals["spawns"] = 0
    for thread_id, entry in sorted(lineage.items()):
        if entry["parent"] is None:
            continue
        con.execute(
            "INSERT INTO t3_spawns(thread_id, parent_thread_id, depth,"
            " created_at) VALUES(?,?,?,?) ON CONFLICT(thread_id) DO UPDATE"
            " SET parent_thread_id=excluded.parent_thread_id,"
            " depth=excluded.depth, created_at=excluded.created_at",
            (thread_id, entry["parent"], _lineage_depth(thread_id, lineage),
             entry["created_at"]))
        totals["spawns"] += 1
    if "projection_threads" not in _tables(native):
        return
    try:
        rows = native.execute(
            "SELECT thread_id, created_at FROM projection_threads"
            " WHERE thread_id LIKE 'sub.%'").fetchall()
    except sqlite3.DatabaseError:
        return
    for row in rows:
        if row["thread_id"] in lineage:
            continue
        thread_id = _valid_id(row["thread_id"])
        parent = parent_thread(thread_id) if thread_id else None
        if parent is None:
            totals["malformed"] += 1
            continue
        con.execute(
            "INSERT INTO t3_spawns(thread_id, parent_thread_id, depth,"
            " created_at) VALUES(?,?,?,?) ON CONFLICT(thread_id) DO UPDATE"
            " SET created_at=excluded.created_at",
            (thread_id, parent, spawn_depth(thread_id),
             row["created_at"] if isinstance(row["created_at"], str)
             else None))
        totals["spawns"] += 1


def _import_messages(con: sqlite3.Connection, native: sqlite3.Connection,
                     totals: dict, lineage: dict | None = None) -> None:
    """Mirror attributed message_thread deliveries: ids and time only.

    Chromeria prefixes a delivery only when the target is not the
    sender's child, so every prefixed message is one the report lists.
    Only the whole first line, the attribution, is read, so a title of
    any length parses; the body never leaves T3.
    """
    lineage = lineage or {}
    totals["messages"] = 0
    if V2_MESSAGES in _tables(native):
        _import_v2_messages(con, native, totals, lineage)
    if "projection_thread_messages" not in _tables(native):
        return
    try:
        rows = native.execute(
            "SELECT message_id, thread_id, created_at,"
            " CASE WHEN instr(text, char(10))>0"
            " THEN substr(text, 1, instr(text, char(10))-1) ELSE text END"
            " AS head FROM projection_thread_messages"
            " WHERE role='user' AND text LIKE '[Message from %'").fetchall()
    except sqlite3.DatabaseError:
        return
    for row in rows:
        message_id = _valid_id(row["message_id"])
        target = _valid_id(row["thread_id"])
        head = row["head"] if isinstance(row["head"], str) else ""
        match = MESSAGE_FROM_RE.match(head)
        sender = _valid_id(match.group(1)) if match else None
        if message_id is None or target is None or sender is None:
            totals["malformed"] += 1
            continue
        con.execute(
            "INSERT INTO t3_messages(message_id, sender_thread_id,"
            " target_thread_id, sent_at) VALUES(?,?,?,?)"
            " ON CONFLICT(message_id) DO NOTHING",
            (message_id, sender, target,
             row["created_at"] if isinstance(row["created_at"], str)
             else None))
        totals["messages"] += 1


def _import_v2_messages(con: sqlite3.Connection, native: sqlite3.Connection,
                        totals: dict, lineage: dict) -> None:
    """Mirror V2 ``senderThreadId`` deliveries not into the sender's child.

    V2 records the sender directly instead of an attribution line; the
    same rule applies: a parent briefing its own child is not listed.
    Only agent-sent messages count; Chromeria's own system notices (a
    stale child, a finished task) are not deliveries.
    """
    try:
        rows = native.execute(
            "SELECT message_id, thread_id, created_at,"
            " json_extract(payload_json, '$.senderThreadId') AS sender"
            f" FROM {V2_MESSAGES} WHERE role='user'"
            " AND json_extract(payload_json, '$.createdBy')='agent'"
            " AND json_extract(payload_json, '$.senderThreadId') IS NOT NULL"
        ).fetchall()
    except sqlite3.DatabaseError:
        return
    for row in rows:
        message_id = _valid_id(row["message_id"])
        target = _valid_id(row["thread_id"])
        sender = _valid_id(row["sender"])
        if message_id is None or target is None or sender is None:
            totals["malformed"] += 1
            continue
        if sender == target or _lineage_parent(target, lineage) == sender:
            continue
        con.execute(
            "INSERT INTO t3_messages(message_id, sender_thread_id,"
            " target_thread_id, sent_at) VALUES(?,?,?,?)"
            " ON CONFLICT(message_id) DO NOTHING",
            (message_id, sender, target,
             row["created_at"] if isinstance(row["created_at"], str)
             else None))
        totals["messages"] += 1


def _reclassify(con: sqlite3.Connection, native_id: str, sub,
                actor: str) -> bool:
    """Move one submission to its T3 origin; True when it changed."""
    from .claude import prompt_origin_allowed

    if not prompt_origin_allowed(con, native_id):
        return False
    want = "genuine" if actor == "client" else "synthetic"
    if sub["kind"] == want and (want == "synthetic" or sub["turn_id"]):
        return False
    con.execute(
        "UPDATE user_messages SET kind=?, is_genuine=?,"
        " text_excerpt=CASE WHEN ?='synthetic' THEN '' ELSE text_excerpt END WHERE native_id=?",
        (want, 1 if want == "genuine" else 0, want, native_id))
    if want == "genuine" and not sub["turn_id"]:
        con.execute("UPDATE user_messages SET turn_id=? WHERE native_id=?",
                    (native_id, native_id))
    return True


def _backfill_prompt_origins(con: sqlite3.Connection, scope=None) -> int:
    """Reclassify Claude inputs by native identity, preserving transcript markers."""
    from .claude import prompt_native_id, restore_native_excerpts

    rows = con.execute(
        "SELECT native_id, alias_id, session_key, kind, turn_id FROM user_messages"
        " WHERE session_key LIKE 'claude:%' AND kind IN ('synthetic','genuine','unknown')"
        + (" AND session_key IN t3_dirty" if scope is not None else "")).fetchall()
    changed = 0
    restored = []
    for row in rows:
        identity = prompt_native_id(row)
        actor = turn_actor(con, identity.partition(":")[2]) or prompt_actor(
            con, row["session_key"], identity)
        if actor and _reclassify(con, row["native_id"], row, actor):
            changed += 1
            if actor == "client":
                restored.append(row["native_id"])
    restore_native_excerpts(con, restored)
    return changed


def _retouch_response_turns(con: sqlite3.Connection, scope=None) -> int:
    """Join orphaned responses to their reclassified genuine turns.

    Responses imported while their prompt read ``synthetic`` carry a
    stale or missing ``turn_id``. Per source file, a response whose turn
    is missing or names no genuine submission joins the latest preceding
    genuine submission by ordinal; responses already on a genuine turn
    and responses before the first genuine prompt stay untouched.
    """
    try:
        genuine = con.execute(
            "SELECT session_key, source_id, ordinal_num, turn_id"
            " FROM user_messages WHERE is_genuine=1 AND turn_id IS NOT NULL"
            " AND session_key LIKE 'claude:%'"
            + (" AND session_key IN t3_dirty" if scope is not None else "")).fetchall()
    except sqlite3.DatabaseError:
        return 0
    by_scope: dict[tuple, list] = {}
    for sub in genuine:
        by_scope.setdefault(
            (sub["session_key"], sub["source_id"]), []).append(sub)
    for turns in by_scope.values():
        turns.sort(key=lambda s: (s["ordinal_num"]
                                  if isinstance(s["ordinal_num"], int)
                                  else 10 ** 18))
    known_turns = {s["turn_id"] for turns in by_scope.values()
                   for s in turns}
    retouched = 0
    for (session_key, source_id), turns in by_scope.items():
        try:
            responses = con.execute(
                "SELECT response_id, ordinal_num, turn_id FROM responses"
                " WHERE session_key=? AND source_id=? AND is_overlap=0",
                (session_key, source_id)).fetchall()
        except sqlite3.DatabaseError:
            continue
        for resp in responses:
            if resp["turn_id"] in known_turns:
                continue
            ordinal = resp["ordinal_num"]
            if not isinstance(ordinal, int):
                continue
            owner = None
            for sub in turns:
                sub_ord = sub["ordinal_num"]
                if isinstance(sub_ord, int) and sub_ord <= ordinal:
                    owner = sub["turn_id"]
                else:
                    break
            if owner is None or owner == resp["turn_id"]:
                continue
            con.execute("UPDATE responses SET turn_id=? WHERE response_id=?",
                        (owner, resp["response_id"]))
            retouched += 1
    return retouched


def claude_turn_sessions(con: sqlite3.Connection, thread_id: str) -> set:
    """Historical sessions proved by a thread's native Claude user uuids.

    A queue-first row keeps its ledger key and stores the matched user uuid
    in alias_id. Canonical user rows instead alias an enqueue, which is not
    a native turn uuid and must not establish a thread/session link.
    """
    try:
        return {row["session_key"] for row in con.execute(
            "SELECT DISTINCT s.session_key FROM user_messages s"
            " JOIN t3_turn_origins o ON s.native_id='claude:' || o.message_id"
            " OR (s.native_id LIKE 'claude:queue:%' AND s.alias_id='claude:' || o.message_id)"
            " WHERE o.thread_id=?", (thread_id,))}
    except sqlite3.DatabaseError:
        return set()  # A ledger without the T3 mirror has no native links.


def _tree_sessions(con: sqlite3.Connection, threads: dict,
                   roots: dict[str, list[str]]) -> dict[str, set]:
    """Ledger session keys per tree root.

    Cursor sessions (plus Claude subagent children) cover the live
    native session; Claude turn uuids in ``submissions`` additionally
    cover sessions rotated away under the same thread.
    """
    out: dict[str, set] = {}
    try:
        ledger_sessions = []
        for native_id in {b[1] if isinstance(b, tuple) else b for values in threads.values() for b in values}:
            ledger_sessions.extend(con.execute(
                "SELECT session_key,harness,native_id FROM sessions WHERE native_id=?"
                " OR (harness='claude' AND native_id>=? AND native_id<?)",
                (native_id, native_id + ":", native_id + ";")))
    except sqlite3.DatabaseError:
        return {root: set() for root in roots}

    # Match each cursor directly instead of scanning the ledger per binding.
    by_native = {}
    for key, harness, native_id in ledger_sessions:
        by_native.setdefault(native_id, []).append((harness, key))
        if harness == "claude":
            # A parent cursor owns each nested subagent suffix.
            for index, char in enumerate(native_id):
                if char == ":":
                    by_native.setdefault(native_id[:index], []).append((harness, key))
    for root, members in roots.items():
        keys: set = set()
        for thread_id in members:
            for binding in threads.get(thread_id, []):
                driver, native_session = binding if isinstance(binding, tuple) else (None, binding)
                for harness, key in by_native.get(native_session, ()):
                    if harness == driver or (not driver and harness in ("claude", "codex", "opencode", "grok", "muse")):
                        keys.add(key)
            keys.update(claude_turn_sessions(con, thread_id))
        # Only sessions the ledger knows; phantom bindings would read as
        # missing native usage instead of measured work.
        out[root] = {key for key in keys if con.execute(
            "SELECT 1 FROM sessions WHERE session_key=?", (key,)).fetchone()}
    return out


def _bind_trees(con: sqlite3.Connection, threads: dict,
                links: list, lineage: dict | None = None, aware_threads=(), scope=None) -> dict:
    """Retain legacy bindings only where the whole-tree inference still applies."""
    lineage = lineage or {}
    roots: dict[str, list[str]] = {}
    for row in con.execute(
            "SELECT thread_id, root_thread_id FROM t3_threads"
            + (" WHERE root_thread_id IN t3_scope OR thread_id IN t3_scope" if scope is not None else "")):
        roots.setdefault(row["root_thread_id"], []).append(row["thread_id"])
    # Threads that only appear in links (retired runtime rows) still
    # form trees so their links attribute any sessions found by uuid.
    for link in links:
        root = _lineage_root(link["thread_id"], lineage)
        roots.setdefault(root, [])
        if link["thread_id"] not in roots[root]:
            roots[root].append(link["thread_id"])
    tree_links: dict[str, list] = {}
    for link in links:
        tree_links.setdefault(_lineage_root(link["thread_id"], lineage),
                              []).append(link)
    sessions = _tree_sessions(con, threads, roots)
    aware_roots = {_lineage_root(t, lineage) for t in aware_threads}
    if scope is not None:
        con.executemany("INSERT OR IGNORE INTO t3_dirty VALUES(?)",
                        ((key,) for keys in sessions.values() for key in keys))
        for root in scope:
            con.execute("INSERT OR IGNORE INTO t3_dirty SELECT session_key FROM session_assignments"
                        " WHERE evidence>=? AND evidence<?", (f"t3:{root}:https://", f"t3:{root}:https:/0"))
    protected = {row[0] for row in con.execute(
        "SELECT session_key FROM t3_purpose_sessions"
        + (" WHERE session_key IN t3_dirty" if scope is not None else ""))}

    # When a run has contradictory purposes, neither candidate can regain
    # whole-session credit through an unrelated legacy tree for that task.
    disputed_tasks = set() if scope is not None else {r[0] for r in con.execute(
        "SELECT DISTINCT s.task_id FROM t3_source_runs s LEFT JOIN t3_purpose_runs r USING(run_id)"
        " WHERE r.run_id IS NULL AND s.task_id IS NOT NULL")}
    con.executemany("DELETE FROM session_assignments WHERE task_id=? AND evidence GLOB 't3:*:https://*'",
                    ((task,) for task in disputed_tasks))
    # Historical/rotated sessions can outlive their cursor and their tree.
    # This read proves previous whole-session placement unsafe for these keys.
    con.executemany("DELETE FROM session_assignments WHERE session_key=? AND evidence GLOB 't3:*:https://*'",
                    ((key,) for key in protected))
    for root, members in roots.items():
        if aware_threads and any(t in aware_threads for t in members):
            aware_roots.add(root)
    for root in aware_roots:
        protected.update(sessions.get(root, ()))
    tasks = 0
    bound = 0
    wanted: set = set()
    for root, root_links in tree_links.items():
        seen: dict[str, dict] = {}
        for link in root_links:
            seen.setdefault(t3_purpose.task_id(con, link), link)
        for task_id, link in sorted(seen.items()):
            cur = con.execute(
                "INSERT OR IGNORE INTO tasks(task_id, project, title,"
                " issue_url, origin, created_at)"
                " VALUES(?,?,?,?,?,?)",
                (task_id, link["repository"], task_id, link["url"], HARNESS,
                 db.now()))
            tasks += cur.rowcount
            if task_id in disputed_tasks:
                continue
            for session_key in sorted(sessions.get(root, set()) - protected):
                wanted.add((session_key, task_id))
                cur = con.execute(
                    "INSERT OR IGNORE INTO session_assignments(session_key,"
                    " task_id, evidence, created_at) VALUES(?,?,?,?)",
                    (session_key, task_id,
                     f"t3:{root}:{link['url']}", db.now()))
                bound += cur.rowcount
    # A tree still present in T3 state owns exactly its current links:
    # drop T3-made bindings its links no longer back (an unlinked or
    # changed PR). Trees absent from this read keep their history, and
    # bindings made outside this adapter are never touched.
    present = {_lineage_root(t, lineage) for t in threads} | set(tree_links)
    current = present | aware_roots
    stale = []
    for session, task, evidence in con.execute(
            "SELECT session_key, task_id, evidence FROM session_assignments"
            " WHERE evidence GLOB 't3:*:https://*'"
            + (" AND session_key IN t3_dirty" if scope is not None else "")):
        if (session, task) not in wanted and any(
                evidence[3:m.start()] in current for m in re.finditer(":https://", evidence)):
            stale.append((session, task))
    con.executemany("DELETE FROM session_assignments WHERE session_key=? AND task_id=?", stale)
    return {"tasks": tasks, "sessions_bound": bound}


def _ensure_t3_provenance(con: sqlite3.Connection) -> None:
    con.execute(
        "CREATE TABLE IF NOT EXISTS t3_outcome_provenance("
        " task_id TEXT PRIMARY KEY,"
        " acceptance_state TEXT, proof_ref TEXT)")


def _upsert_outcome(con: sqlite3.Connection, task_id: str,
                    acceptance: str, proof_ref: str | None) -> bool:
    """Task acceptance from T3 link evidence, never clobbering human rows.

    Only a matching ``t3_outcome_provenance`` snapshot marks a T3-owned
    row that may advance; any other pre-existing row (a human or capture
    verdict) survives re-import byte-for-byte.
    """
    _ensure_t3_provenance(con)
    row = con.execute(
        "SELECT * FROM outcomes WHERE task_id=?", (task_id,)).fetchone()
    if row is None:
        con.execute(
            "INSERT INTO outcomes(task_id, candidate, proof_ref,"
            " acceptance_state, repairs, corrections, updated_at)"
            " VALUES(?,?,?,?,?,?,?)",
            (task_id, None, proof_ref, acceptance, None, None, db.now()))
        con.execute(
            "INSERT OR REPLACE INTO t3_outcome_provenance(task_id,"
            " acceptance_state, proof_ref) VALUES(?,?,?)",
            (task_id, acceptance, proof_ref))
        return True
    prov = con.execute(
        "SELECT * FROM t3_outcome_provenance WHERE task_id=?",
        (task_id,)).fetchone()
    if prov is None:
        return False
    current = (row["acceptance_state"], row["candidate"], row["proof_ref"],
               row["repairs"], row["corrections"])
    marked = (prov["acceptance_state"], None, prov["proof_ref"], None, None)
    if tuple(current) != tuple(marked):
        return False
    if row["acceptance_state"] == acceptance and row["proof_ref"] == proof_ref:
        return False
    con.execute(
        "UPDATE outcomes SET acceptance_state=?, proof_ref=?, updated_at=?"
        " WHERE task_id=?", (acceptance, proof_ref, db.now(), task_id))
    con.execute(
        "UPDATE t3_outcome_provenance SET acceptance_state=?, proof_ref=?"
        " WHERE task_id=?", (acceptance, proof_ref, task_id))
    return True


def _write_outcomes(con: sqlite3.Connection, links: list, scope=None) -> int:
    """One outcome per T3 task: merged PR snapshots complete it.

    Every other PR state (open, closed, draft) and Issue-only links stay
    an explicit ``unknown`` with the link as proof; only tasks this
    adapter owns (``origin='t3'``) are written.
    """
    # t3_links includes retired navigation history. Only current snapshots
    # participate, including a merged copy still linked by another tree.
    con.execute("CREATE TABLE IF NOT EXISTS t3_active_links(thread_id,task_id,kind,url,state)")
    for col in ("thread_id", "task_id"):
        con.execute(f"CREATE INDEX IF NOT EXISTS t3_active_{col} ON t3_active_links({col})")
    tasks = set()
    if scope is None:
        con.execute("DELETE FROM t3_active_links")
    else:
        tasks.update(r[0] for r in con.execute(
            "SELECT task_id FROM t3_active_links WHERE thread_id IN t3_scope"))
        con.execute("DELETE FROM t3_active_links WHERE thread_id IN t3_scope")
    for link in links:
        task_id = t3_purpose.task_id(con, link)
        tasks.add(task_id)
        con.execute("INSERT INTO t3_active_links VALUES(?,?,?,?,?)",
                    (link["thread_id"], task_id, link["kind"], link["url"], link["state"]))
    written = 0
    for task_id in sorted(tasks):
        task_links = con.execute("SELECT kind,url,state FROM t3_active_links WHERE task_id=? ORDER BY kind,url",
                                 (task_id,)).fetchall()
        if not task_links:
            continue
        task = con.execute("SELECT origin FROM tasks WHERE task_id=?",
                           (task_id,)).fetchone()
        if task is None or task["origin"] != HARNESS:
            continue
        merged = [l for l in task_links
                  if l["kind"] == "pr" and l["state"] == MERGED_STATE]
        if merged:
            acceptance, proof = "complete", merged[0]["url"]
        else:
            acceptance, proof = "unknown", task_links[0]["url"]
        if _upsert_outcome(con, task_id, acceptance, proof):
            written += 1
    return written
