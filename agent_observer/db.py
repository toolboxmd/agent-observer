"""SQLite ledger schema and helpers. Stdlib only.

Every harness writes the same tables. Natural keys carry a harness prefix
(`claude:`, `codex:`, `opencode:`, `grok:`) so identities from
different harnesses never collide. Rows are keyed by session, not by source
file, so a re-read, a grown log, or a copied file never adds usage twice.
"""

from __future__ import annotations

import errno
import fcntl
import json
import os
import sqlite3
import sys
import time
from pathlib import Path

from . import EVENT_CONTRACT_VERSION, SCHEMA_VERSION
from .command_status import pending_pr_checks

DEFAULT_DB = os.path.join(
    os.path.expanduser("~"), ".local", "state", "agent-observer", "observer.db")

# How long a writer waits for another writer of the same ledger. Tests patch
# this. There is no flag or environment variable.
WRITER_LOCK_WAIT_S = 600


class LedgerBusy(Exception):
    """Another writer held this ledger's lock for the whole wait."""

SCHEMA_SQL = """
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS schema_meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
-- One row per native source unit: a session file, or one session inside a
-- harness database (locator 'opencode.db#<id>'). The fingerprint identifies
-- the imported snapshot; read_offset and tail_sha256 let append-only logs
-- resume where the previous import stopped. size_bytes, mtime_ns and ino
-- (all nullable for ledgers written before they were recorded) join the
-- tail hash in the cheap unchanged check: a same-size rewrite changes the
-- mtime, a replaced file changes the inode, and a shrink changes the size.
CREATE TABLE IF NOT EXISTS sources (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  harness TEXT NOT NULL,
  path TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL DEFAULT 0,
  read_offset INTEGER NOT NULL DEFAULT 0,
  tail_sha256 TEXT,
  mtime_ns INTEGER,
  ino INTEGER,
  cli_version TEXT,
  session_id TEXT,
  thread_id TEXT,
  thread_source TEXT,
  codex_context_version INTEGER,
  codex_context_offset INTEGER,
  codex_model TEXT,
  codex_effort TEXT,
  claude_usage_version INTEGER,
  claude_usage_offset INTEGER,
  antigravity_events_version INTEGER,
  grok_events_version INTEGER,
  ordinal_max INTEGER NOT NULL DEFAULT -1,
  raw_bytes INTEGER NOT NULL DEFAULT 0,
  imported_at REAL NOT NULL,
  import_ms INTEGER,
  privacy_version INTEGER,
  occurrence_backfill INTEGER,
  UNIQUE (harness, path)
);
CREATE TABLE IF NOT EXISTS sessions (
  session_key TEXT PRIMARY KEY,
  harness TEXT NOT NULL,
  native_id TEXT NOT NULL,
  source_id INTEGER REFERENCES sources(id),
  parent_session_key TEXT,
  role TEXT,
  project_dir TEXT,
  git_branch TEXT,
  client_version TEXT,
  entrypoint TEXT,
  title TEXT,
  started_at REAL,
  ended_at REAL,
  agentsmd_version TEXT,
  instructions_sha256 TEXT,
  preferences_sha256 TEXT,
  direction_status TEXT,
  identity_json TEXT,
  updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS turns (
  turn_id TEXT PRIMARY KEY,
  source_id INTEGER REFERENCES sources(id),
  session_key TEXT,
  root_turn_id TEXT,
  session_id TEXT,
  model_observed TEXT,
  effort_observed TEXT,
  started_at REAL,
  completed_at REAL,
  duration_ms INTEGER,
  state TEXT
);
-- One row per usage-bearing model response. Raw counters keep the native
-- meaning named by `semantics`; total_tokens is the harness's own total
-- under that meaning. Cached input and reasoning are not universally
-- additive, so reports never add columns across different semantics.
CREATE TABLE IF NOT EXISTS responses (
  response_id TEXT PRIMARY KEY,
  source_id INTEGER NOT NULL REFERENCES sources(id),
  harness TEXT NOT NULL DEFAULT 'codex',
  session_key TEXT,
  thread_id TEXT,
  turn_id TEXT,
  root_turn_id TEXT,
  session_id TEXT,
  ordinal_num INTEGER,
  ts REAL,
  model TEXT,
  provider TEXT,
  effort TEXT,
  input_tokens INTEGER,
  cached_input_tokens INTEGER,
  cache_write_input_tokens INTEGER,
  cache_write_5m_tokens INTEGER,
  cache_write_1h_tokens INTEGER,
  output_tokens INTEGER,
  reasoning_output_tokens INTEGER,
  total_tokens INTEGER,
  turn_total_tokens INTEGER,
  thread_total_tokens INTEGER,
  semantics TEXT,
  cost_usd REAL,
  model_calls INTEGER,
  is_overlap INTEGER NOT NULL DEFAULT 0
);
-- User messages: user-role inputs. kind: genuine (typed by a person),
-- synthetic (tool results, question replies, reminders), scaffolding
-- (skill or environment injection), interrupt (a person stopped the turn).
CREATE TABLE IF NOT EXISTS user_messages (
  native_id TEXT PRIMARY KEY,
  alias_id TEXT,
  source_id INTEGER REFERENCES sources(id),
  session_key TEXT,
  turn_id TEXT,
  ordinal_num INTEGER,
  ts REAL,
  kind TEXT NOT NULL DEFAULT 'genuine',
  text_hash TEXT NOT NULL,
  text_excerpt TEXT NOT NULL,
  is_genuine INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
  task_id TEXT PRIMARY KEY,
  project TEXT,
  family TEXT,
  title TEXT,
  issue_url TEXT,
  origin TEXT NOT NULL DEFAULT 'capture',
  created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS assignments (
  user_message_id TEXT NOT NULL REFERENCES user_messages(native_id),
  task_id TEXT NOT NULL REFERENCES tasks(task_id),
  task_turn TEXT,
  phase TEXT,
  evidence TEXT,
  shared INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL,
  PRIMARY KEY (user_message_id, task_id)
);
-- Whole-session ownership, for sessions wholly assigned to one task (a
-- runner job's child and dispatcher sessions). Evidence names the record
-- that proves the binding.
CREATE TABLE IF NOT EXISTS session_assignments (
  session_key TEXT NOT NULL,
  task_id TEXT NOT NULL REFERENCES tasks(task_id),
  evidence TEXT NOT NULL,
  created_at REAL NOT NULL,
  PRIMARY KEY (session_key, task_id)
);
-- Delegations: a parent's user message or turn delegating to a child.
CREATE TABLE IF NOT EXISTS delegations (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  owning_user_message TEXT REFERENCES user_messages(native_id),
  parent_thread TEXT,
  parent_turn TEXT,
  child_thread TEXT NOT NULL,
  child_turn TEXT,
  requested_model TEXT,
  requested_effort TEXT,
  policy_version TEXT,
  reason TEXT,
  task_name TEXT,
  created_at REAL NOT NULL,
  UNIQUE (owning_user_message, child_thread)
);
-- Task turns: observed turns toward a task (role parent or child).
CREATE TABLE IF NOT EXISTS task_turns (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  task_id TEXT REFERENCES tasks(task_id),
  turn_id TEXT NOT NULL,
  role TEXT NOT NULL,
  harness TEXT,
  session_key TEXT,
  stage TEXT,
  color_requested TEXT,
  policy_version TEXT,
  reason TEXT,
  model_requested TEXT,
  model_observed TEXT,
  effort_requested TEXT,
  effort_observed TEXT,
  started_at REAL,
  ended_at REAL,
  elapsed_s REAL,
  state TEXT NOT NULL DEFAULT 'active',
  terminal_class TEXT,
  usable_output INTEGER,
  usage_json TEXT,
  UNIQUE (task_id, turn_id)
);
CREATE TABLE IF NOT EXISTS outcomes (
  task_id TEXT PRIMARY KEY REFERENCES tasks(task_id),
  candidate TEXT,
  proof_ref TEXT,
  acceptance_state TEXT NOT NULL DEFAULT 'unknown',
  repairs TEXT,
  corrections TEXT,
  updated_at REAL NOT NULL
);
-- Operational events. family: tool_call, tool_result, read, skill_read,
-- skill_invoke, file_change, compaction, lifecycle, assistant_message,
-- permission, instructions. Natural key is per session so the same native
-- event read from two snapshots is stored once.
CREATE TABLE IF NOT EXISTS codex_occurrences (
  source_id INTEGER NOT NULL REFERENCES sources(id),
  session_key TEXT NOT NULL,
  row_kind TEXT NOT NULL,
  row_key TEXT NOT NULL,
  record_position INTEGER NOT NULL,
  native_ordinal INTEGER,
  model TEXT,
  effort TEXT,
  UNIQUE (source_id, row_kind, row_key)
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  source_id INTEGER REFERENCES sources(id),
  session_key TEXT NOT NULL DEFAULT '',
  ordinal_num INTEGER,
  ts REAL,
  family TEXT NOT NULL,
  native_id TEXT NOT NULL,
  turn_id TEXT,
  name TEXT,
  target TEXT,
  status TEXT,
  duration_ms INTEGER,
  size_bytes INTEGER,
  truncated INTEGER,
  fingerprint TEXT,
  detail_json TEXT,
  UNIQUE (session_key, family, native_id)
);
-- Judge verdicts on interventions (agent_observer/interventions.py ids). Observer
-- runs no model: an outside judge writes these through `verdict add`.
-- problem is a judge-written line, redacted, and stays on this machine.
CREATE TABLE IF NOT EXISTS verdicts (
  intervention_id TEXT NOT NULL,
  behavior TEXT NOT NULL,
  judge TEXT NOT NULL,
  verdict TEXT NOT NULL,
  problem TEXT,
  group_id TEXT,
  recorded_at REAL NOT NULL,
  PRIMARY KEY (intervention_id, behavior, judge)
);
-- Session attributes supplied by other tools (contextmd's served or
-- holdout arm), used only as report filters.
CREATE TABLE IF NOT EXISTS session_attributes (
  session_key TEXT NOT NULL,
  name TEXT NOT NULL,
  value TEXT NOT NULL,
  recorded_at REAL NOT NULL,
  PRIMARY KEY (session_key, name)
);
DROP VIEW IF EXISTS submissions;
DROP VIEW IF EXISTS dispatches;
DROP VIEW IF EXISTS attempts;
DROP TABLE IF EXISTS t3_prompt_origins;
-- AGENTS.md SHA-256 to AgentsMD release, built from the local AgentsMD
-- repository's tags. A hash with no tag stays unresolved in reports.
CREATE TABLE IF NOT EXISTS agentsmd_versions (
  sha256 TEXT PRIMARY KEY,
  version TEXT NOT NULL,
  commit_sha TEXT,
  released_at REAL,
  size_bytes INTEGER
);
CREATE TABLE IF NOT EXISTS import_errors (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  harness TEXT,
  source_path TEXT NOT NULL,
  ordinal_num INTEGER,
  error TEXT NOT NULL,
  line_excerpt TEXT,
  created_at REAL NOT NULL
);
-- Bound the per-source locator backfill and malformed-record deduplication checks.
CREATE INDEX IF NOT EXISTS idx_events_source_ordinal ON events(source_id, ordinal_num);
CREATE INDEX IF NOT EXISTS idx_responses_source_ordinal ON responses(source_id, ordinal_num);
CREATE INDEX IF NOT EXISTS idx_messages_source_ordinal ON user_messages(source_id, ordinal_num);
CREATE INDEX IF NOT EXISTS idx_errors_source_ordinal ON import_errors(harness, source_path, ordinal_num, error);
CREATE INDEX IF NOT EXISTS idx_responses_reconcile ON responses(session_key, semantics, is_overlap, thread_total_tokens, total_tokens);
CREATE INDEX IF NOT EXISTS idx_events_session ON events(session_key, ts);
CREATE INDEX IF NOT EXISTS idx_events_family ON events(family);
CREATE INDEX IF NOT EXISTS idx_turns_session ON turns(session_key);
CREATE INDEX IF NOT EXISTS idx_sessions_ended_at ON sessions(ended_at);
CREATE INDEX IF NOT EXISTS idx_sessions_started_at ON sessions(started_at);
CREATE INDEX IF NOT EXISTS idx_sources_harness_session ON sources(harness, session_id);
-- Session order resolution must not scan every source's occurrences.
CREATE INDEX IF NOT EXISTS idx_codex_occurrences_session
  ON codex_occurrences(session_key, source_id, record_position);
CREATE INDEX IF NOT EXISTS idx_user_messages_session ON user_messages(session_key);
CREATE INDEX IF NOT EXISTS idx_sessions_project ON sessions(project_dir);
"""

OUTCOME_STATES = (
    "complete",
    "active",
    "cancelled",
    "failed",
    "quota_blocked",
    "crashed",
    "unknown",
)

HARNESSES = ("t3", "codex", "claude", "opencode", "grok", "muse", "antigravity")


def default_path() -> str:
    return os.environ.get("AGENT_OBSERVER_DB") or DEFAULT_DB


def _harden_path(path: str) -> None:
    """Tighten the ledger directory to 0700 and db sidecars to 0600.

    Applied to existing paths as well as new ones. Exact modes are set
    so a permissive umask cannot leave the private ledger readable by
    other local users; SQLite keeps working because the owner retains
    read/write and directory search permission.
    """
    parent = os.path.dirname(os.path.abspath(path))
    try:
        if os.path.isdir(parent):
            os.chmod(parent, 0o700)
    except OSError:
        pass
    for candidate in (path, path + "-wal", path + "-shm", path + "-journal"):
        try:
            if os.path.exists(candidate):
                os.chmod(candidate, 0o600)
        except OSError:
            pass


def _open_existing(path: str) -> sqlite3.Connection:
    """Open an existing ledger for reading; never create one.

    `?mode=ro` comes first. Some SQLite builds (Apple's 3.43 behind macOS
    /usr/bin/python3) cannot open a WAL ledger read-only once the last
    connection removed its -shm file (#63); for an idle ledger (no WAL
    frames) they get a read-write open that must find the file
    (`?mode=rw`) and refuses writes (`query_only`), so SQLite can recreate
    -shm like any concurrent reader.
    """
    uri = Path(path).absolute().as_uri()
    con = sqlite3.connect(uri + "?mode=ro", uri=True)
    try:
        # SQLite opens lazily: the refusal surfaces on the first statement.
        con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchall()
        return con
    except sqlite3.OperationalError as exc:
        refused = exc
    except sqlite3.Error:
        con.close()
        raise
    con.close()
    # The fallback only serves an idle ledger. With WAL frames present a
    # read-write close could checkpoint them into the file, and a read-only
    # command must not write, so it refuses instead.
    wal = path + "-wal"
    if not os.path.isfile(path) or (os.path.exists(wal)
                                     and os.path.getsize(wal) > 0):
        raise refused
    try:
        con = sqlite3.connect(uri + "?mode=rw", uri=True)
    except sqlite3.Error:
        raise refused
    try:
        con.execute("PRAGMA query_only=ON")
        con.execute("SELECT 1 FROM sqlite_master LIMIT 1").fetchall()
    except sqlite3.Error:
        # Report what the read-only open said, not the fallback's error
        # (for example "attempt to write a readonly database").
        con.close()
        raise refused
    return con


def _wait_label(seconds: float) -> str:
    if seconds == int(seconds):
        return str(int(seconds))
    return format(seconds, "g")


def _flock_exclusive_now(fd: int) -> bool:
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EWOULDBLOCK):
            return False
        raise
    return True


def acquire_writer_lock(path: str) -> int:
    """Exclusive flock on ``realpath(db) + ".lock"`` until the caller releases it.

    Taken before the ledger is opened, so migration is covered too. The first
    try does not block. On contention, one stderr line names the ledger and
    the call retries until ``WRITER_LOCK_WAIT_S`` seconds have passed.
    ``O_CLOEXEC`` keeps a forked child from inheriting the lock.
    """
    real = os.path.realpath(path)
    os.makedirs(os.path.dirname(real), exist_ok=True)
    fd = os.open(real + ".lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o600)
    try:
        try:
            os.fchmod(fd, 0o600)
        except OSError:
            pass
        if not _flock_exclusive_now(fd):
            print(f"agent-observer: waiting for another writer of {real}",
                  file=sys.stderr)
            deadline = time.monotonic() + WRITER_LOCK_WAIT_S
            while not _flock_exclusive_now(fd):
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    label = _wait_label(WRITER_LOCK_WAIT_S)
                    raise LedgerBusy(
                        f"agent-observer: ledger {real} is busy "
                        f"(another writer held it for {label} s)")
                time.sleep(min(0.02, remaining))
    except BaseException:
        os.close(fd)
        raise
    return fd


def release_writer_lock(fd: int) -> None:
    """Drop the writer lock. Closing the fd is what the kernel honors."""
    try:
        fcntl.flock(fd, fcntl.LOCK_UN)
    finally:
        os.close(fd)


def connect_read_only(path: str) -> sqlite3.Connection:
    """Read one consistent existing ledger snapshot without migration or chmod."""
    con = _open_existing(path)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN")
        row = con.execute(
            "SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()
        if row is None or row['value'] != str(SCHEMA_VERSION):
            raise RuntimeError("ledger schema is incompatible; run agent-observer sync with the current version")
    except Exception:
        con.close()
        raise
    return con


def connect(path: str) -> sqlite3.Connection:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    _harden_path(path)
    con = sqlite3.connect(path)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys=ON")
    _harden_path(path)
    return con


# Schema 2 -> 3 (#65): unified terms. Every release since 0.2.0 wrote
# schema 2, and they differ: before 0.14 there is no verdicts or
# session_attributes table. Each step runs only when the ledger has what
# it renames; tables a release lacks are created afterwards by SCHEMA_SQL.
# SQLite renames foreign-key references along with the tables.
_MIGRATION_3 = (
    ("sql", "DROP INDEX IF EXISTS idx_submissions_session"),
    ("rename_table", "submissions", "user_messages"),
    ("rename_column", "assignments", "submission_native_id", "user_message_id"),
    ("rename_column", "assignments", "attempt", "task_turn"),
    ("rename_table", "dispatches", "delegations"),
    ("rename_column", "delegations", "owning_submission", "owning_user_message"),
    ("rename_column", "delegations", "worker_thread", "child_thread"),
    ("rename_column", "delegations", "worker_turn", "child_turn"),
    ("rename_table", "attempts", "task_turns"),
    ("rename_column", "task_turns", "route_requested", "color_requested"),
    ("update", "task_turns", "UPDATE task_turns SET role='child'"
     " WHERE role='worker'"),
    ("rename_column", "verdicts", "moment_id", "intervention_id"),
    ("sql", "UPDATE schema_meta SET value='3' WHERE key='schema_version'"),
)


def _has_table(con: sqlite3.Connection, name: str) -> bool:
    return con.execute("SELECT 1 FROM sqlite_master WHERE type='table'"
                       " AND name=?", (name,)).fetchone() is not None


def _run_step(con: sqlite3.Connection, step: tuple) -> None:
    kind = step[0]
    if kind == "sql":
        con.execute(step[1])
    elif kind == "rename_table":
        if _has_table(con, step[1]):
            con.execute(f"ALTER TABLE {step[1]} RENAME TO {step[2]}")
    elif kind == "rename_column":
        if _has_table(con, step[1]) and step[2] in {
                r[1] for r in con.execute(f"PRAGMA table_info({step[1]})")}:
            con.execute(f"ALTER TABLE {step[1]} RENAME COLUMN {step[2]}"
                        f" TO {step[3]}")
    elif kind == "update":
        if _has_table(con, step[1]):
            con.execute(step[2])
    else:
        raise ValueError(f"unknown migration step: {kind}")


def _main_file(con: sqlite3.Connection) -> str | None:
    row = con.execute("PRAGMA database_list").fetchone()
    if row is None:
        return None
    return (row["file"] if "file" in row.keys() else row[2]) or None


def _backup_once(path: str) -> None:
    """Copy the schema-2 ledger next to itself; the first copy is kept."""
    target = path + ".schema-2.bak"
    if os.path.exists(target):
        return
    partial = target + ".partial"
    # A separate reader: the caller holds the write lock, so this sees the
    # committed schema-2 state and nothing can change it meanwhile.
    reader = sqlite3.connect(path)
    backup = sqlite3.connect(partial)
    try:
        reader.backup(backup)
    finally:
        backup.close()
        reader.close()
    os.replace(partial, target)
    _harden_path(target)


def _migrate_to_3(con: sqlite3.Connection) -> None:
    """Migrate a schema-2 ledger in one transaction, after a backup.

    The write lock comes first, so two first runs cannot both migrate: the
    version is re-read under the lock, and a ledger another process already
    migrated is left alone. The backup is taken under the same lock and an
    existing one is never replaced. Any failure rolls back to schema 2.
    """
    path = _main_file(con)
    previous = con.isolation_level
    con.isolation_level = None
    try:
        con.execute("BEGIN IMMEDIATE")
        try:
            row = con.execute("SELECT value FROM schema_meta"
                              " WHERE key='schema_version'").fetchone()
            if row is None or str(row[0]) != "2":
                con.execute("ROLLBACK")
                return
            if path:
                _backup_once(path)
            for step in _MIGRATION_3:
                _run_step(con, step)
        except BaseException:
            con.execute("ROLLBACK")
            raise
        con.execute("COMMIT")
    finally:
        con.isolation_level = previous


_ORPHANED_TABLES = (
    "codex_atomic_observations",
    "claude_final_observations",
    "claude_final_blocks",
    "claude_event_observations",
    "claude_expected_finals",
    "claude_ancestry_sources",
    "claude_source_turns",
    "claude_rejected_measurements",
    "claude_retained_final_fields",
    "claude_withdrawn_finals",
    "claude_unreadable_sources",
    "codex_incomplete_sources",
)

# Exact sorted-key excerpts for the 7 benign Claude metadata record types
# added to IGNORED_METADATA_TYPES (#182); cost-state stays quarantined.
_BENIGN_CLAUDE_ERROR_EXCERPTS = (
    "records,sessionId,type,v",
    "records,sessionId,snapshot,type,v",
    "agentId,records,sessionId,type,v",
    "credential,provider,sessionId,type",
    "accountUuid,organizationUuid,sessionId,type",
    "sessionId,tools,type",
    "sessionId,sessions,type,v",
    "input,lastRowUuid,name,promptUuid,sessionId,timestamp,toolUseId,type",
    "sessionId,side,type",
)


def index_t3_purpose(con: sqlite3.Connection) -> None:
    """Index the lookups task and weekly reports repeat per session, attempt, run and task."""
    for name, table, column, where in (
            ("idx_t3_purpose_sessions_key", "sessions", "session_key", ""),
            ("t3_purpose_turns_session_listed", "turns", "session_key",
             " WHERE native_response_ids_json IS NOT NULL"),
            ("t3_purpose_turns_attempt", "turns", "attempt_id", ""),
            ("t3_purpose_participants_run", "participants", "run_id", ""),
            ("t3_purpose_segments_task", "segments", "task_id", "")):
        table = "t3_purpose_" + table
        # A ledger last refreshed by an older version gains missing columns on its next refresh.
        columns = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
        if column in columns and (not where or "native_response_ids_json" in columns):
            con.execute(f"CREATE INDEX IF NOT EXISTS {name} ON {table}({column}){where}")


def covered(con: sqlite3.Connection, index: str, table: str, column: str) -> bool:
    """Whether another complete index on this table already leads with the column."""
    return any(not row[4] and row[1] != index
               and con.execute(f'PRAGMA index_info("{row[1]}")').fetchone()[2] == column
               for row in con.execute(f"PRAGMA index_list({table})").fetchall())


def _drop_duplicate_storage(con: sqlite3.Connection) -> bool:
    """Drop prefix-redundant indexes and the second copy of two witness tables."""
    from .adapters import claude, grok
    dropped = ["t3_t3_purpose_sessions_session_key"]
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='t3_source_classes_run'").fetchone():
        dropped.append("t3_source_classes_path")
    for name, table in con.execute("SELECT name,tbl_name FROM sqlite_master WHERE type='index'"
                                   " AND name=tbl_name || '_scope'").fetchall():
        column = con.execute(f"PRAGMA index_info({name})").fetchone()[2]
        if covered(con, name, table, column):
            dropped.append(name)
    for name in dropped:
        con.execute(f"DROP INDEX IF EXISTS {name}")
    rebuilt = False
    for table, source_index, ensure in (
            ("claude_response_ancestry", "claude_ancestry_source", claude.ensure_ancestry),
            ("grok_prompt_bridges", "grok_bridge_source", grok.ensure_bridges)):
        row = con.execute("SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
        if row and "WITHOUT ROWID" in row[0]:
            con.execute(f"DROP INDEX IF EXISTS {source_index}")
            con.execute(f"ALTER TABLE {table} RENAME TO {table}_old")
            ensure(con)
            # Older versions wrote columns nothing reads any more.
            columns = ",".join(r[1] for r in con.execute(f"PRAGMA table_info({table})"))
            con.execute(f"INSERT INTO {table}({columns}) SELECT {columns} FROM {table}_old")
            con.execute(f"DROP TABLE {table}_old")
            rebuilt = True
    return rebuilt


def init_db(con: sqlite3.Connection) -> None:
    existing = con.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name='schema_meta'"
    ).fetchone()
    if existing:
        row = con.execute(
            "SELECT value FROM schema_meta WHERE key='schema_version'").fetchone()
        if row and int(row["value"]) == 2:
            _migrate_to_3(con)
        elif row and int(row["value"]) != SCHEMA_VERSION:
            raise RuntimeError(
                f"ledger schema {row['value']} is not {SCHEMA_VERSION}; "
                "move the old ledger aside and sync again")
    con.executescript(SCHEMA_SQL)
    columns = {row["name"] for row in con.execute("PRAGMA table_info(sources)")}
    if "privacy_version" not in columns:
        con.execute("ALTER TABLE sources ADD COLUMN privacy_version INTEGER")
    if "occurrence_backfill" not in columns:
        con.execute("ALTER TABLE sources ADD COLUMN occurrence_backfill INTEGER")
    if "thread_source" not in columns:
        con.execute("ALTER TABLE sources ADD COLUMN thread_source TEXT")
    if "mtime_ns" not in columns:
        con.execute("ALTER TABLE sources ADD COLUMN mtime_ns INTEGER")
    if "ino" not in columns:
        con.execute("ALTER TABLE sources ADD COLUMN ino INTEGER")
    # One file reached through another path keeps its row (#92).
    con.execute("CREATE INDEX IF NOT EXISTS idx_sources_ino ON sources(harness, ino)")
    for name, kind in (("codex_context_version", "INTEGER"),
                       ("codex_context_offset", "INTEGER"),
                       ("claude_usage_version", "INTEGER"),
                       ("claude_usage_offset", "INTEGER"),
                       ("antigravity_events_version", "INTEGER"),
                       ("grok_events_version", "INTEGER"),
                       ("codex_model", "TEXT"), ("codex_effort", "TEXT")):
        if name not in columns:
            con.execute(f"ALTER TABLE sources ADD COLUMN {name} {kind}")
    response_columns = {row["name"] for row in con.execute("PRAGMA table_info(responses)")}
    for name in ("cache_write_5m_tokens", "cache_write_1h_tokens", "model_calls"):
        if name not in response_columns:
            con.execute(f"ALTER TABLE responses ADD COLUMN {name} INTEGER")
    con.execute(
        "INSERT OR REPLACE INTO schema_meta(key, value) VALUES "
        "('schema_version', ?), ('event_contract_version', ?)",
        (str(SCHEMA_VERSION), str(EVENT_CONTRACT_VERSION)),
    )
    # Invalidate scheduled file skips so adapters can apply their own
    # replay versions, including Codex sources indexed before version 12.
    if not con.execute("SELECT 1 FROM schema_meta WHERE key='event_backfill_v2' AND value='2'").fetchone():
        con.execute("UPDATE events SET name='tool_started' WHERE family='lifecycle'"
                    " AND session_key LIKE 'grok:%' AND native_id LIKE 'tool_started:%' AND name IS NULL")
        con.execute("DELETE FROM schema_meta WHERE key='sync_checkpoint'")
        con.execute("INSERT OR REPLACE INTO schema_meta VALUES('event_backfill_v2','2')")
    # One-time correction also covers ledger-only events whose source is gone.
    # Version 3 revisits rows an older release wrote after version 2 ran (#143).
    if not con.execute("SELECT 1 FROM schema_meta WHERE key='pr_checks_pending_version'"
                       " AND value='3'").fetchone():
        for event in con.execute(
                "SELECT id, family, target, detail_json FROM events"
                " WHERE family='tool_result' AND detail_json LIKE '%8%'"):
            try:
                detail = json.loads(event["detail_json"])
            except (ValueError, TypeError):
                continue
            if isinstance(detail, dict) and pending_pr_checks(
                    event["family"], event["target"], detail):
                con.execute("UPDATE events SET status='pending' WHERE id=?", (event["id"],))
        con.execute("INSERT OR REPLACE INTO schema_meta(key, value)"
                    " VALUES ('pr_checks_pending_version', '3')")
    con.execute("DROP INDEX IF EXISTS idx_responses_session")
    if _has_table(con, "t3_links"):
        link_cols = {row["name"] for row in con.execute("PRAGMA table_info(t3_links)")}
        if {"kind", "number", "repository", "host"} <= link_cols:
            con.execute(
                "CREATE INDEX IF NOT EXISTS idx_t3_links_lookup"
                " ON t3_links(kind, number, repository COLLATE NOCASE, host COLLATE NOCASE)")
    index_t3_purpose(con)
    reclaimed = False
    cleanup = con.execute("SELECT value FROM schema_meta WHERE key='perf_cleanup_version'").fetchone()
    cleanup = int(cleanup[0]) if cleanup else 0
    if cleanup < 1:
        from . import cue, privacy
        for table in _ORPHANED_TABLES:
            if _has_table(con, table):
                con.execute(f"DROP TABLE IF EXISTS {table}")
                reclaimed = True
        if cue.compact_below_threshold(con) > 0:
            reclaimed = True
        cur = con.execute(
            "DELETE FROM import_errors WHERE harness='claude'"
            " AND error='unsupported_schema'"
            f" AND line_excerpt IN ({','.join('?' * len(_BENIGN_CLAUDE_ERROR_EXCERPTS))})",
            _BENIGN_CLAUDE_ERROR_EXCERPTS)
        if cur.rowcount > 100:
            reclaimed = True
        oversized = con.execute(
            "SELECT id, target FROM events"
            " WHERE family='tool_result' AND length(target) > ?",
            (privacy.TOOL_RESULT_TARGET_CHARS,)).fetchall()
        if oversized:
            con.executemany(
                "UPDATE events SET target=? WHERE id=?",
                ((privacy._cap_tool_result_target(row["target"]), row["id"])
                 for row in oversized))
            if len(oversized) > 100:
                reclaimed = True
    if cleanup < 2:
        reclaimed = _drop_duplicate_storage(con) or reclaimed
        con.execute("INSERT OR REPLACE INTO schema_meta(key, value)"
                    " VALUES ('perf_cleanup_version', '2')")
    con.commit()
    if reclaimed and _main_file(con):
        try:
            con.execute("VACUUM")
        except sqlite3.OperationalError:
            pass
    try:
        row = con.execute("PRAGMA database_list").fetchone()
        if row is not None:
            main_file = row["file"] if "file" in row.keys() else row[2]
            if main_file:
                _harden_path(main_file)
    except (OSError, sqlite3.DatabaseError):
        pass


def now() -> float:
    return time.time()


def _source_imported_before_privacy(row: sqlite3.Row) -> bool:
    """Whether a sources row was imported under older privacy rules.

    A stored version that differs from the current one is stale. A NULL
    version is stale only when the row already imported content (a
    non-empty fingerprint, a nonzero read offset, a recorded ordinal or
    recorded bytes): a row just created for a never-imported file carries
    no old content to replace, so it must not trigger replacement.
    """
    from . import privacy
    try:
        keys = row.keys()
    except (AttributeError, TypeError):
        return False

    def _col(name: str):
        try:
            return row[name] if name in keys else None
        except (KeyError, TypeError, IndexError):
            return None
    version = _col("privacy_version")
    if version == privacy.PRIVACY_VERSION:
        return False
    if version is not None:
        return True
    offset = _col("read_offset")
    if isinstance(offset, int) and offset > 0:
        return True
    ordinal_max = _col("ordinal_max")
    if isinstance(ordinal_max, int) and ordinal_max >= 0:
        return True
    sha = _col("sha256")
    if isinstance(sha, str) and sha:
        return True
    size_bytes = _col("size_bytes")
    if isinstance(size_bytes, int) and size_bytes > 0:
        return True
    return False


def session_sources_stale(con: sqlite3.Connection, session_key: str,
                          harness: str, native_id: str,
                          source_id: int | None = None) -> bool:
    """Whether any source backing this session predates current privacy rules.

    The check is centralized here so no adapter decides identity
    replacement: it covers every source row associated with the session,
    not only the single source_id one adapter selected. That includes
    multi-source sessions such as Grok, where updates.jsonl and
    events.jsonl are distinct source rows and either one may be stale.
    Sources are associated through the session row's stored source_id,
    through the session's existing event, user message, response and turn
    rows, through sibling rows sharing the native session id, and through
    the incoming source_id. Unknown sessions need no replacement.
    """
    try:
        known = con.execute(
            "SELECT source_id FROM sessions WHERE session_key=?",
            (session_key,)).fetchone()
    except sqlite3.DatabaseError:
        return False
    if known is None:
        return False
    candidate_ids: set[int] = set()
    if isinstance(source_id, int):
        candidate_ids.add(source_id)
    try:
        stored = known["source_id"]
    except (KeyError, TypeError, IndexError):
        stored = None
    if isinstance(stored, int):
        candidate_ids.add(stored)
    for table in ("events", "user_messages", "responses", "turns"):
        try:
            rows = con.execute(
                f"SELECT DISTINCT source_id FROM {table} WHERE session_key=?",
                (session_key,)).fetchall()
        except sqlite3.DatabaseError:
            continue
        for row in rows:
            try:
                sid = row["source_id"]
            except (KeyError, TypeError, IndexError):
                continue
            if isinstance(sid, int):
                candidate_ids.add(sid)
    if isinstance(native_id, str) and native_id:
        try:
            rows = con.execute(
                "SELECT id FROM sources WHERE harness=? AND session_id=?",
                (harness, native_id)).fetchall()
        except sqlite3.DatabaseError:
            rows = []
        for row in rows:
            try:
                sid = row["id"]
            except (KeyError, TypeError, IndexError):
                continue
            if isinstance(sid, int):
                candidate_ids.add(sid)
    for sid in candidate_ids:
        try:
            srow = con.execute("SELECT * FROM sources WHERE id=?",
                               (sid,)).fetchone()
        except sqlite3.DatabaseError:
            continue
        if srow is None:
            continue
        if _source_imported_before_privacy(srow):
            return True
    return False


# Source-owned session fields replaced (never COALESCE-kept) when any of
# the session's sources was imported under older privacy rules. Identity
# columns from identity.fields, the project and client fields adapters
# re-derive on every import, and the parent link and role all come from
# the current import result; omitted or invalid values clear to NULL so
# pre-sanitization content cannot survive. Timestamps keep their MIN/MAX
# merge below; titles are never stored (rule 7) and clear to NULL.
_IDENTITY_REPLACE_FIELDS = frozenset({
    "parent_session_key", "role", "project_dir", "git_branch",
    "client_version", "entrypoint", "agentsmd_version",
    "instructions_sha256", "preferences_sha256", "direction_status",
    "identity_json",
})


def upsert_session(con: sqlite3.Connection, session_key: str, harness: str,
                   native_id: str, source_id: int | None = None,
                   **fields) -> None:
    """Create a session row or fill its unknown fields.

    Known values are never overwritten by unknown ones; a later snapshot may
    extend ended_at and fill fields the earlier snapshot lacked.

    On a privacy-version stale re-import the source-owned identity fields
    are replaced, never COALESCE-kept: omitted or invalid values clear to
    NULL so pre-sanitization content cannot survive. Staleness is inferred
    centrally from the session's source rows (see session_sources_stale),
    never from an adapter flag. Normal imports keep fill-unknown behavior.
    """
    allowed = {"parent_session_key", "role", "project_dir", "git_branch",
               "client_version", "entrypoint", "title", "started_at",
               "ended_at", "agentsmd_version", "instructions_sha256",
               "preferences_sha256", "direction_status", "identity_json"}
    unknown = set(fields) - allowed
    if unknown:
        raise ValueError(f"unknown session fields: {sorted(unknown)}")
    con.execute(
        "INSERT OR IGNORE INTO sessions(session_key, harness, native_id,"
        " source_id, updated_at) VALUES(?,?,?,?,?)",
        (session_key, harness, native_id, source_id, now()))
    stale = session_sources_stale(con, session_key, harness, native_id,
                                  source_id)
    if stale:
        for key in sorted(_IDENTITY_REPLACE_FIELDS):
            con.execute(
                f"UPDATE sessions SET {key}=? WHERE session_key=?",
                (fields.get(key), session_key))
        # Rule 7: native free-text titles are never stored; a version
        # change clears any title an older import kept.
        con.execute("UPDATE sessions SET title=NULL WHERE session_key=?",
                    (session_key,))
    for key, value in fields.items():
        if stale and (key in _IDENTITY_REPLACE_FIELDS or key == "title"):
            continue
        if value is None:
            continue
        if key == "started_at":
            con.execute(
                "UPDATE sessions SET started_at=MIN(COALESCE(started_at, ?), ?)"
                " WHERE session_key=?", (value, value, session_key))
        elif key == "ended_at":
            con.execute(
                "UPDATE sessions SET ended_at=MAX(COALESCE(ended_at, ?), ?)"
                " WHERE session_key=?", (value, value, session_key))
        else:
            con.execute(
                f"UPDATE sessions SET {key}=COALESCE({key}, ?) WHERE session_key=?",
                (value, session_key))
    con.execute("UPDATE sessions SET updated_at=? WHERE session_key=?",
                (now(), session_key))
