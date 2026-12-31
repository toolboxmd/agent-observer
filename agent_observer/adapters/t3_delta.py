"""Use Chromeria's committed thread event stream to bound purpose refreshes."""

import hashlib
import json

from .. import __version__, db

PREFIX = "orchestration_v2_projection_"
TABLES = ("threads", "runs", "provider_threads", "run_attempts", "provider_turns",
          "subagents", "turn_items", "provider_sessions")


PROMPT_TABLES = ("messages", "runs", "provider_threads", "run_attempts", "provider_turns")


def changed_threads(con, native, tables, path, full, deleted):
    """Return None for a rebuild. A missing anchor also covers event log pruning."""
    saved = con.execute("SELECT value FROM schema_meta WHERE key='t3_projection'").fetchone()
    con.execute("DELETE FROM schema_meta WHERE key='t3_projection'")
    if ("orchestration_events" not in tables or PREFIX + "metadata" not in tables
            or not all(PREFIX + name in tables for name in TABLES)):
        return None
    head = native.execute(f"""SELECT sequence,event_id FROM orchestration_events
        JOIN {PREFIX}metadata ON last_sequence=sequence
        WHERE projection_name='thread-projections' AND schema_version=2""").fetchone()
    if not head:
        return None
    def digest(event):
        return hashlib.sha256(event.encode()).hexdigest()

    con.execute("INSERT INTO schema_meta VALUES('t3_projection',?)",
                (json.dumps([path, head[0], digest(head[1]), __version__]),))
    if full or not saved:
        return None
    previous_path, start, anchor, version = json.loads(saved[0])
    if previous_path != path or version != __version__ or start > head[0]:
        return None
    row = native.execute("SELECT event_id FROM orchestration_events WHERE sequence=?", (start,)).fetchone()
    if not row or digest(row[0]) != anchor:
        return None
    # Purge can follow deletion in a later commit with no new event.
    # Until then a deleted parent still needs its native child turns.
    threads = set(deleted)
    # Project events change no thread projection: Chromeria deletes a project's
    # threads through their own events.
    for seq, thread, kind, version in native.execute(
            "SELECT sequence,stream_id,aggregate_kind,application_event_version"
            " FROM orchestration_events WHERE sequence>? AND sequence<=? ORDER BY sequence", (start, head[0])):
        if seq != start + 1 or not isinstance(thread, str) or kind not in ('thread', 'project') or version != 2:
            return None
        if kind == 'thread':
            threads.add(thread)
        start = seq
    if con.execute("SELECT 1 FROM t3_purpose_rejects LIMIT 1").fetchone():
        return None
    if not threads:
        return set()
    # Walk both versions of the native-child graph. A removed edge can
    # invalidate the former parent just as an added edge affects the new one.
    con.execute("CREATE INDEX IF NOT EXISTS t3_old_children ON t3_source_participants(child_thread_id)")
    pending = list(threads)
    while pending:
        thread = pending.pop()
        for db, table, kind in ((native, PREFIX + "subagents", "origin"),
                                (con, "t3_source_participants", "kind")):
            for src, dst in (("thread_id", "child_thread_id"), ("child_thread_id", "thread_id")):
                for other, in db.execute(f"SELECT {dst} FROM {table} WHERE {src}=?"
                                         f" AND {kind}='provider_native'", (thread,)):
                    if other is not None and other not in threads:
                        threads.add(other)
                        pending.append(other)
    return threads


def restrict(native, threads, *, prompt_only=False):
    # TEMP views are connection-local. The read-only main database is never modified.
    native.execute("CREATE TEMP TABLE changed_threads(id TEXT PRIMARY KEY)")
    native.executemany("INSERT INTO changed_threads VALUES(?)", ((t,) for t in threads))
    for name in PROMPT_TABLES if prompt_only else TABLES:
        native.execute(f"CREATE TEMP VIEW {PREFIX}{name} AS SELECT * FROM main.{PREFIX}{name}"
                       " WHERE thread_id IN changed_threads")


def restore(native, *, prompt_only=False):
    for name in PROMPT_TABLES if prompt_only else TABLES:
        native.execute(f"DROP VIEW temp.{PREFIX}{name}")
    native.execute("DROP TABLE temp.changed_threads")


def _owner(table, names):
    if table == 'grok_calls':
        return 'provider_turn_id'
    if table == 'capabilities':
        return 'provider_session_id'
    return 'thread_id' if 'thread_id' in names else 'run_id'


def prepare(con, tables):
    for table, names in tables.items():
        key = _owner(table, names)
        for prefix in ('t3_source_', 't3_purpose_'):
            target = prefix + table
            if not db.covered(con, target + "_scope", target, key):
                con.execute(f"CREATE INDEX IF NOT EXISTS {target}_scope ON {target}({key})")


def clear(con, native, tables, threads, path):
    """Remove old dependencies before their parent rows. Only one source can use this path."""
    for name in tables:
        for sort in ('min', 'max'):
            owner = con.execute(f"SELECT {sort}(source_path) FROM t3_source_{name}").fetchone()[0]
            if owner not in (None, path):
                return None
    args = (json.dumps(list(threads)),)
    ids = "(SELECT value FROM json_each(?))"
    runs = f"(SELECT run_id FROM t3_source_runs WHERE thread_id IN {ids})"
    turns = f"(SELECT provider_turn_id FROM t3_source_turns WHERE run_id IN {runs})"
    sessions = [r[0] for r in native.execute(
        f"SELECT provider_session_id FROM {PREFIX}provider_sessions WHERE thread_id IN {ids}", args)]
    scope = {'run_id': runs, 'thread_id': ids, 'provider_turn_id': turns, 'provider_session_id': ids}
    limits = {}
    # Grok calls require the old turn IDs. Turn ownership requires the old runs.
    for table in sorted(tables, key=lambda t: (t == 'runs', t == 'turns')):
        key = _owner(table, tables[table])
        values = (json.dumps(sessions),) if key == 'provider_session_id' else args
        for prefix in ('t3_source_', 't3_purpose_'):
            con.execute(f"DELETE FROM {prefix}{table} WHERE {key} IN {scope[key]}", values)
        limits[table] = con.execute(f"SELECT coalesce(max(rowid),0) FROM t3_source_{table}").fetchone()[0]
    con.execute(f"DELETE FROM t3_source_aware_threads WHERE thread_id IN {ids}", args)
    return limits


def track(con):
    """Native adapters commit independently, sometimes on a different connection."""
    con.execute("CREATE TABLE IF NOT EXISTS t3_dirty(session_key TEXT PRIMARY KEY)")
    for table in ("sessions", "user_messages", "responses", "t3_purpose_sessions",
                  "t3_native_prompt_origins", "session_assignments"):
        for op, row in (("insert", "new"), ("delete", "old"), ("update", "old"), ("update", "new")):
            con.execute(f"CREATE TRIGGER IF NOT EXISTS t3_{table}_{op}_{row} AFTER {op} ON {table}"
                        f" WHEN {row}.session_key IS NOT NULL BEGIN"
                        f" INSERT INTO t3_dirty VALUES({row}.session_key) ON CONFLICT DO NOTHING; END")
    con.execute("CREATE TABLE IF NOT EXISTS t3_members(thread TEXT PRIMARY KEY, root TEXT, parent TEXT)")
    con.execute("CREATE TABLE IF NOT EXISTS t3_cursors(thread TEXT, native TEXT)")
    for table, col in (("t3_members", "root"), ("t3_members", "parent"), ("t3_cursors", "native"),
                       ("t3_cursors", "thread"),
                       ("sessions", "native_id"), ("t3_threads", "root_thread_id"),
                       ("t3_threads", "native_session"), ("t3_turn_origins", "thread_id"),
                       ("t3_source_aware_threads", "thread_id"),
                       ("session_assignments", "evidence")):
        con.execute(f"CREATE INDEX IF NOT EXISTS t3_{table}_{col} ON {table}({col})")


def remember(con, scope, lineage, threads, root):
    for table in ("t3_members", "t3_cursors"):
        con.execute(f"DELETE FROM {table}" + ("" if scope is None else " WHERE thread IN t3_scope"))
    con.executemany("INSERT INTO t3_members VALUES(?,?,?)",
                    ((t, root(t, lineage), lineage.get(t, {}).get("parent"))
                     for t in lineage.keys() | threads.keys()))
    con.executemany("INSERT INTO t3_cursors VALUES(?,?)",
                    ((t, b[1] if isinstance(b, tuple) else b)
                     for t, bindings in threads.items() for b in bindings))


def tree_scope(con, changed, lineage, bindings):
    """Include both trees after a move and all owners of a shared cursor."""
    scope = set()
    pending = set(changed)
    for key, in con.execute("SELECT session_key FROM t3_dirty"):
        for sid, in con.execute("SELECT native_id FROM sessions WHERE session_key=?", (key,)):
            pending.update(_owners(con, sid))
        if key.startswith("claude:"):
            pending.update(r[0] for r in con.execute(
                "SELECT o.thread_id FROM user_messages u JOIN t3_turn_origins o"
                " ON o.message_id IN (substr(u.native_id,8),substr(u.alias_id,8)) WHERE u.session_key=?", (key,)))
    for entry in lineage.values():
        pending.update(filter(None, (entry["parent"], entry["root"])))
    for sid in bindings:
        pending.update(_owners(con, sid))
    while pending:
        t = pending.pop()
        if t in scope:
            continue
        scope.add(t)
        for root, parent in con.execute("SELECT root,parent FROM t3_members WHERE thread=?", (t,)):
            pending.update(filter(None, (root, parent)))
        for col in ("root", "parent"):
            pending.update(r[0] for r in con.execute(f"SELECT thread FROM t3_members WHERE {col}=?", (t,)))
        for sid, in con.execute("SELECT native FROM t3_cursors WHERE thread=?", (t,)):
            pending.update(_owners(con, sid))
    con.execute("CREATE TEMP TABLE t3_scope(id TEXT PRIMARY KEY)")
    con.executemany("INSERT INTO t3_scope VALUES(?)", ((t,) for t in scope))
    return scope


def _owners(con, sid):
    # Claude child identifiers extend the cursor with colon-delimited suffixes.
    for prefix in [sid] + [sid[:i] for i, char in enumerate(sid) if char == ":"]:
        yield from (r[0] for r in con.execute("SELECT thread FROM t3_cursors WHERE native=?", (prefix,)))
    yield from (r[0] for r in con.execute(
        "SELECT thread FROM t3_cursors WHERE native>=? AND native<?", (sid + ":", sid + ";")))
