"""Use Chromeria's committed thread event stream to bound purpose refreshes."""

import hashlib
import json

from .. import __version__

PREFIX = "orchestration_v2_projection_"
TABLES = ("threads", "runs", "provider_threads", "run_attempts", "provider_turns",
          "subagents", "turn_items", "provider_sessions")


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
    for seq, thread, kind, version in native.execute(
            "SELECT sequence,stream_id,aggregate_kind,application_event_version"
            " FROM orchestration_events WHERE sequence>? AND sequence<=? ORDER BY sequence", (start, head[0])):
        if seq != start + 1 or not isinstance(thread, str) or kind != 'thread' or version != 2:
            return None
        threads.add(thread)
        start = seq
    if not threads:
        return set()
    if con.execute("SELECT 1 FROM t3_purpose_rejects LIMIT 1").fetchone():
        return None
    # Native child boundaries reference turns in another thread. Include
    # both ends, including relationships from before a child was removed.
    edges = list(native.execute(f"SELECT thread_id,child_thread_id FROM {PREFIX}subagents"
                                " WHERE origin='provider_native' AND child_thread_id IS NOT NULL"))
    edges += list(con.execute("SELECT thread_id,child_thread_id FROM t3_source_participants"
                              " WHERE kind='provider_native' AND child_thread_id IS NOT NULL"))
    while True:
        before = len(threads)
        for parent, child in edges:
            if parent in threads or child in threads:
                threads.update((parent, child))
        if before == len(threads):
            return threads


def restrict(native, threads, *, prompt_only=False):
    # TEMP views are connection-local. The read-only main database is never modified.
    native.execute("CREATE TEMP TABLE changed_threads(id TEXT PRIMARY KEY)")
    native.executemany("INSERT INTO changed_threads VALUES(?)", ((t,) for t in threads))
    prompt_tables = ("messages", "runs", "provider_threads", "run_attempts", "provider_turns")
    for name in prompt_tables if prompt_only else TABLES:
        native.execute(f"CREATE TEMP VIEW {PREFIX}{name} AS SELECT * FROM main.{PREFIX}{name}"
                       " WHERE thread_id IN changed_threads")


def restore(native):
    for name in TABLES:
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
