"""Antigravity conversation usage databases and their sibling JSONL transcripts."""

import json
import os
import re
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from .. import db, privacy
from ..identity import SessionIdentity, skill_from_path
from ..ingest import JsonlSource, fingerprint, insert_event, iso_ts, stored_path, text_hash
from . import antigravity_prompt, antigravity_usage as usage
from .discovery import path_info, record_paths
from .t3 import t3_home

HARNESS = "antigravity"
_EVENTS_VERSION = 3  # Replay transcripts to match request-first prompts (#207).
APP_DIRS = ("antigravity", "antigravity-cli", "antigravity-ide", "antigravity-backup", "antigravity-acp")
# Known trajectory bookkeeping steps with no event identity. New types still
# produce an unknown_record diagnostic.
UNINDEXED_STEPS = frozenset("""
    CONVERSATION_HISTORY SYSTEM_MESSAGE ERROR_MESSAGE
""".split())
RESULT_STEPS = frozenset("""
    GENERIC VIEW_FILE READ_FILE VIEW_FILE_OUTLINE VIEW_CODE_ITEM LIST_DIR LIST_DIRECTORY
    EDIT_FILE WRITE_FILE WRITE_TO_FILE REPLACE_FILE_CONTENT MULTI_REPLACE_FILE_CONTENT
    RUN_COMMAND CODE_ACTION GREP_SEARCH FIND_BY_NAME SEARCH_WEB INVOKE_SUBAGENT
""".split())
READ_TOOLS = frozenset({"read_file", "view_file"})
FILE_CHANGE_TOOLS = frozenset({
    "edit_file", "write_file", "write_to_file",
    "replace_file_content", "multi_replace_file_content",
})
LOGS = (".system_generated", "logs")
TRANSCRIPTS = ("transcript_full.jsonl", "transcript.jsonl")
CAPABILITIES = [
    ("model_usage", True, "generation and step primary/retry usage merged by native response aliases"),
    ("tool_calls", True, "planner tool calls with names, safe targets and argument fingerprints"),
    ("tool_results", True, "tool result steps paired in order with planner calls; status, exit_code and byte size retained"),
    ("read_evidence", True, "read_file and view_file calls with Path, AbsolutePath or TargetFile"),
    ("skill_file_reads", True, "reads under an installed Skill directory as skill_read with the skill name"),
    ("file_changes", True, "edit_file, write_file and replace tool calls as file_change events"),
    ("compaction", True, "CHECKPOINT steps indexed as compaction events"),
    ("instruction_identity", True, "direction blocks in input and version paths in file reads"),
    ("assistant_message", True, "planner text in the native transcript, retrieved by event show"),
    ("human_input", True, "explicit user input steps; prompt excerpts are withheld"),
    ("lifecycle_task", True, "turn starts at explicit user input; completion time is unknown"),
]


def discover(root=None, *, strict=False):
    """An explicit root is a GEMINI_HOME. Default discovery includes T3 profiles."""
    homes = {Path(root)} if root is not None else {Path.home() / ".gemini"}
    roots = set()
    if root is None:
        if os.environ.get("GEMINI_HOME"):
            homes.add(Path(os.environ["GEMINI_HOME"]).expanduser())
        roots.add(Path.home() / ".config" / "antigravity")
        for value in os.environ.get("ANTIGRAVITY_DATA_DIR", "").split(","):
            if value.strip():
                roots.add(Path(value.strip()).expanduser())
        for state in ("userdata", "dev"):
            profiles = Path(t3_home()) / state / "providers" / HARNESS
            try:
                roots.update(profile / "antigravity-acp" for profile in profiles.iterdir())
            except (FileNotFoundError, NotADirectoryError):
                pass
    roots.update(home / app for home in homes for app in APP_DIRS)
    paths = set()
    for app in roots:
        conversation_dir = app / "conversations"
        if path_info(str(conversation_dir)) is not None:
            databases = record_paths(str(conversation_dir), "**", "*.db", strict=strict)
        else:
            databases = record_paths(str(app), "*.db", strict=strict)
        paths.update(p for p in databases if os.path.basename(p) != "conversation_summaries.db")
        for filename in TRANSCRIPTS:
            for path in record_paths(str(app), "brain", "*", *LOGS, filename, strict=strict):
                if filename == TRANSCRIPTS[0] or not path_info(str(Path(path).with_name(TRANSCRIPTS[0]))):
                    paths.add(path)
    return sorted(paths)


def transcript_step(obj):
    """Validate a step before either indexing it or serving its content."""
    if not isinstance(obj, dict):
        raise ValueError("schema_error")
    idx = obj.get("step_index")
    if type(idx) is not int or not 0 <= idx <= usage.MAX_INTEGER:
        raise ValueError("missing_id")
    kind = obj.get("type")
    if not isinstance(kind, str):
        raise ValueError("schema_error")
    if kind in UNINDEXED_STEPS:
        return None
    if kind == "CHECKPOINT" or kind in RESULT_STEPS:
        truncated = obj.get("truncated_fields")
        if truncated is not None and not isinstance(truncated, list):
            raise ValueError("schema_error")
        content = obj.get("content")
        if content is not None and not isinstance(content, str):
            raise ValueError("schema_error")
        return idx, kind, content, []
    expected_source = {"PLANNER_RESPONSE": "MODEL", "USER_INPUT": "USER_EXPLICIT"}.get(kind)
    if expected_source is None or obj.get("source", expected_source) != expected_source:
        raise ValueError("unknown_record")
    truncated = obj.get("truncated_fields")
    if truncated is not None and not isinstance(truncated, list):
        raise ValueError("schema_error")
    content = obj.get("content")
    if content is not None and not isinstance(content, str):
        raise ValueError("schema_error")
    calls = obj.get("tool_calls")
    if calls is None:
        calls = []
    if not isinstance(calls, list) or any(
        not isinstance(c, dict) or not privacy.filter_event_name("tool_call", c.get("name"))
        for c in calls
    ):
        raise ValueError("schema_error")
    return idx, kind, content, calls


def _transcript(con, path, stats, full):
    p = Path(path)
    if p.name not in TRANSCRIPTS or p.parent.parts[-2:] != LOGS or p.parent.parent.parent.parent.name != "brain":
        raise ValueError("unsupported transcript path")
    sid = p.parents[2].name
    key = f"{HARNESS}:{sid}"
    src = JsonlSource(con, HARNESS, path, full=full)
    needs_upgrade = (
        "antigravity_events_version" in src.row.keys()
        and src.row["antigravity_events_version"] != _EVENTS_VERSION)
    if not needs_upgrade and src.unchanged and src.recheck_unchanged():
        return False
    src.start_offset = 0  # Rebuild turn boundaries even when the file only grew.
    con.execute("DELETE FROM import_errors WHERE harness=? AND source_path=?", (HARNESS, path))
    turn = None
    identity = SessionIdentity()
    first_ts = last_ts = None
    pending_calls: list[dict] = []
    for ordinal, obj, raw in src.records():
        try:
            if obj is None:
                raise ValueError("malformed_json")
            parsed = transcript_step(obj)
            if parsed is None:
                continue
            idx, kind, content, calls = parsed
        except ValueError as exc:
            src.error(ordinal, str(exc))
            stats["malformed"] += 1
            continue
        ts = iso_ts(obj["created_at"]) if isinstance(obj.get("created_at"), str) else None
        if ts is not None:
            first_ts = min(first_ts, ts) if first_ts is not None else ts
            last_ts = max(last_ts, ts) if last_ts is not None else ts
        step = f"step:{idx}"
        if kind == "USER_INPUT":
            pending_calls.clear()
            turn = f"{key}:{step}"
            con.execute("INSERT INTO turns(turn_id,source_id,session_key,session_id,started_at)"
                        " VALUES(?,?,?,?,?) ON CONFLICT(turn_id) DO UPDATE SET"
                        " source_id=excluded.source_id,started_at=excluded.started_at",
                        (turn, src.source_id, key, sid, ts))
            if content:
                identity.observe_text(content)
                digest = text_hash(content)
                genuine = int(obj.get("source") == "USER_EXPLICIT")
                message_kind = "genuine" if genuine else "unknown"
                cur = con.execute("INSERT OR IGNORE INTO user_messages(native_id,source_id,session_key,"
                                  "turn_id,ordinal_num,ts,kind,text_hash,text_excerpt,is_genuine)"
                                  " VALUES(?,?,?,?,?,?,?,?,'',?)",
                                  (turn, src.source_id, key, turn, idx, ts, message_kind, digest, genuine))
                stats["user_messages_inserted"] += cur.rowcount
                if not cur.rowcount:
                    con.execute("UPDATE user_messages SET source_id=?,ts=?,text_hash=?,kind=?,is_genuine=?,text_excerpt='' "
                                "WHERE native_id=?", (src.source_id, ts, digest, message_kind, genuine, turn))
                con.execute("DELETE FROM antigravity_requests WHERE native_id=?", (turn,))
                con.executemany("INSERT INTO antigravity_requests VALUES(?,?,?)",
                                ((turn, agent, digest) for agent, digest in antigravity_prompt.delivered_requests(content)))
            items = [("lifecycle", step, {"name": "turn_started"})]
        elif kind == "CHECKPOINT":
            pending_calls.clear()
            items = [("compaction", step, {"name": "compaction"})]
        elif kind in RESULT_STEPS:
            items = []
            if pending_calls:
                pending = pending_calls.pop(0)
                size_bytes = len(content.encode("utf-8")) if isinstance(content, str) else None
                exit_code = obj.get("exit_code")
                if type(exit_code) is not int:
                    exit_code = None
                raw_status = obj.get("status")
                if obj.get("error") or (exit_code is not None and exit_code != 0) or raw_status in ("ERROR", "FAILED"):
                    status = "error"
                elif raw_status in ("CANCELLED", "CANCELED"):
                    status = "cancelled"
                else:
                    status = "ok"
                truncated = 1 if "content" in (obj.get("truncated_fields") or []) else None
                detail = {"exit_code": exit_code} if exit_code is not None else None
                items.append(("tool_result", pending["call_id"], dict(
                    name=pending["name"], target=pending["target"], status=status,
                    size_bytes=size_bytes, truncated=truncated, detail=detail)))
                if pending["read_id"] is not None:
                    con.execute(
                        "UPDATE events SET status=?, size_bytes=COALESCE(?, size_bytes)"
                        " WHERE session_key=? AND family IN ('read','skill_read') AND native_id=?",
                        (status, size_bytes, key, pending["read_id"]))
        else:
            pending_calls.clear()
            items = []
            if content:
                items.append(("assistant_message", step, dict(name="assistant_message",
                              size_bytes=len(content.encode()), detail={"excerpt": privacy.assistant_excerpt(content)},
                              truncated="content" in (obj.get("truncated_fields") or []))))
            for slot, call in enumerate(calls):
                call_name = call["name"]
                call_id = f"{step}:call:{slot}"
                args = call.get("args")
                target = None
                path_target = None
                read_id = None
                if isinstance(args, dict):
                    if call_name in READ_TOOLS:
                        raw_path = args.get("Path") or args.get("AbsolutePath") or args.get("TargetFile")
                        if isinstance(raw_path, str) and raw_path:
                            path_target = raw_path
                            target = raw_path
                            identity.observe_path(raw_path)
                    elif call_name in FILE_CHANGE_TOOLS:
                        raw_path = (args.get("Path") or args.get("AbsolutePath")
                                    or args.get("TargetFile") or args.get("FilePath"))
                        if isinstance(raw_path, str) and raw_path:
                            path_target = raw_path
                            target = raw_path
                    elif call_name == "run_command":
                        target = args.get("CommandLine")
                items.append(("tool_call", call_id, dict(name=call_name, target=target,
                              fingerprint=fingerprint(json.dumps(args, sort_keys=True)) if args is not None else None)))
                if call_name in READ_TOOLS and path_target:
                    read_id = f"{call_id}:read"
                    detail = {}
                    if isinstance(args, dict):
                        start_line = args.get("StartLine")
                        end_line = args.get("EndLine")
                        if type(start_line) is int:
                            detail["start_line"] = start_line
                            if type(end_line) is int and end_line >= start_line:
                                detail["num_lines"] = end_line - start_line + 1
                    raw_skill = skill_from_path(path_target)
                    safe_skill = privacy.filter_target(raw_skill, family="skill_read") if raw_skill else None
                    if safe_skill:
                        items.append(("skill_read", read_id, dict(
                            name=safe_skill, target=safe_skill, status="ok",
                            detail={**detail, "skill": safe_skill, "skill_path": path_target})))
                    else:
                        items.append(("read", read_id, dict(
                            name=call_name, target=path_target, status="ok",
                            detail=detail or None)))
                elif call_name in FILE_CHANGE_TOOLS and path_target:
                    fc_name = "write" if "write" in call_name else "edit"
                    items.append(("file_change", f"{call_id}:change", dict(
                        name=fc_name, target=path_target, detail={"paths": [path_target]})))
                pending_calls.append({"call_id": call_id, "name": call_name, "target": target, "read_id": read_id})
        for family, native_id, values in items:
            insert_event(con, stats, source_id=src.source_id, session_key=key,
                         family=family, native_id=native_id, ts=ts, ordinal=idx,
                         turn_id=turn, reconcile=True, **values)
            # A full transcript may appear after the compact copy was indexed.
            con.execute("UPDATE events SET source_id=? WHERE session_key=? AND family=? AND native_id=?"
                        " AND source_id!=?", (src.source_id, key, family, native_id, src.source_id))
    db.upsert_session(con, key, HARNESS, sid, src.source_id, started_at=first_ts, ended_at=last_ts, **identity.fields(con))
    src.finish(session_id=sid)
    if "antigravity_events_version" in src.row.keys():
        con.execute("UPDATE sources SET antigravity_events_version=? WHERE id=?",
                    (_EVENTS_VERSION, src.source_id))
    return True


def _signature(path):
    parts = []
    for candidate in (path, path + "-wal"):
        st = path_info(candidate)
        parts.append((st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns)
                     if st is not None else None)
    if parts[0] is None:
        raise FileNotFoundError(path)
    return fingerprint(*parts), parts[0]


def _database(con, path, stats, full):
    stamp, (_, ino, size, mtime, _) = _signature(path)
    prev = con.execute("SELECT id,sha256,privacy_version FROM sources WHERE harness=? AND path=?",
                       (HARNESS, path)).fetchone()
    if (not full and prev and prev["sha256"] == stamp and prev["privacy_version"] == privacy.PRIVACY_VERSION
            and _signature(path)[0] == stamp):
        return False
    sid = Path(path).stem
    con.execute("DELETE FROM import_errors WHERE harness=? AND source_path=?", (HARNESS, path))

    def bad(idx, reason):
        con.execute("INSERT INTO import_errors(harness,source_path,ordinal_num,error,line_excerpt,created_at)"
                    " VALUES(?,?,?,?,'',?)", (HARNESS, path, idx, reason, db.now()))
        stats["malformed"] += 1

    rejected = set()
    with closing(sqlite3.connect(Path(path).resolve().as_uri() + "?mode=ro", uri=True)) as native:
        native.execute("BEGIN")
        evidence = usage.read_database(native, bad, rejected)
    if prev and (evidence is None or rejected) and prev["privacy_version"] == privacy.PRIVACY_VERSION:
        cached = con.execute("SELECT evidence FROM antigravity_databases WHERE source_id=?",
                             (prev["id"],)).fetchone()
        if cached:
            if evidence is None:
                # The replacement has no usable schema. Keep the last good
                # snapshot and its fingerprint so a later sync can retry it.
                return False
            earlier = json.loads(cached[0])
            evidence["usage"].extend(r for r in earlier["usage"] if (r["table"], r["idx"]) in rejected)
    # Store the pre-read fingerprint. A writer racing this snapshot forces a replay.
    source_id, = con.execute(
        "INSERT INTO sources(harness,path,sha256,session_id,imported_at,size_bytes,ino,mtime_ns,privacy_version)"
        " VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(harness,path) DO UPDATE SET sha256=excluded.sha256,"
        " imported_at=excluded.imported_at,session_id=excluded.session_id,size_bytes=excluded.size_bytes,"
        " ino=excluded.ino,mtime_ns=excluded.mtime_ns,privacy_version=excluded.privacy_version RETURNING id",
        (HARNESS, path, stamp, sid if evidence is not None else None, db.now(), size, ino, mtime,
         privacy.PRIVACY_VERSION)).fetchone()
    con.execute("DELETE FROM antigravity_databases WHERE source_id=?", (source_id,))
    if evidence is not None:
        timestamps = [r["ts"] for r in evidence["usage"] if r["ts"] is not None]
        if evidence["started"] is not None:
            timestamps.append(evidence["started"])
        db.upsert_session(con, f"{HARNESS}:{sid}", HARNESS, sid, source_id,
                          started_at=min(timestamps, default=None), ended_at=max(timestamps, default=None))
        con.execute("INSERT INTO antigravity_databases VALUES(?,?)", (source_id, json.dumps(evidence)))
    return True


def _dependencies(con):
    """Bootstrap once from the previous release's compact snapshots."""
    if con.execute("SELECT 1 FROM sqlite_master WHERE name='antigravity_links'").fetchone():
        return
    con.execute("CREATE INDEX antigravity_sessions ON sources(session_id) WHERE harness='antigravity'")
    con.execute("CREATE TABLE antigravity_links(sid TEXT,kind TEXT,value TEXT,name TEXT,"
                " PRIMARY KEY(sid,kind,value,name)) WITHOUT ROWID")
    con.execute("CREATE INDEX antigravity_reverse ON antigravity_links(kind,value,name,sid)")
    for sid, in con.execute("SELECT DISTINCT s.session_id FROM antigravity_databases d"
                            " JOIN sources s ON s.id=d.source_id"):
        _index(con, sid)


def _copies(con, sid):
    return con.execute("SELECT s.path,s.id,d.evidence FROM sources s JOIN antigravity_databases d"
                       " ON d.source_id=s.id WHERE s.harness='antigravity' AND s.session_id=?", (sid,))


def _index(con, sid):
    links = set()
    for _, _, encoded in _copies(con, sid):
        data = json.loads(encoded)
        links.update(("name", str(mid), name) for mid, name in data["names"])
        for row in data["usage"]:
            links.update(("alias", key, "") for key in row["keys"])
            if row["model_id"] and not usage.concrete(row["model"]):
                links.add(("model", str(row["model_id"]), ""))
    con.execute("DELETE FROM antigravity_links WHERE sid=?", (sid,))
    con.executemany("INSERT INTO antigravity_links VALUES(?,?,?,?)",
                    ((sid, *link) for link in links))


def _aliases(con, affected):
    pending = list(affected)
    while pending:
        for sid, in con.execute(
                "SELECT b.sid FROM antigravity_links a JOIN antigravity_links b"
                " ON b.kind='alias' AND b.value=a.value WHERE a.sid=? AND a.kind='alias'",
                (pending.pop(),)):
            if sid not in affected:
                affected.add(sid)
                pending.append(sid)


def _names(con, mid):
    names = {r[0] for r in con.execute(
        "SELECT DISTINCT name FROM antigravity_links WHERE kind='name' AND value=?", (str(mid),))}
    # A base name and its effort variants agree on the model, not the effort.
    base = usage.MODEL_IDS.get(int(mid))
    if len(names) > 1 and base and base.startswith("gemini-4-") and all(
            re.sub(r"-(?:low|medium|high|xhigh)$", "", name) == base for name in names):
        return {base}
    return names


def _affected(con, databases, changed):
    # A replacement can split an alias group as well as bridge two groups.
    _aliases(con, changed)
    for sid in databases:
        old = {r[0] for r in con.execute(
            "SELECT value FROM antigravity_links WHERE sid=? AND kind='name'", (sid,))}
        new = {str(mid) for _, _, encoded in _copies(con, sid)
               for mid, _ in json.loads(encoded)["names"]}
        before = {mid: _names(con, mid) for mid in old | new}
        _index(con, sid)
        for mid, names in before.items():
            if names != _names(con, mid):
                changed.update(r[0] for r in con.execute(
                    "SELECT sid FROM antigravity_links WHERE kind='model' AND value=?", (mid,)))
    _aliases(con, changed)
    return changed


def _project(con, stats, affected):
    candidates = []
    copies = [(path, source_id, sid, encoded) for sid in affected
              for path, source_id, encoded in _copies(con, sid)]
    for _, source_id, sid, encoded in sorted(copies):
        data = json.loads(encoded)
        for row in data["usage"]:
            row.update(source_id=source_id, sid=sid, started=data["started"],
                       locator=f"{sid}:{row['table']}:{row['idx']}:{row['slot']}")
            candidates.append(row)
    turns = defaultdict(list)
    previous = set()
    for sid in affected:
        key = f"{HARNESS}:{sid}"
        turns[sid] = list(con.execute(
            "SELECT e.ordinal_num,t.turn_id FROM events e JOIN turns t ON t.turn_id=e.turn_id"
            " WHERE e.session_key=? AND e.family='lifecycle' AND e.name='turn_started'"
            " ORDER BY e.ordinal_num", (key,)))
        previous.update(r[0] for r in con.execute(
            "SELECT response_id FROM responses WHERE session_key=?", (key,)))
    names = {}
    seen = set()
    for group in usage.grouped(candidates):
        row = group[0]
        sid = row["sid"]
        keys = sorted({key for member in group for key in member["keys"]})
        rid = f"{HARNESS}:{keys[0] if keys else row['locator']}"
        counts = [max(col) for col in zip(*(m["counts"] for m in group))]
        if sum(counts[:4]) > usage.MAX_INTEGER:
            con.execute("INSERT INTO import_errors(harness,source_path,ordinal_num,error,line_excerpt,created_at)"
                        " SELECT ?,s.path,?,'usage_conflict','',? FROM sources s WHERE s.id=? AND NOT EXISTS"
                        " (SELECT 1 FROM import_errors WHERE harness=? AND source_path=s.path"
                        " AND ordinal_num=? AND error='usage_conflict')",
                        (HARNESS, row["idx"], db.now(), row["source_id"], HARNESS, row["idx"]))
            stats["malformed"] += 1
            continue
        seen.add(rid)
        ts = min((m["ts"] for m in group if m["ts"] is not None), default=row["started"])
        model = next((m["model"] for m in group if usage.concrete(m["model"])), None)
        model_id = next((m["model_id"] for m in group if m["model_id"]), None)
        if not model and model_id:
            if model_id not in names:
                names[model_id] = _names(con, model_id)
            learned = names[model_id]
            model = next(iter(learned)) if len(learned) == 1 else None
            if not learned:
                model = usage.MODEL_IDS.get(model_id)
        model = model or next((m["model"] for m in group if m["model"]), None)
        if model is None and model_id:
            model = f"antigravity-model-{model_id}"
        steps = {m["idx"] for m in group if m["table"] == "steps" and m["sid"] == sid}
        idx = next(iter(steps)) if len(steps) == 1 else None
        turn = None
        if idx is not None:
            boundaries = turns[sid]
            at = bisect_right(boundaries, idx, key=lambda pair: pair[0])
            if at:
                turn = boundaries[at - 1][1]
        columns = ("source_id,harness,session_key,session_id,turn_id,ordinal_num,ts,model,semantics,"
                   "input_tokens,cached_input_tokens,cache_write_input_tokens,output_tokens,"
                   "reasoning_output_tokens,total_tokens")
        values = (row["source_id"], HARNESS, f"{HARNESS}:{sid}", sid, turn, idx, ts, model,
                  usage.SEMANTICS, *counts, sum(counts[:4]))
        con.execute(f"INSERT INTO responses(response_id,{columns}) VALUES({','.join('?' for _ in range(16))})"
                    f" ON CONFLICT(response_id) DO UPDATE SET ({columns})="
                    f"({','.join('excluded.' + col for col in columns.split(','))})", (rid, *values))
    con.executemany("DELETE FROM responses WHERE response_id=?", ((rid,) for rid in previous - seen))
    stats["responses_inserted"] = len(seen - previous)


def sync(con, root=None, full=False, source=None, *, unchanged_paths=(),
         discovered_paths=None):
    stats = dict(harness=HARNESS, sources=0, unchanged=0, responses_inserted=0,
                 events_inserted=0, events_updated=0, user_messages_inserted=0, malformed=0, failed=[])
    try:
        if source:
            paths = [source]
        elif root is not None:
            paths = discover(root, strict=True)
        elif discovered_paths is not None:
            paths = list(discovered_paths)
        else:
            paths = discover(root, strict=True)
    except OSError as exc:
        stats["failed"].append({"path": exc.filename, "error": str(exc)})
        return stats
    if not paths:
        return stats
    unchanged_set = set() if full or not unchanged_paths else set(unchanged_paths)
    if unchanged_set:
        cols = {row["name"] for row in con.execute("PRAGMA table_info(sources)")}
        if "antigravity_events_version" in cols:
            stale = {
                row[0] for row in con.execute(
                    "SELECT path FROM sources WHERE harness=?"
                    " AND path NOT LIKE '%.db'"
                    " AND COALESCE(antigravity_events_version, 0) < ?",
                    (HARNESS, _EVENTS_VERSION))
            }
            if stale:
                unchanged_set = {
                    p for p in unchanged_set
                    if p not in stale and os.path.realpath(p) not in stale
                }
    skipped_count = sum(1 for p in paths if p in unchanged_set)
    changed_raw = [p for p in paths if p not in unchanged_set]
    stats["sources"] = skipped_count
    stats["unchanged"] = skipped_count
    if not changed_raw and not full:
        return stats
    con.execute("CREATE TABLE IF NOT EXISTS antigravity_databases("
                "source_id INTEGER PRIMARY KEY REFERENCES sources(id), evidence TEXT NOT NULL)")
    if not con.in_transaction:
        con.execute("BEGIN")
    con.execute("CREATE TABLE IF NOT EXISTS antigravity_requests("
                "native_id TEXT NOT NULL REFERENCES user_messages(native_id) ON DELETE CASCADE,"
                "agent INTEGER NOT NULL,digest TEXT)")
    con.execute("CREATE INDEX IF NOT EXISTS antigravity_requests_input ON antigravity_requests(native_id)")
    _dependencies(con)
    changed = set()
    databases = set()
    seen_inodes = {}
    for path in dict.fromkeys(stored_path(con, HARNESS, os.path.realpath(p), seen_inodes) for p in changed_raw):
        con.execute("SAVEPOINT antigravity_source")
        local = stats.copy()
        try:
            reader = _database if path.endswith(".db") else _transcript
            imported = reader(con, path, local, full)
        except (OSError, sqlite3.Error, ValueError) as exc:
            con.execute("ROLLBACK TO antigravity_source")
            stats["failed"].append({"path": path, "error": str(exc)})
        else:
            stats = local
            if imported:
                if reader is _database:
                    sid = Path(path).stem
                    databases.add(sid)
                else:
                    sid = Path(path).parents[2].name
                changed.add(sid)
            stats["unchanged"] += int(not imported)
            stats["sources"] += 1
        finally:
            con.execute("RELEASE antigravity_source")
    try:
        if changed:
            affected = _affected(con, databases, changed)
            if full:
                affected.update(r[0] for r in con.execute(
                    "SELECT session_id FROM sources WHERE harness='antigravity' AND session_id IS NOT NULL"))
            _project(con, stats, affected)
        con.commit()
    except (sqlite3.Error, ValueError):
        con.rollback()
        raise
    return stats
