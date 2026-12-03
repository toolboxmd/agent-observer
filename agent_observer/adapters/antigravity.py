"""Antigravity conversation usage databases and their sibling JSONL transcripts."""

import json
import os
import sqlite3
from bisect import bisect_right
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from .. import db, privacy
from ..identity import SessionIdentity
from ..ingest import JsonlSource, fingerprint, insert_event, iso_ts, stored_path, text_hash
from . import antigravity_usage as usage
from .discovery import path_info, record_paths
from .t3 import t3_home

HARNESS = "antigravity"
APP_DIRS = ("antigravity", "antigravity-cli", "antigravity-ide", "antigravity-backup", "antigravity-acp")
# Known trajectory bookkeeping and tool-result types. They carry no independent
# response/call identity. New types still produce an unknown_record diagnostic.
UNINDEXED_STEPS = frozenset("""
    CHECKPOINT CONVERSATION_HISTORY SYSTEM_MESSAGE ERROR_MESSAGE GENERIC
    VIEW_FILE READ_FILE VIEW_FILE_OUTLINE VIEW_CODE_ITEM LIST_DIR LIST_DIRECTORY
    EDIT_FILE WRITE_FILE WRITE_TO_FILE REPLACE_FILE_CONTENT MULTI_REPLACE_FILE_CONTENT
    RUN_COMMAND CODE_ACTION GREP_SEARCH FIND_BY_NAME SEARCH_WEB INVOKE_SUBAGENT
""".split())
LOGS = (".system_generated", "logs")
TRANSCRIPTS = ("transcript_full.jsonl", "transcript.jsonl")
CAPABILITIES = [
    ("model_usage", True, "generation and step primary/retry usage merged by native response aliases"),
    ("tool_calls", True, "planner tool calls with names, safe targets and argument fingerprints"),
    ("instruction_identity", True, "direction blocks in input and version paths in file reads"),
    ("assistant_message", True, "planner text in the native transcript, retrieved by event show"),
    ("human_input", True, "explicit user input steps; prompt excerpts are withheld"),
    ("lifecycle_task", True, "turn starts at explicit user input; completion time is unknown"),
    ("tool_results", False, "no verified call-to-result identity"),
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
    if src.unchanged and src.recheck_unchanged():
        return False
    src.start_offset = 0  # Rebuild turn boundaries even when the file only grew.
    con.execute("DELETE FROM import_errors WHERE harness=? AND source_path=?", (HARNESS, path))
    turn = None
    identity = SessionIdentity()
    first_ts = last_ts = None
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
            turn = f"{key}:{step}"
            con.execute("INSERT INTO turns(turn_id,source_id,session_key,session_id,started_at)"
                        " VALUES(?,?,?,?,?) ON CONFLICT(turn_id) DO UPDATE SET"
                        " source_id=excluded.source_id,started_at=excluded.started_at",
                        (turn, src.source_id, key, sid, ts))
            if content:
                identity.observe_text(content)
                genuine = int(obj.get("source") == "USER_EXPLICIT")
                message_kind = "genuine" if genuine else "unknown"
                cur = con.execute("INSERT OR IGNORE INTO user_messages(native_id,source_id,session_key,"
                                  "turn_id,ordinal_num,ts,kind,text_hash,text_excerpt,is_genuine)"
                                  " VALUES(?,?,?,?,?,?,?,?,'',?)",
                                  (turn, src.source_id, key, turn, idx, ts, message_kind, text_hash(content), genuine))
                stats["user_messages_inserted"] += cur.rowcount
                if not cur.rowcount:
                    con.execute("UPDATE user_messages SET source_id=?,ts=?,text_hash=?,kind=?,is_genuine=?,text_excerpt='' "
                                "WHERE native_id=?", (src.source_id, ts, text_hash(content), message_kind, genuine, turn))
            items = [("lifecycle", step, {"name": "turn_started"})]
        else:
            items = []
            if content:
                items.append(("assistant_message", step, dict(name="assistant_message",
                              size_bytes=len(content.encode()), detail={"excerpt": privacy.assistant_excerpt(content)},
                              truncated="content" in (obj.get("truncated_fields") or []))))
            for slot, call in enumerate(calls):
                args = call.get("args")
                target = None
                if isinstance(args, dict):
                    if call["name"] in ("read_file", "view_file"):
                        target = args.get("AbsolutePath") or args.get("TargetFile")
                        if isinstance(target, str):
                            identity.observe_path(target)
                    elif call["name"] == "run_command":
                        target = args.get("CommandLine")
                items.append(("tool_call", f"{step}:call:{slot}", dict(name=call["name"], target=target,
                              fingerprint=fingerprint(json.dumps(args, sort_keys=True)) if args is not None else None)))
        for family, native_id, values in items:
            insert_event(con, stats, source_id=src.source_id, session_key=key,
                         family=family, native_id=native_id, ts=ts, ordinal=idx,
                         turn_id=turn, reconcile=True, **values)
            # A full transcript may appear after the compact copy was indexed.
            con.execute("UPDATE events SET source_id=? WHERE session_key=? AND family=? AND native_id=?"
                        " AND source_id!=?", (src.source_id, key, family, native_id, src.source_id))
    db.upsert_session(con, key, HARNESS, sid, src.source_id, started_at=first_ts, ended_at=last_ts, **identity.fields(con))
    src.finish(session_id=sid)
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


def _project(con, stats):
    """Reconcile compact observations, even when only one copy or transcript changed."""
    names = defaultdict(set)
    candidates = []
    for source_id, sid, encoded in con.execute(
            "SELECT s.id,s.session_id,d.evidence FROM antigravity_databases d JOIN sources s"
            " ON s.id=d.source_id ORDER BY s.path"):
        data = json.loads(encoded)
        for model_id, name in data["names"]:
            names[model_id].add(name)
        for row in data["usage"]:
            row.update(source_id=source_id, sid=sid, started=data["started"],
                       locator=f"{sid}:{row['table']}:{row['idx']}:{row['slot']}")
            candidates.append(row)
    turns = defaultdict(list)
    for sid, idx, turn in con.execute("SELECT t.session_id,e.ordinal_num,t.turn_id FROM turns t"
                                      " JOIN events e ON e.turn_id=t.turn_id AND e.family='lifecycle'"
                                      " AND e.name='turn_started' WHERE t.session_key LIKE 'antigravity:%'"
                                      " ORDER BY e.ordinal_num"):
        turns[sid].append((idx, turn))
    previous = {r[0] for r in con.execute("SELECT response_id FROM responses WHERE harness=?", (HARNESS,))}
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


def sync(con, root=None, full=False, source=None):
    stats = dict(harness=HARNESS, sources=0, unchanged=0, responses_inserted=0,
                 events_inserted=0, events_updated=0, user_messages_inserted=0, malformed=0, failed=[])
    try:
        paths = [source] if source else discover(root, strict=True)
    except OSError as exc:
        stats["failed"].append({"path": exc.filename, "error": str(exc)})
        return stats
    if not paths:
        return stats
    con.execute("CREATE TABLE IF NOT EXISTS antigravity_databases("
                "source_id INTEGER PRIMARY KEY REFERENCES sources(id), evidence TEXT NOT NULL)")
    if not con.in_transaction:
        con.execute("BEGIN")
    changed = False
    for path in dict.fromkeys(stored_path(con, HARNESS, os.path.realpath(p)) for p in paths):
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
            changed |= imported
            stats["unchanged"] += int(not imported)
            stats["sources"] += 1
        finally:
            con.execute("RELEASE antigravity_source")
    try:
        if changed:
            _project(con, stats)
        con.commit()
    except (sqlite3.Error, ValueError):
        con.rollback()
        raise
    return stats
