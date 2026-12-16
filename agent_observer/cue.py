"""Cue decisions and successful ContextMD reads, without serving or prompt text.

The source is a read-only snapshot. Local mirror tables are refreshed atomically
on import because pending reads and delivery outcomes can change in place.
Native events are linked, never duplicated into the events table.
"""
from __future__ import annotations

from bisect import bisect_left, bisect_right
from collections import Counter, defaultdict
from contextlib import closing
import hashlib
import json
import math
import os
from pathlib import Path
import re
import random
import sqlite3
import time

from . import privacy

WINDOW_SECONDS = 1800
SERVED = frozenset({'injected', 'truncated', 'unverified', 'awaiting_evidence'})
COMPARISON = 'first_above_threshold_per_session_entry_epoch'
INTERVAL_METHOD = 'session_cluster_bootstrap_percentile_95_2000'
FULL = frozenset({'read_tool', 'shell_full'})
KINDS = FULL | {'read_partial', 'shell_partial'}
IDENT = re.compile(r'^[A-Za-z0-9_.:/@+-]{1,512}$')
ENTRY_ID = re.compile(r'^[A-Za-z0-9][A-Za-z0-9_.-]{0,119}$')
REQUIRED = {
    'moments': {'id', 'received_at', 'harness', 'session', 'epoch', 'holdout',
                'kind', 'tool_use_id', 'owners_json', 'cue_status', 'delivery'},
    'candidates': {'id', 'moment_id', 'matcher', 'entry', 'version', 'score',
                   'outcome', 'stage', 'served_at'},
    'reads': {'harness', 'session', 'epoch', 'path', 'kind', 'moment_id',
              'read_at', 'pending_tool_use_id'},
    'deliveries': {'delivery', 'stage'},
}


def source_path(source=None):
    return Path(source or Path(os.environ.get('T3CODE_HOME', Path.home() / '.t3'))
                / 'userdata/contextmd.sqlite').expanduser().absolute()


def _open(source):
    con = sqlite3.connect(source_path(source).as_uri() + '?mode=ro', uri=True)
    con.row_factory = sqlite3.Row
    return con


def _schema(con):
    for table, required in REQUIRED.items():
        if not required <= {r[1] for r in con.execute(f'PRAGMA table_info({table})')}:
            return 'schema_drift'
    return None


def source_status(source=None):
    if not source_path(source).is_file():
        return 'missing_database'
    try:
        with closing(_open(source)) as con:
            gap = _schema(con)
            if gap:
                return gap
            return 'ok' if con.execute(
                "SELECT 1 FROM moments WHERE cue_status='ok' LIMIT 1").fetchone() else 'no_cue'
    except (sqlite3.Error, OSError):
        return 'unreadable_database'


def _ensure(con):
    # No global ledger migration or native parser changes are needed.
    con.execute('CREATE TABLE IF NOT EXISTS cue_import(status TEXT, imported_at REAL, watermark REAL)')
    con.execute('''CREATE TABLE IF NOT EXISTS cue_moments(
        id INTEGER PRIMARY KEY, at REAL, harness TEXT, session TEXT, epoch INTEGER,
        holdout INTEGER, kind TEXT, tool_use_id TEXT, cue_status TEXT)''')
    con.execute('''CREATE TABLE IF NOT EXISTS cue_candidates(
        id INTEGER PRIMARY KEY, moment_id INTEGER, entry TEXT, version TEXT,
        score REAL, outcome TEXT, stage TEXT, served_at REAL, delivery_stage TEXT,
        target TEXT, target_status TEXT)''')
    con.execute('''CREATE TABLE IF NOT EXISTS cue_below_threshold(
        harness TEXT NOT NULL, session TEXT NOT NULL, entry TEXT NOT NULL,
        target_id INTEGER NOT NULL, has_target INTEGER NOT NULL,
        target_status TEXT, count INTEGER NOT NULL,
        PRIMARY KEY(harness, session, entry, target_id)) WITHOUT ROWID''')
    con.execute('''CREATE TABLE IF NOT EXISTS cue_reads(
        harness TEXT, session TEXT, epoch INTEGER, path TEXT, kind TEXT,
        moment_id INTEGER, at REAL, native_event_id INTEGER,
        PRIMARY KEY(harness, session, epoch, path, kind, moment_id, at))''')
    if 'target_id' not in {r[1] for r in con.execute('PRAGMA table_info(cue_candidates)')}:
        con.execute('ALTER TABLE cue_candidates ADD COLUMN target_id INTEGER')
    con.execute('CREATE INDEX IF NOT EXISTS cue_target ON cue_candidates(target_id)')
    con.execute('CREATE INDEX IF NOT EXISTS cue_candidates_moment ON cue_candidates(moment_id)')
    con.execute('CREATE INDEX IF NOT EXISTS cue_below_target ON cue_below_threshold(target_id)')
    con.execute('CREATE INDEX IF NOT EXISTS cue_read_path ON cue_reads(harness, session, epoch, path, at)')


def compact_below_threshold(con) -> int:
    """Fold mirrored below_threshold candidate rows into cue_below_threshold.

    Idempotent: returns the number of cue_candidates rows removed.
    """
    if not con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cue_candidates'").fetchone():
        return 0
    _ensure(con)
    if not con.execute("SELECT 1 FROM cue_candidates WHERE outcome='below_threshold' LIMIT 1").fetchone():
        return 0
    con.execute('''INSERT INTO cue_below_threshold(
            harness, session, entry, target_id, has_target, target_status, count)
        SELECT m.harness, m.session, c.entry,
               CASE WHEN c.target_id IS NOT NULL THEN c.target_id
                    WHEN c.target IS NOT NULL AND c.target <> '' THEN -1
                    WHEN c.target_status = 'version_unavailable' THEN -2
                    WHEN c.target_status = 'no_target' THEN -3
                    WHEN c.target_status = 'ambiguous_target' THEN -4
                    ELSE -5 END AS tid,
               CASE WHEN c.target IS NOT NULL AND c.target <> '' THEN 1 ELSE 0 END,
               c.target_status,
               COUNT(*)
        FROM cue_candidates c
        JOIN cue_moments m ON m.id = c.moment_id
        WHERE c.outcome = 'below_threshold'
        GROUP BY m.harness, m.session, c.entry, tid
        ON CONFLICT(harness, session, entry, target_id) DO UPDATE SET
            has_target = excluded.has_target,
            target_status = excluded.target_status,
            count = cue_below_threshold.count + excluded.count''')
    cur = con.execute("DELETE FROM cue_candidates WHERE outcome='below_threshold'")
    return cur.rowcount


def _id(value):
    return value if isinstance(value, str) and IDENT.fullmatch(value) else None


def _path(value):
    if (not isinstance(value, str) or not value.startswith('/') or len(value) > 8192
            or any(ord(c) < 32 for c in value)):
        return None
    safe = privacy.filter_target(value)
    return safe if safe == value else None


def _number(value):
    # Integers are finite without a potentially overflowing float conversion.
    return type(value) is int or (type(value) is float and math.isfinite(value))


def _targets(roots):
    """Resolve only version-matching files, never infer an old target from a new file.

    Chromeria hashes the original bytes and resolves target relative to the
    entry file (or the home directory). Only scalar id/target header fields
    are needed; no body or arbitrary YAML data reaches the ledger.
    """
    found = {}
    for root in roots:
        try:
            paths = list(Path(root).glob('*.md'))
        except OSError:
            continue
        for file in paths:
            try:
                if file.name.lower() == 'readme.md':
                    continue
                raw = file.read_bytes()
                text = raw.decode('utf-8-sig').replace('\r\n', '\n')
                lines = text.splitlines()
                if not lines or lines[0].strip() != '---':
                    continue
                fields = {}
                for line in lines[1:]:
                    if line.strip() == '---':
                        break
                    key, sep, val = line.partition(':')
                    if sep and key in ('id', 'target'):
                        val = val.strip()
                        if val.startswith('"'):
                            val = json.loads(val)
                        elif val.startswith("'") and val.endswith("'"):
                            val = val[1:-1].replace("''", "'")
                        fields[key] = val
                entry = _id(fields.get('id', file.stem))
                if not entry:
                    continue
                target = fields.get('target')
                if isinstance(target, str) and target:
                    target = Path(target).expanduser()
                    target = str((file.parent / target).resolve())
                else:
                    target = None
                key = (entry, hashlib.sha256(raw).hexdigest()[:12])
                value = (_path(target), 'resolved' if _path(target) else 'no_target')
                if key in found and found[key] != value:
                    found[key] = (None, 'ambiguous_target')
                else:
                    found[key] = value
            except (OSError, ValueError, UnicodeError, RuntimeError):
                # Only candidates for this file remain unresolved, not its siblings.
                continue
    return found


def _target_signature(targets):
    return hashlib.sha256(repr(sorted((root, sorted(mapping.items()))
                                      for root, mapping in targets.items())).encode()).hexdigest()


def targets_current(con):
    row = con.execute("SELECT value FROM schema_meta WHERE key='cue_libraries'").fetchone()
    if not row:
        return False
    roots, signature = json.loads(row[0])
    return signature == _target_signature({root: _targets([root]) for root in roots})


def track_reads(con):
    """Only native sessions with changed read evidence need their Cue links revisited."""
    con.execute("CREATE TEMP TABLE IF NOT EXISTS cue_changed(session_key TEXT PRIMARY KEY)")
    for op, row in (('INSERT','new'), ('DELETE','old'), ('UPDATE','old'), ('UPDATE','new')):
        con.execute(f"""CREATE TEMP TRIGGER IF NOT EXISTS cue_{op}_{row} AFTER {op} ON main.events
            WHEN {row}.family IN ('read','skill_read')
            BEGIN INSERT INTO cue_changed VALUES({row}.session_key) ON CONFLICT DO NOTHING; END""")


def _changed(con):
    if con.execute("SELECT 1 FROM sqlite_temp_master WHERE name='cue_changed'").fetchone():
        return {r[0] for r in con.execute("SELECT session_key FROM cue_changed")}
    return None


def _native_reads(con, sessions=None):
    """Exact call id and path only; timestamp proximity is not identity."""
    found = defaultdict(set)
    sql = "SELECT id,session_key,native_id,target,detail_json FROM events"
    args = ()
    if sessions is None:
        sql += " WHERE family IN ('read','skill_read')"
    else:
        sql += " WHERE session_key IN (SELECT value FROM json_each(?)) AND family IN ('read','skill_read')"
        args = (json.dumps(list(sessions)),)
    for r in con.execute(sql, args):
        try:
            detail = json.loads(r['detail_json'] or '{}')
        except ValueError:
            continue
        path = detail.get('skill_path') if isinstance(detail, dict) else None
        path = path or r['target']
        if not _path(path):
            continue
        native = r['native_id']
        # Native adapters suffix a read's call id with :read or :<path>.
        for call in (native, native.removesuffix(':read'), native.removesuffix(':' + path)):
            found[(r['session_key'], call, path)].add(r['id'])
    return found


def relink_reads(con, matches=None):
    """Refresh native event links without copying unchanged Cue records."""
    sessions = _changed(con)
    if sessions == set():
        return
    if matches is None:
        matches = _native_reads(con, sessions)
    changed = []
    sql = ("SELECT r.rowid, r.harness, r.session, m.tool_use_id, r.path, r.native_event_id"
           " FROM cue_reads r JOIN cue_moments m ON m.id=r.moment_id")
    if sessions is None:
        rows = con.execute(sql)
    else:
        sql += " WHERE r.harness=? AND r.session=?"
        rows = (r for key in sessions if ':' in key for r in con.execute(sql, key.split(':', 1)))
    for row in rows:
        rid, harness, session, call, path, old = row
        evidence = matches.get((f"{harness}:{session}", call, path), set())
        event = next(iter(evidence)) if len(evidence) == 1 else None
        if old != event:
            changed.append((event, rid))
    con.executemany("UPDATE cue_reads SET native_event_id=? WHERE rowid=?", changed)


def _record_gap(con, status):
    con.execute("DELETE FROM schema_meta WHERE key='cue_tail'")
    con.execute('DELETE FROM cue_import')
    con.execute('INSERT INTO cue_import VALUES(?,?,NULL)', (status, time.time()))
    return {'status': status}


def _tail(con, native, incremental):
    """Cue v1 appends moments, candidates and reads. Revisit mutable
    deliveries, carries and unresolved reads even below the high-water marks.
    Other schemas and replaced databases take the snapshot path.
    """
    prior = con.execute("SELECT value FROM schema_meta WHERE key='cue_tail'").fetchone()
    con.execute("DELETE FROM schema_meta WHERE key='cue_tail'")
    if native.execute('PRAGMA user_version').fetchone()[0] != 1 or not all(
            column in {r[1] for r in native.execute(f'PRAGMA table_info({table})')}
            for table, column in [('deliveries', 'moment_id'), ('candidates', 'delivery')]):
        return None, None, 0
    last = native.execute("SELECT id,received_at FROM moments ORDER BY id DESC LIMIT 1").fetchone()
    if not last:
        return None, None, 0
    checkpoint = dict(last=list(last),
                      candidate=native.execute("SELECT coalesce(max(id),0) FROM candidates").fetchone()[0],
                      delivery=native.execute("SELECT coalesce(max(rowid),0) FROM deliveries").fetchone()[0])
    old = json.loads(prior[0]) if incremental and prior else None
    if old and ('targets' not in old or not native.execute("SELECT 1 FROM moments WHERE id=? AND received_at=?", old['last']).fetchone()
                or any(old[key] > checkpoint[key] for key in ('candidate', 'delivery'))):
        old = None
    delivery_start = old['delivery'] if old else 0
    open_ids = json.dumps(old['open'] if old else [])
    active = dict(native.execute("SELECT rowid,moment_id FROM deliveries"
                                 " WHERE (rowid>? OR rowid IN (SELECT value FROM json_each(?)))"
                                 " AND stage IN ('reserved','applying')", (delivery_start, open_ids)))
    checkpoint['open'] = list(active)
    checkpoint['pending'] = [mid for mid in active.values() if mid is not None]
    # Printed carries retain outcome='carried' on the original candidate.
    # Only waiting/reserved carries can still change its outcome.
    if native.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='carries'").fetchone():
        checkpoint['carry'] = native.execute("SELECT coalesce(max(id),0) FROM carries").fetchone()[0]
        waiting = dict(native.execute("SELECT id,candidate_id FROM carries WHERE state IN ('waiting','reserved')"
                                      " AND (id>? OR id IN (SELECT value FROM json_each(?)))",
                                      (old.get('carry', 0) if old else 0,
                                       json.dumps(old.get('waiting', []) if old else []))))
        checkpoint['waiting'] = list(waiting)
        checkpoint['pending'].extend(r[0] for r in native.execute(
            "SELECT moment_id FROM candidates WHERE id IN (SELECT value FROM json_each(?))",
            (json.dumps(list(waiting.values())),)))
    # Pending reads can disappear. A deleted last rowid may also be reused.
    floor = old['read'] if old else 0
    pending = native.execute("SELECT min(rowid) FROM reads WHERE rowid>? AND pending_tool_use_id IS NOT NULL",
                             (floor,)).fetchone()[0]
    checkpoint['read'] = pending - 1 if pending else native.execute(
        "SELECT coalesce(max(rowid),0) FROM reads").fetchone()[0]
    if not old:
        return checkpoint, None, 0
    checkpoint['counts'] = old.get('counts')
    checkpoint['targets'] = old['targets']
    dirty = set(old['pending'])
    dirty.update(r[0] for r in native.execute('SELECT id FROM moments WHERE id>?', (old['last'][0],)))
    dirty.update(r[0] for r in native.execute('SELECT moment_id FROM candidates WHERE id>?', (old['candidate'],)))
    dirty.update(r[0] for r in native.execute('SELECT moment_id FROM reads WHERE rowid>?', (floor,)))
    native.execute('CREATE TEMP TABLE dirty(id INTEGER PRIMARY KEY)')
    native.executemany('INSERT INTO dirty VALUES(?)', ((mid,) for mid in dirty))
    return checkpoint, floor, old['candidate']


def import_source(con, source=None, libraries=(), *, incremental=False):
    """Isolate Cue failure from other pending imports, placement and identity writes."""
    _ensure(con)
    con.execute('SAVEPOINT cue_attempt')
    try:
        return _import_snapshot(con, source, libraries, incremental)
    except Exception as exc:
        con.execute('ROLLBACK TO cue_attempt')
        # Exception messages can contain source data; retain only a safe gap category.
        return _record_gap(con, 'schema_drift' if isinstance(exc, TypeError)
                           else 'unreadable_database')
    except BaseException:
        con.execute('ROLLBACK TO cue_attempt')
        raise
    finally:
        con.execute('RELEASE cue_attempt')


def _import_snapshot(con, source, libraries, incremental=False):
    """Import one consistent source snapshot. A failed refresh preserves prior data."""
    status = source_status(source)
    if status != 'ok':
        return _record_gap(con, status)
    with closing(_open(source)) as native:
        native.execute('BEGIN')
        checkpoint, floor, old_candidate = _tail(con, native, incremental and not libraries)
        partial = floor is not None
        moments = native.execute('SELECT id,received_at,harness,session,epoch,holdout,kind,'
                                 'tool_use_id,owners_json,cue_status FROM moments'
                                 + (' WHERE id IN dirty' if partial else '')).fetchall()
        roots = set(libraries)
        if partial:
            roots.update(json.loads(con.execute("SELECT value FROM schema_meta WHERE key='cue_libraries'").fetchone()[0])[0])
        owner_sets = {}
        for m in moments:
            raw = m['owners_json'] or '{}'
            if raw in owner_sets:
                continue
            try:
                owners = json.loads(raw)
            except ValueError:
                owners = {}
            active = set(libraries)
            if isinstance(owners, dict):
                active.update(k for k in owners if _path(k))
            roots.update(active)
            owner_sets[raw] = tuple(sorted(active))
        targets_by_root = {root: _targets([root]) for root in roots}
        # One resolution per distinct owner set, entry and version. The
        # position in the checkpoint is the indexed id on historical rows.
        resolutions = checkpoint.setdefault('targets', []) if checkpoint else []
        target_ids = {}
        def resolve(group, entry, version):
            values = {targets_by_root[root][entry, version] for root in group
                      if (entry, version) in targets_by_root[root]}
            if len(values) > 1:
                return None, 'ambiguous_target'
            return next(iter(values), (None, 'version_unavailable'))

        for idx, (group, entry, version, target, status) in enumerate(resolutions):
            target_ids[tuple(group), entry, version] = idx
            current = resolve(group, entry, version)
            if current != (target, status):
                con.execute('UPDATE cue_candidates SET target=?,target_status=? WHERE target_id=?',
                            (*current, idx))
                con.execute('UPDATE cue_below_threshold SET has_target=?,target_status=? WHERE target_id=?',
                            (int(bool(current[0])), current[1], idx))
                resolutions[idx] = (group, entry, version, *current)
        groups = {m['id']: owner_sets[m['owners_json'] or '{}'] for m in moments}
        sessions = _changed(con) if partial else None
        if sessions is not None:
            sessions.update(f"{r[0]}:{r[1]}" for r in native.execute(
                "SELECT DISTINCT harness,session FROM reads WHERE rowid>? AND pending_tool_use_id IS NULL", (floor,)))
        matches = _native_reads(con, sessions)
        con.execute('SAVEPOINT cue_refresh')
        try:
            watermark = 0
            if partial:
                watermark = con.execute("SELECT watermark FROM cue_import").fetchone()[0]
                relink_reads(con, matches)
            else:
                for table in ('cue_candidates', 'cue_below_threshold', 'cue_reads', 'cue_moments'):
                    con.execute('DELETE FROM ' + table)
            con.execute('DELETE FROM cue_import')
            counts = checkpoint.get('counts') if partial else None
            ids = set()
            moment_meta = {}
            for m in moments:
                if not (_number(m['received_at']) and _id(m['harness']) and _id(m['session'])):
                    continue
                if counts and not con.execute("SELECT 1 FROM cue_moments WHERE id=?", (m['id'],)).fetchone():
                    counts['moments'] += 1
                ids.add(m['id'])
                moment_meta[m['id']] = (m['harness'], m['session'])
                con.execute('INSERT OR REPLACE INTO cue_moments VALUES(?,?,?,?,?,?,?,?,?)',
                            (m['id'],m['received_at'],m['harness'],m['session'],
                             m['epoch'] if type(m['epoch']) is int else None,
                             m['holdout'] if m['holdout'] in (0, 1) else None,
                             _id(m['kind']),_id(m['tool_use_id']),_id(m['cue_status'])))
            eligible = {m['id'] for m in moments if type(m['epoch']) is int and m['holdout'] in (0, 1)}
            columns = {r[1] for r in native.execute('PRAGMA table_info(candidates)')}
            delivery = 'COALESCE(c.delivery,m.delivery)' if 'delivery' in columns else 'm.delivery'
            below_counts = Counter()
            below_targets = {}
            for c in native.execute(f'''SELECT c.id,c.moment_id,c.entry,c.version,c.score,c.outcome,
                    c.stage,c.served_at,d.stage AS delivery_stage FROM candidates c
                    JOIN moments m ON m.id=c.moment_id
                    LEFT JOIN deliveries d ON d.delivery={delivery} WHERE c.matcher='intent' '''
                    + (' AND c.moment_id IN dirty' if partial else '')):
                if (c['moment_id'] not in ids or c['moment_id'] not in eligible or not isinstance(c['entry'], str)
                        or not ENTRY_ID.fullmatch(c['entry']) or not _id(c['version'])):
                    continue
                key = (groups[c['moment_id']], c['entry'], c['version'])
                if key not in target_ids:
                    target_ids[key] = len(resolutions)
                    resolutions.append((*key, *resolve(*key)))
                target_id = target_ids[key]
                target, target_status = resolutions[target_id][-2:]
                outcome = _id(c['outcome'])
                if outcome == 'below_threshold':
                    if partial and c['id'] <= old_candidate:
                        removed = con.execute("DELETE FROM cue_candidates WHERE id=?", (c['id'],)).rowcount
                        if not removed:
                            continue
                    else:
                        if counts:
                            counts['candidates'] += 1
                    m_harness, m_session = moment_meta[c['moment_id']]
                    bkey = (m_harness, m_session, c['entry'], target_id)
                    below_counts[bkey] += 1
                    below_targets[bkey] = (int(bool(target)), target_status)
                    continue
                if checkpoint and (c['stage'] in ('reserved', 'applying') or c['delivery_stage'] in ('reserved', 'applying')
                                   or outcome == 'awaiting_evidence'
                                   or (outcome == 'carried' and 'carry' not in checkpoint)):
                    checkpoint['pending'].append(c['moment_id'])
                if counts and not con.execute("SELECT 1 FROM cue_candidates WHERE id=?", (c['id'],)).fetchone():
                    counts['candidates'] += 1
                con.execute('INSERT OR REPLACE INTO cue_candidates VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                            (c['id'],c['moment_id'],c['entry'],c['version'],
                             c['score'] if _number(c['score']) else None,
                             outcome,_id(c['stage']),c['served_at'],
                             _id(c['delivery_stage']),target,target_status,target_id))
            if below_counts:
                con.executemany(
                    'INSERT INTO cue_below_threshold(harness,session,entry,target_id,has_target,target_status,count)'
                    ' VALUES(?,?,?,?,?,?,?)'
                    ' ON CONFLICT(harness,session,entry,target_id) DO UPDATE SET'
                    ' has_target=excluded.has_target, target_status=excluded.target_status,'
                    ' count=cue_below_threshold.count+excluded.count',
                    ((*bkey, *below_targets[bkey], cnt) for bkey, cnt in below_counts.items()))
            calls = {m['id']: m['tool_use_id'] for m in moments}
            for r in native.execute('SELECT harness,session,epoch,path,kind,moment_id,read_at'
                                     ' FROM reads WHERE pending_tool_use_id IS NULL'
                                     + (' AND rowid>?' if partial else ''), (floor,) if partial else ()):
                if (r['moment_id'] not in ids or not _path(r['path']) or r['kind'] not in KINDS
                        or not _number(r['read_at'])):
                    continue
                key = (f"{r['harness']}:{r['session']}", calls.get(r['moment_id']), r['path'])
                evidence = matches.get(key, set())
                event_id = next(iter(evidence)) if len(evidence) == 1 else None
                cur = con.execute('INSERT OR IGNORE INTO cue_reads VALUES(?,?,?,?,?,?,?,?)',
                            (*tuple(r), event_id))
                if counts:
                    counts['reads'] += cur.rowcount
            watermark = max(watermark, max((m['received_at'] for m in moments if _number(m['received_at'])), default=0))
            if not counts:
                counts = {t: con.execute('SELECT count(*) FROM cue_' + t).fetchone()[0]
                          for t in ('moments','candidates','reads')}
                counts['candidates'] += con.execute(
                    'SELECT COALESCE(SUM(count), 0) FROM cue_below_threshold').fetchone()[0]
            if checkpoint and not libraries:
                checkpoint['counts'] = counts
                con.execute("INSERT INTO schema_meta VALUES('cue_tail',?)", (json.dumps(checkpoint),))
            con.execute('INSERT INTO cue_import VALUES(?,?,?)', ('ok',time.time(),watermark))
            if not libraries:
                con.execute("INSERT OR REPLACE INTO schema_meta VALUES('cue_libraries',?)",
                            (json.dumps([sorted(roots), _target_signature(targets_by_root)]),))
            con.execute('RELEASE cue_refresh')
        except BaseException:
            con.execute('ROLLBACK TO cue_refresh')
            con.execute('RELEASE cue_refresh')
            raise
    return {'status': 'ok', **counts}


def health(con=None, source=None):
    status = source_status(source)
    if status != 'ok':
        return {'status': status}
    if con is None:
        return {'status': 'not_imported'}
    if not con.execute("SELECT 1 FROM sqlite_master WHERE name='cue_import'").fetchone():
        return {'status': 'not_imported'}
    row = con.execute('SELECT * FROM cue_import').fetchone()
    return dict(row) if row else {'status': 'not_imported'}


def _cluster_interval(sessions):
    """Resample whole harness sessions, keeping their entry/epoch opportunities together."""
    clusters = sorted(sessions.values())
    k = len(clusters)
    if k < 2:
        return None
    r0, n0 = clusters[0]
    if all(r * n0 == r0 * n for r, n in clusters):
        rate = r0 / n0
        return [rate, rate]
    rng = random.Random(0)
    choices = rng.choices
    max_r_sum = max(r for r, _ in clusters) * k
    shift = max(1, max_r_sum.bit_length())
    mask = (1 << shift) - 1
    packed = [(n << shift) | r for r, n in clusters]
    rates = []
    append = rates.append
    for _ in range(2000):
        total = sum(choices(packed, k=k))
        append((total & mask) / (total >> shift))
    rates.sort()
    return [rates[49], rates[1949]]


def _bucket():
    return {**{k: 0 for k in ARM_COUNTS if k != 'sessions'}, 'sessions': {}}


def _add(bucket, session, metrics):
    for k, value in metrics.items():
        bucket[k] += value
    cluster = bucket['sessions'].setdefault(session, [0, 0])
    cluster[0] += metrics['read']
    cluster[1] += 1


def _finish_buckets(container):
    for section in ('arms', 'repeats', 'excluded'):
        for bucket in container[section].values():
            bucket['interval95'] = _cluster_interval(bucket['sessions'])
            bucket['sessions'] = len(bucket['sessions'])
            bucket['read_rate'] = bucket['read'] / bucket['opportunities']


def _carry_prints(con):
    """Pair a unit's first carried judgment with its first eventual delivery.

    A queue row is not a delivery. Intermediate deduplication, expiration and
    further scoring rows do not replace the unit; the print may be much later.
    Other first outcomes and unavailable first targets still consume the slot.
    """
    first, pending, resolved, printed = set(), {}, {}, set()
    for c in con.execute('''SELECT c.*,m.harness,m.session,m.epoch,m.holdout
            FROM cue_candidates c JOIN cue_moments m ON m.id=c.moment_id
            WHERE c.score IS NOT NULL AND c.outcome NOT IN ('below_threshold','not_scored')
              AND typeof(m.epoch)='integer' AND m.holdout IN (0,1)
            ORDER BY m.at,m.id,c.id'''):
        unit = (c['harness'],c['session'],c['entry'],c['epoch'])
        if unit not in first:
            first.add(unit)
            if c['outcome'] == 'carried' and c['target'] and c['holdout'] == 0:
                pending[unit] = c['id']
        elif unit in pending and c['holdout'] == 0 and c['outcome'] in SERVED | {'hidden'}:
            resolved[pending.pop(unit)] = c
            printed.add(c['id'])
    return resolved, printed


def report(con, machine=None, check_source=True, source=None):
    from .fleet import machine_name
    state = health(con, source) if check_source else _stored_health(con)
    result = {'status': state['status'], 'import': state, 'window_seconds': WINDOW_SECONDS,
              'holdout_unit': 'session', 'comparison': COMPARISON, 'interval_method': INTERVAL_METHOD,
              'interpretation': 'Compare first above-threshold units per harness session, entry and context epoch. A first carried judgment uses its eventual print in that epoch; a carry never printed is excluded separately. Hidden and other undelivered first judgments are excluded; repeats are separate. Holdout withholds all Cue entries for a session. Read evidence proves neither following a procedure nor a per-procedure causal effect. Per-harness headlines expose arm mix differences; small holdout samples limit precision.',
              'window': 'After actual delivery (the print moment for a resolved carry), or the first judgment for holdout/excluded diagnostics, before every next user message (even with missing Cue metadata) or known context epoch change, capped at 30 minutes and the imported watermark. Earlier reads are separate; incomplete windows are pending.',
              'interval_note': '95% percentile intervals resample whole observed harness sessions 2000 times with a fixed seed. Fewer than two sessions gives no interval; small samples and all-equal outcomes can give unstable or degenerate intervals. These are descriptive, not causal.',
              'summary': {'arms': {}, 'repeats': {}, 'excluded': {}},
              'sessions_by_arm': {}, 'by_harness': {}, 'groups': [], 'gaps': {}}
    if state['status'] != 'ok':
        return result
    cue_statuses = dict(con.execute(
        "SELECT COALESCE(cue_status, 'unknown'), COUNT(*) FROM cue_moments GROUP BY 1"))
    reads = defaultdict(list)
    read_times = defaultdict(list)
    provenance = Counter()
    for harness, session, epoch, path, kind, at, native_event_id in con.execute(
            'SELECT harness, session, epoch, path, kind, at, native_event_id FROM cue_reads ORDER BY at'):
        rkey = (harness, session, epoch, path)
        reads[rkey].append((kind, native_event_id))
        read_times[rkey].append(at)
        provenance['native_and_contextmd' if native_event_id else 'contextmd_only'] += 1
    versions = {r[0]: r[1] or 'unknown' for r in con.execute('SELECT session_key,agentsmd_version FROM sessions')}
    machine_val = machine or machine_name()
    groups, seen = {}, set()
    carry_prints, printed = _carry_prints(con)
    coverage = defaultdict(set)
    gaps = Counter()
    # Source ordering, not import order or the first successful delivery, defines the judgment.
    candidates = con.execute(
        'SELECT c.id, c.moment_id, c.entry, c.score, c.outcome, c.target, c.target_status,'
        ' m.at, m.harness, m.session, m.epoch, m.holdout'
        ' FROM cue_candidates c JOIN cue_moments m ON m.id=c.moment_id'
        ' ORDER BY m.at, m.id, c.id').fetchall()
    active_sessions = set()
    moment_meta = {}
    for cid, mid, entry, score, outcome, target, target_status, m_at, m_harness, m_session, m_epoch, m_holdout in candidates:
        moment_meta[mid] = (m_at, m_harness, m_session, m_epoch, m_holdout)
        if score is not None and outcome not in ('below_threshold', 'not_scored') and type(m_epoch) is int and m_holdout in (0, 1):
            active_sessions.add((m_harness, m_session))
    boundaries = {}
    if active_sessions:
        by_session = defaultdict(list)
        for mid, at, harness, session, epoch, holdout, kind in con.execute(
                'SELECT id, at, harness, session, epoch, holdout, kind FROM cue_moments'):
            skey = (harness, session)
            if skey in active_sessions:
                by_session[skey].append((at, mid, epoch, holdout, kind))
        for key, ms in by_session.items():
            prior_epoch = None
            flags = {}
            ms.sort()
            for at, _mid, epoch, holdout, kind in ms:
                known_epoch = type(epoch) is int
                epoch_changed = known_epoch and prior_epoch is not None and epoch != prior_epoch
                if kind == 'user_message' or epoch_changed:
                    missing = not known_epoch or holdout not in (0, 1)
                    # If another valid boundary has this timestamp, missing metadata was not needed.
                    flags[at] = flags.get(at, True) and missing
                if known_epoch:
                    prior_epoch = epoch
            boundaries[key] = (sorted(flags), flags)
    watermark = state.get('watermark') or 0
    watermark_end = math.nextafter(watermark, math.inf)
    for cid, mid, entry, score, outcome, target, target_status, m_at, m_harness, m_session, m_epoch, m_holdout in candidates:
        above = (score is not None and outcome not in ('below_threshold', 'not_scored')
                 and type(m_epoch) is int and m_holdout in (0, 1))
        unit = (m_harness, m_session, entry, m_epoch)
        first = above and unit not in seen
        if above:
            seen.add(unit)
        if not target:
            gaps[target_status] += 1
            continue
        key = (entry, m_harness, machine_val,
               versions.get(f"{m_harness}:{m_session}", 'unknown'))
        g = groups.get(key)
        if g is None:
            g = {'entry': key[0], 'harness': key[1], 'machine': key[2],
                 'agentsmd_version': key[3], 'outcomes': Counter(),
                 'arms': {}, 'repeats': {}, 'excluded': {}}
            groups[key] = g
        g['outcomes'][outcome] += 1
        if not above:
            continue
        arm = 'holdout' if m_holdout == 1 else 'served'
        # An inconsistent holdout row cannot turn a serving-enabled session into holdout.
        if arm == 'served' and outcome == 'holdout':
            continue
        coverage[arm].add((m_harness, m_session))
        harness_summary = result['by_harness'].setdefault(m_harness,
            {'arms': {}, 'repeats': {}, 'excluded': {}, 'sessions_by_arm': {}})
        # The print belongs to its original first unit, not to a second opportunity.
        if cid in printed:
            continue
        resolved_print = carry_prints.get(cid)
        if resolved_print is not None:
            obs_target = resolved_print['target']
            obs_outcome = resolved_print['outcome']
            obs_mid = resolved_print['moment_id']
        else:
            obs_target = target
            obs_outcome = outcome
            obs_mid = mid
        if not obs_target:
            continue  # The print's source row records its target gap exactly once.
        if not first:
            section = 'repeats'
        elif arm == 'served' and obs_outcome not in SERVED:
            section = 'excluded'
            arm = ('hidden' if obs_outcome == 'hidden' else 'carry_unprinted'
                   if obs_outcome in ('carried', 'carry_expired') else 'not_served')
        elif arm == 'holdout' and outcome != 'holdout':
            section, arm = 'excluded', 'not_served'
        else:
            section = 'arms'
        o_at, o_harness, o_session, o_epoch, _o_holdout = moment_meta[obs_mid]
        session = (o_harness, o_session)
        bs, flags = boundaries[session]
        index = bisect_right(bs, o_at)
        boundary = bs[index] if index < len(bs) else math.inf
        cap = o_at + WINDOW_SECONDS
        end = min(cap, boundary)
        metrics = {k: 0 for k in ARM_COUNTS if k != 'sessions'}
        metrics['opportunities'] = 1
        metrics['carry_prints'] = int(resolved_print is not None)
        metrics['pending_window'] = int(end > watermark)
        metrics['boundary_without_cue_metadata'] = int(boundary <= cap and flags.get(boundary, False))
        end = min(end, watermark_end)
        rkey = (o_harness, o_session, o_epoch, obs_target)
        rs = reads.get(rkey)
        if rs:
            times = read_times[rkey]
            split = bisect_right(times, o_at)
            if split:
                metrics['already_read'] = 1
                metrics['already_full' if any(kind in FULL for kind, _ in rs[:split]) else 'already_partial'] = 1
            after = rs[split:bisect_left(times, end)]
            if after:
                metrics['read'] = 1
                metrics['full' if any(kind in FULL for kind, _ in after) else 'partial'] = 1
                metrics['native_matched_reads'] = sum(ev_id is not None for _, ev_id in after)
        for container in (g, result['summary'], harness_summary):
            _add(container[section].setdefault(arm, _bucket()), session, metrics)
    if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='cue_below_threshold'").fetchone():
        for b_harness, b_session, b_entry, has_target, b_status, b_count in con.execute(
                'SELECT harness, session, entry, has_target, target_status, count FROM cue_below_threshold'):
            if not has_target:
                gaps[b_status] += b_count
                continue
            key = (b_entry, b_harness, machine_val,
                   versions.get(f"{b_harness}:{b_session}", 'unknown'))
            g = groups.get(key)
            if g is None:
                g = {'entry': key[0], 'harness': key[1], 'machine': key[2],
                     'agentsmd_version': key[3], 'outcomes': Counter(),
                     'arms': {}, 'repeats': {}, 'excluded': {}}
                groups[key] = g
            g['outcomes']['below_threshold'] += b_count
    for g in groups.values():
        _finish_buckets(g)
        g['outcomes'] = dict(g['outcomes'])
    _finish_buckets(result['summary'])
    result['sessions_by_arm'] = {arm: len(sessions) for arm,sessions in coverage.items()}
    for harness,container in result['by_harness'].items():
        _finish_buckets(container)
        container['sessions_by_arm'] = {
            arm: sum(h == harness for h,s in sessions) for arm,sessions in coverage.items()
            if any(h == harness for h,s in sessions)}
    result.update(groups=sorted(groups.values(),key=lambda g:(g['entry'],g['harness'],g['agentsmd_version'])),
                  gaps=dict(gaps), read_sources=dict(provenance),
                  cue_statuses=cue_statuses)
    return result


def _stored_health(con):
    if not con.execute("SELECT 1 FROM sqlite_master WHERE name='cue_import'").fetchone():
        return {'status': 'not_imported'}
    r = con.execute('SELECT * FROM cue_import').fetchone()
    return dict(r) if r else {'status': 'not_imported'}


def render(result):
    lines = [f"Cue procedure reads: {result['status']}", result['interpretation'], result['window'], result['interval_note']]
    lines.append('Observed session assignment coverage: ' + json.dumps(result['sessions_by_arm'],sort_keys=True))
    def buckets(container, prefix=''):
        for section in ('arms', 'repeats', 'excluded'):
            for arm,a in container[section].items():
                interval = a['interval95']
                ci = (f"{interval[0]:.1%} to {interval[1]:.1%}" if interval is not None else 'unavailable (<2 sessions)')
                label = 'first judgments' if section == 'arms' else section
                lines.append(f"{prefix}{label} {arm}: {a['read']}/{a['opportunities']} ({a['read_rate']:.1%}) read, {a['sessions']} sessions, 95% interval {ci}; "
                             f"full {a['full']}, partial {a['partial']}, earlier {a['already_read']}, pending {a['pending_window']}, "
                             f"carry prints {a['carry_prints']}, boundaries needing missing metadata {a['boundary_without_cue_metadata']}")
    buckets(result['summary'])
    for harness,container in sorted(result['by_harness'].items()):
        lines.append(f"Harness {harness}; observed sessions: {json.dumps(container['sessions_by_arm'],sort_keys=True)}")
        buckets(container, '  ')
    for g in result['groups']:
        lines.append(f"{g['entry']} | {g['harness']} | {g['machine']} | AgentsMD {g['agentsmd_version']}")
        buckets(g, '  ')
    if result['gaps']:
        lines.append('Target gaps: ' + json.dumps(result['gaps'],sort_keys=True))
    return '\n'.join(lines)


EXPORT_FIELDS = frozenset({'status', 'window_seconds', 'holdout_unit', 'groups',
                           'gaps', 'read_sources', 'cue_statuses', 'summary', 'comparison', 'interval_method',
                           'sessions_by_arm', 'by_harness'})
ARM_COUNTS = frozenset({'opportunities', 'sessions', 'read', 'full', 'partial',
    'already_read', 'already_full', 'already_partial', 'pending_window', 'native_matched_reads', 'boundary_without_cue_metadata', 'carry_prints'})


def export(con, machine=None):
    """Optional aggregate extension; old ledgers retain their existing export shape."""
    if _stored_health(con)['status'] == 'not_imported':
        return None
    value = report(con, machine=machine, check_source=False)
    return {k: value.get(k, {}) for k in EXPORT_FIELDS}


def validate_export(value):
    """Fail closed at the fleet boundary: no paths, moments or free-text extras."""
    def require(ok):
        if not ok:
            raise ValueError('invalid Cue aggregate export')

    def counts(mapping, allowed=None):
        require(isinstance(mapping, dict))
        for k, v in mapping.items():
            require(isinstance(k, str) and re.fullmatch(r'[a-z_]{1,64}', k)
                    and (allowed is None or k in allowed)
                    and type(v) is int and 0 <= v <= 2**53)

    def validate_buckets(container):
        require(isinstance(container, dict))
        for section, allowed in (('arms', {'served','holdout'}), ('repeats', {'served','holdout'}),
                                 ('excluded', {'hidden','not_served','carry_unprinted'})):
            require(isinstance(container.get(section), dict) and set(container[section]) <= allowed)
            for arm in container[section].values():
                require(isinstance(arm, dict) and set(arm) == ARM_COUNTS | {'read_rate','interval95'})
                counts({k: arm[k] for k in ARM_COUNTS}, ARM_COUNTS)
                require(_number(arm['read_rate']) and 0 <= arm['read_rate'] <= 1)
                interval = arm['interval95']
                require(interval is None or (isinstance(interval, list) and len(interval) == 2
                        and all(_number(v) and 0 <= v <= 1 for v in interval) and interval[0] <= interval[1]))
                require(arm['read'] == arm['full'] + arm['partial'] <= arm['opportunities'])
                require(arm['already_read'] == arm['already_full'] + arm['already_partial'] <= arm['opportunities'])

    require(isinstance(value, dict) and set(value) == EXPORT_FIELDS)
    require(isinstance(value['status'], str) and value['status'] in {'ok','missing_database','schema_drift','no_cue',
                                'unreadable_database','not_imported'})
    require(value['window_seconds'] == WINDOW_SECONDS and value['holdout_unit'] == 'session')
    require(value['comparison'] == COMPARISON and value['interval_method'] == INTERVAL_METHOD)
    require(isinstance(value['summary'], dict) and set(value['summary']) == {'arms','repeats','excluded'})
    counts(value['sessions_by_arm'], {'served','holdout'})
    require(isinstance(value['by_harness'], dict)
            and set(value['by_harness']) <= {'codex','claude','grok','opencode'})
    for container in value['by_harness'].values():
        require(isinstance(container, dict) and set(container) == {'arms','repeats','excluded','sessions_by_arm'})
        counts(container['sessions_by_arm'], {'served','holdout'})
        validate_buckets(container)
    counts(value['gaps'], {'version_unavailable','no_target','ambiguous_target'})
    counts(value['read_sources'], {'native_and_contextmd','contextmd_only'})
    counts(value['cue_statuses'])
    require(isinstance(value['groups'], list))
    for g in value['groups']:
        require(isinstance(g, dict) and set(g) == {'entry','harness','machine',
                                                    'agentsmd_version','outcomes','arms','repeats','excluded'})
        require(isinstance(g['entry'], str) and ENTRY_ID.fullmatch(g['entry']))
        require(isinstance(g['harness'], str) and g['harness'] in {'codex','claude','grok','opencode'})
        require(isinstance(g['machine'], str) and re.fullmatch(r'[a-z0-9][a-z0-9-]{0,62}', g['machine']))
        require(isinstance(g['agentsmd_version'], str)
                and re.fullmatch(r'(?:[0-9]+\.[0-9]+\.[0-9]+|unknown)', g['agentsmd_version']))
        counts(g['outcomes'])
        validate_buckets(g)
    validate_buckets(value['summary'])
    return value
