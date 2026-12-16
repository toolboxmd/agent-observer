"""Checkpoints for scheduled sync, held under the ledger writer lock."""

import hashlib
import json
import os

from . import __version__
from .adapters.discovery import path_info


def _stamp(path):
    info = path_info(path)
    if info is None:
        return None
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _fingerprint(paths, database=False):
    digest = hashlib.sha256()
    for path in sorted(paths):
        path = os.fspath(path)
        wal = _stamp(os.path.realpath(path) + '-wal') if database or path.endswith('.db') else None
        if wal and wal[2] <= 32:
            wal = None
        digest.update(repr((path, _stamp(path), wal)).encode('utf-8', 'surrogateescape'))
    return digest.hexdigest()


def database_stamp(path):
    return _fingerprint([path], True)


def inputs(registry, previous):
    """Fingerprint discovered inputs before importing. A racing append thus
    forces a retry on the next sync even if this sync didn't see its bytes.
    """
    from . import cue
    from .adapters import grok

    stamps, reports, unchanged_paths, discovered = {}, {}, {}, {}
    try:
        for name, adapter in registry.items():
            if name == 't3':
                stamps[name] = database_stamp(adapter.state_path(strict=True))
                stamps['cue'] = database_stamp(cue.source_path())
                continue
            if name in ('codex', 'grok'):
                paths, reports[name] = adapter._default_paths(strict=True)
            else:
                paths = adapter.discover(strict=True)
            if name == 'router':
                paths.extend(adapter.discover_rollouts(strict=True))
            if name in ('codex', 'claude', 'grok', 'antigravity'):
                # Keep only hashes in the checkpoint. Each Grok session has
                # two logs and two metadata files that can change separately.
                sorted_paths = sorted(paths)
                discovered[name] = sorted_paths
                old = set(previous.get(name, ()))
                stamps[name] = []
                unchanged_paths[name] = set()
                for path in sorted_paths:
                    files = [os.path.join(path, f) for f in grok.SESSION_RECORD_FILES] if name == 'grok' else [path]
                    stamp = _fingerprint(files)
                    stamps[name].append(stamp)
                    if stamp in old:
                        unchanged_paths[name].add(path)
            else:
                stamps[name] = _fingerprint(paths, name in ('opencode', 'router'))
    except OSError:
        # Discovery errors belong to the adapters. Never reuse partial results.
        return {}, {}, {}, {}
    return stamps, reports, unchanged_paths, discovered


def take(con):
    """Invalidate before any importer can commit a partial replacement."""
    row = con.execute("SELECT value FROM schema_meta WHERE key='sync_checkpoint'").fetchone()
    if row:
        con.execute("DELETE FROM schema_meta WHERE key='sync_checkpoint'")
        con.commit()
        previous = json.loads(row[0])
        if previous['version'] == __version__:
            return previous
    return {}


def unchanged(row):
    # Reuse mirror sizes and persistent gap counts, never paths or import deltas.
    name = row['harness']
    keep = {'sources', 'identity_conflicts'}
    if name == 't3':
        keep.update(('threads', 'turns_mapped', 'links', 'malformed', 'messages', 'spawns',
                     'v2_threads', 'v2_runs', 'prompt_origins', 'shared_sessions'))
    counts = {k: v if k in keep else 0 for k, v in row.items() if type(v) is int}
    return dict(counts, harness=name, unchanged=row['sources'], failed=[])


def save(con, stamps, results, cue, tags, mapped):
    state = dict(version=__version__, inputs=stamps, cue=cue, tags=tags, mapped=mapped,
                 mirrors={row['harness']: unchanged(row) for row in results})
    con.execute("INSERT INTO schema_meta VALUES('sync_checkpoint',?)", (json.dumps(state),))
