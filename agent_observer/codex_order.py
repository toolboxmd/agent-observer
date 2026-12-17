"""Order for one requested set of Codex identities.

A source sequence is the first occurrence of each identity in that file.
Identities emitted from the same native record share a record position and
stay one group: insertion order inside that record is not a cause. A flat
order of the requested set is known when one source covers the set,
every other source's projection of the set agrees, and no requested
identity precedes a shared identity in only one source that holds it.
Anything else stays unknown. This does not build an order over the rest
of the session.
"""

from __future__ import annotations

import json

from .db import _has_table


def _build_sources(rows) -> list:
    sources = []
    current = None
    groups: list = []
    bucket: list = []
    position = None

    def flush_bucket() -> None:
        if bucket:
            groups.append(frozenset(bucket))
            bucket.clear()

    def flush_source() -> None:
        flush_bucket()
        if current is not None and groups:
            sources.append(list(groups))
            groups.clear()

    for source_id, row_kind, row_key, record_position in rows:
        if source_id != current:
            flush_source()
            current = source_id
            position = None
        if record_position != position:
            flush_bucket()
            position = record_position
        bucket.append((row_kind, row_key))
    flush_source()
    return sources


def _groups(con, session_key: str) -> list:
    # A read-only query must not backfill metadata on an older schema 3.
    if not _has_table(con, "codex_occurrences"):
        return []
    rows = con.execute(
        "SELECT source_id, row_kind, row_key, record_position"
        " FROM codex_occurrences WHERE session_key=?"
        " ORDER BY source_id, record_position",
        (session_key,)).fetchall()
    return _build_sources(rows)


def _pack_rows(rows):
    if not rows:
        return ("empty", None)
    first_source = rows[0][0]
    single = True
    for row in rows:
        if row[0] != first_source:
            single = False
            break
    if single:
        pos_map: dict = {}
        for _, row_kind, row_key, record_position in rows:
            ident = (row_kind, row_key)
            if ident not in pos_map:
                pos_map[ident] = record_position
        return ("single", pos_map)
    return ("multi", _build_sources(rows))


def preload(con, session_keys: list[str]) -> dict:
    """Batch-load Codex occurrence metadata for many sessions into a resolve() cache."""
    cache: dict = {}
    if not session_keys or not _has_table(con, "codex_occurrences"):
        for key in session_keys:
            cache[key] = ("empty", None)
        return cache
    for key in session_keys:
        cache[key] = ("empty", None)
    by_session: dict[str, list] = {}
    for row in con.execute(
        "SELECT session_key, source_id, row_kind, row_key, record_position"
        " FROM codex_occurrences"
        " WHERE session_key IN (SELECT value FROM json_each(?))"
        " ORDER BY session_key, source_id, record_position",
        (json.dumps(session_keys),)):
        by_session.setdefault(row[0], []).append((row[1], row[2], row[3], row[4]))
    for key, rows in by_session.items():
        cache[key] = _pack_rows(rows)
    return cache


def _prefix_conflict(sources, wanted) -> bool:
    """A requested identity sits before a shared identity in one source
    and does not sit before it in another source that also holds it.

    The projection drops groups outside the requested set, so that prefix
    would otherwise disappear. Absence is not precedence, and neither
    source becomes the clock.
    """
    if len(sources) < 2 or not wanted:
        return False
    wanted_bits = {item: 1 << index for index, item in enumerate(wanted)}
    first_prefix: dict = {}
    for groups in sources:
        prefix_mask = 0
        seen_in_source: set = set()
        for group in groups:
            for ident in group:
                if ident in seen_in_source:
                    continue
                seen_in_source.add(ident)
                prior = first_prefix.get(ident)
                if prior is None:
                    first_prefix[ident] = prefix_mask
                elif prior != prefix_mask:
                    return True
            for item in group:
                bit = wanted_bits.get(item)
                if bit:
                    prefix_mask |= bit
    return False


def resolve(con, session_key: str, wanted: set, *, groups_cache: dict | None = None):
    """(state, order, sequences) for `wanted`.

    state is absent when the session has no occurrences. order is the
    spanning source's groups, restricted to `wanted`, when that order is
    known. sequences are the same restriction per source that holds any of
    the set. Groups that share a record position are unordered inside.
    """
    if not wanted:
        return "absent", None, []
    entry = None
    if groups_cache is not None:
        entry = groups_cache.get(session_key)
        if entry is None:
            if not _has_table(con, "codex_occurrences"):
                entry = ("empty", None)
            else:
                rows = con.execute(
                    "SELECT source_id, row_kind, row_key, record_position"
                    " FROM codex_occurrences WHERE session_key=?"
                    " ORDER BY source_id, record_position",
                    (session_key,)).fetchall()
                entry = _pack_rows(rows)
            groups_cache[session_key] = entry
    else:
        if not _has_table(con, "codex_occurrences"):
            entry = ("empty", None)
        else:
            rows = con.execute(
                "SELECT source_id, row_kind, row_key, record_position"
                " FROM codex_occurrences WHERE session_key=?"
                " ORDER BY source_id, record_position",
                (session_key,)).fetchall()
            entry = _pack_rows(rows)
    kind, payload = entry
    if kind == "empty":
        return "absent", None, []
    wanted = set(wanted)
    if kind == "single":
        pos_map = payload
        by_pos: dict = {}
        for item in wanted:
            pos = pos_map.get(item)
            if pos is not None:
                by_pos.setdefault(pos, []).append(item)
        if not by_pos:
            return "absent", None, []
        projected = [frozenset(by_pos[pos]) for pos in sorted(by_pos)]
        covered_n = sum(len(group) for group in projected)
        if covered_n != len(wanted):
            return "partial", None, [projected]
        return "known", projected, [projected]
    sources = payload
    if not sources:
        return "absent", None, []
    projections = []
    for groups in sources:
        projected = []
        covered = set()
        for group in groups:
            hit = group & wanted
            if not hit:
                continue
            projected.append(hit)
            covered |= hit
        if projected:
            projections.append((covered, projected))
    if not projections:
        return "absent", None, []
    sequences = [projected for _, projected in projections]
    present: set = set()
    for covered, _projected in projections:
        present |= covered
    if present != wanted:
        return "partial", None, sequences
    spanning = [projected for covered, projected in projections
                if covered == wanted]
    if not spanning:
        return "partial", None, sequences
    span = spanning[0]
    for covered, projected in projections:
        filtered = []
        for group in span:
            hit = frozenset(ident for ident in group if ident in covered)
            if hit:
                filtered.append(hit)
        if projected != filtered:
            return "conflict", None, sequences
    if _prefix_conflict(sources, wanted):
        return "conflict", None, sequences
    return "known", span, sequences
