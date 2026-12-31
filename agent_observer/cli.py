from __future__ import annotations

import argparse
import hashlib
import json
import os
import sqlite3
import sys

from . import EVENT_CONTRACT_VERSION, SCHEMA_VERSION
from . import adapters as _adapters
from .adapters import bare as _bare
from . import analysis as _analysis
from . import outcome as _outcome
from . import db as _db
from . import health as _health
from . import identity as _identity
from . import interventions as _interventions
from . import placement, incremental
from . import report as _report


def _con(path: str):
    con = _db.connect(path)
    try:
        _db.init_db(con)
    except BaseException:
        con.close()
        raise
    return con


def _emit(payload, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True, default=str))
    else:
        print(_text(payload))


def _fmt_tokens(value, unknown: int = 0) -> str:
    """Human rendering of a counter that may be unknown.

    Fully unknown renders as unknown; a partial sum renders as an
    explicitly labeled lower bound, never as an exact figure.
    """
    if value is None:
        return "unknown"
    text = f"{int(value):,}"
    if unknown:
        return f">={text} (lower bound)"
    return text


def _bucket_unknown(bucket: dict, field: str = "total_tokens") -> int:
    return (bucket.get("unknown_counts") or {}).get(field, 0)


def _fmt_section_total(section: dict) -> str:
    """A task section total that stays honest when semantics are mixed.

    Sections over mixed counter semantics carry no top-level raw total;
    the text view names that instead of inventing a sum.
    """
    unmeasured = section.get("unmeasured_sessions") or []
    suffix = f"; {len(unmeasured)} unmeasured sessions" if unmeasured else ""
    if "total_tokens" in section:
        # A session-level lower bound (unmeasured sessions beside measured
        # responses) renders like a response-level one.
        lower = _bucket_unknown(section) or (
            1 if section.get("usage_status") == "lower_bound" else 0)
        return _fmt_tokens(section.get("total_tokens"), lower) + suffix
    if "by_semantics" in section:
        return "mixed semantics (see --json)" + suffix
    return "unknown" + suffix


def _fmt_session_total(session: dict) -> str:
    """One session row total that never mixes counter semantics.

    Sessions spanning more than one semantics expose no combined total;
    the text view names that instead of inventing a sum. Homogeneous
    sessions keep the historical total rendering.
    """
    if "total_tokens" in session:
        return _fmt_tokens(session.get("total_tokens"),
                            session.get("unknown_tokens") or 0)
    if "by_semantics" in session:
        return "mixed semantics (see --json)"
    return "unknown"


def _bare_lines(harness: str, roots: dict) -> list[str]:
    """One summary line for a harness's bare receipts, then one per gap."""
    if roots["state"] != "used":
        detail = {"unused": "no bare receipts"}.get(roots["state"], roots["state"])
        return [f"  bare roots: {detail} in {roots['state_db']}"]
    line = (f"  bare roots: {roots['roots']} read from"
            f" {roots['receipts']} receipts")
    if roots["gaps"]:
        line += f", {len(roots['gaps'])} gaps"
    return [line] + [f"  gap {harness} bare root {g['root'] or '-'}: {g['reason']}"
                     for g in roots["gaps"]]


def _text(payload) -> str:
    if isinstance(payload, dict) and payload.get("_view") == "sync":
        lines = []
        for h in payload["harnesses"]:
            line = (f"{h['harness']}: {h.get('sources', 0)} sources "
                    f"({h.get('unchanged', 0)} unchanged), "
                    f"{h.get('responses_inserted', 0)} new responses, "
                    f"{h.get('events_inserted', 0)} new events, "
                    f"{h.get('user_messages_inserted', 0)} new user messages, "
                    f"{h.get('malformed', 0)} malformed records kept in import_errors")
            if h.get("identity_conflicts"):
                line += (f", {h['identity_conflicts']} unresolved user message identity"
                         " conflicts kept in import_errors")
            if h.get("failed"):
                line += f", {len(h['failed'])} sources failed"
            if h.get("skipped"):
                line += f" (skipped: {h['skipped']})"
            lines.append(line)
            for item in h.get("failed") or []:
                lines.append(
                    f"  failed {h['harness']} {item['path']}: {item['error']}")
            if h.get("bare_roots"):
                lines += _bare_lines(h["harness"], h["bare_roots"])
        if "cue" in payload:
            lines.append(f"Cue evidence: {payload['cue']['status']}")
        if payload.get("agentsmd_versions") is not None:
            lines.append(f"agentsmd versions mapped: {payload['agentsmd_versions']}")
        return "\n".join(lines)
    if isinstance(payload, dict) and payload.get("_view") == "sessions":
        lines = []
        for r in payload["sessions"]:
            lines.append(
                f"{r['session_key']}  {r.get('project_dir') or '?'}  "
                f"agentsmd={r.get('agentsmd_version') or 'unknown'}  "
                f"responses={r.get('responses', 0)} "
                f"total={_fmt_session_total(r)} "
                f"sources={r.get('source_status') or 'unknown'}")
        return "\n".join(lines) or "no sessions"
    if isinstance(payload, dict) and payload.get("_view") == "task":
        r = payload
        lines = [
            f"task {r['task']['task_id']}: {r['task'].get('title') or ''}",
            f"  estimated cost: {(r.get('total_cost') or {}).get('text') or 'unknown'}"
            + (f" (includes work shared with {len(r['total_cost']['shared_with_tasks'])}"
               f" other task{'' if len(r['total_cost']['shared_with_tasks']) == 1 else 's'},"
               " counted whole; sums across tasks overlap)"
               if (r.get('total_cost') or {}).get('shared_responses') else ""),
            f"  attributed responses: {r['attributed']['responses']} "
            f"total={_fmt_section_total(r['attributed'])}",
            f"  shared joint responses: {r['shared_joint']['responses']} "
            f"total={_fmt_section_total(r['shared_joint'])}",
            f"  unassigned in scope: {r['unassigned_in_scope']['responses']} "
            f"total={_fmt_section_total(r['unassigned_in_scope'])}",
            f"  reconciles against scope: {r['reconciles']}",
            f"  sources: {(r.get('source_availability') or {}).get('status') or 'unknown'}"
            + (f" ({(r.get('source_availability') or {}).get('events', {}).get('ledger_only', 0)}"
               " ledger-only events)"
               if (r.get('source_availability') or {}).get('status') != 'available' else ''),
            f"  missing assignments: {r['missing_assignments'] or 'none'}",
            f"  unbound usage: {r.get('unbound_usage') or 'none'}",
            f"  conflicting: {r['conflicting_assignments'] or 'none'}",
            f"  crashes counted separately: {r['crashes_counted_separately']}",
            f"  acceptance: {r.get('acceptance_state') or 'unknown'} "
            f"(finished processes never imply acceptance)",
            f"  snapshot: {r.get('snapshot_id') or 'unknown'} "
            f"cutoff={r.get('source_cutoff')}",
            f"  task time: {r.get('time', {}).get('task_elapsed_s')} "
            f"({r.get('time', {}).get('task_elapsed_source')}); "
            f"session span {r.get('time', {}).get('session_span_s')} "
            f"({r.get('time', {}).get('session_span_label')})",
        ]
        if "observed" in r:
            from . import weekly
            lines.append("  " + weekly.line(r["observed"]))
        native = r.get("native_purpose") or {}
        if _outcome.purpose_evidence(native):
            lines.append(f"  native purpose: {len(native['runs'])} runs, "
                         f"{len(native['membership'])} joined responses")
            if native.get("coverage_gaps"):
                lines.append("  native coverage: " + _report.gap_text(native))
            if any((native.get("children_not_counted") or {}).values()):
                lines.append("  not counted: " + _report.not_counted_text(native["children_not_counted"]))
            for pr in native["deliveries"]:
                lines.append(f"  delivery PR: {pr['url']}")
        est = r.get("estimated_cost") or {}
        if est.get("schedule_source"):
            lines.append(
                f"  estimated cost partial: {est.get('estimated_cost_usd_partial')} "
                f"over {est.get('priced_responses')}/{est.get('responses')} priced; "
                f"total={est.get('estimated_cost_usd_total')}")
        else:
            lines.append("  estimated cost: unknown (no sourced schedule)")
        for model in r.get("models", []):
            buckets = ", ".join(f"{key}={model.get(key)}" for key in _report.BUCKETS)
            lines.append(f"  {model['harness']}/{model.get('model') or 'unknown'} "
                         f"effort={model.get('effort') or 'unknown'} "
                         f"[{model['semantics']}]: {buckets}")
        for phase in r.get("phases", []):
            lines.append(f"  phase {phase['phase']}: responses={phase['usage']['responses']} "
                         f"total={_fmt_section_total(phase['usage'])}; "
                         f"activity={phase['activity']}"
                         + (f" coverage={phase['activity_coverage']}"
                            if phase.get('activity_coverage') else ""))
            for model in phase['models']:
                g=model['generation']
                lines.append(f"    {model['harness']}/{model['model']}: "
                             f"reasoning={g['reasoning_tokens']}, other_output={g['other_output_tokens']}, "
                             f"reasoning_share={g['reasoning_share']}, unknown_splits={g['unknown_responses']}")
        for model in est.get("by_model", []):
            lines.append(f"  price {model.get('model') or 'unknown'} "
                         f"effort={model.get('effort') or 'unknown'}: "
                         f"known subtotal USD {model['estimated_cost_usd_partial']}; "
                         f"complete estimate={model['estimated_cost_usd']}; "
                         f"priced {model['priced_responses']}/{model['responses']}")
        return "\n".join(lines)
    if isinstance(payload, dict) and payload.get("_view") == "trace":
        lines = [f"events: {len(payload['events'])}",
                 f"joined call_ids: {len(payload['join']['joined_call_ids'])}",
                 f"unmatched results: {len(payload['join']['unmatched_results'])}",
                 f"unanswered calls: {len(payload['join']['unanswered_calls'])}"]
        if "native_response_count" in payload:
            lines.append(f"native responses joined to this outcome: {payload['native_response_count']}")
        if payload.get("truncated"):
            lines[0] = (f"events: {payload['returned']} of {payload['total']} "
                        f"(truncated). {payload['truncation_hint']}")
        for e in payload["events"][:50]:
            lines.append(
                f"  #{e.get('ordinal_num')} {e.get('family')} "
                f"{(e.get('name') or '')[:80]} [{e.get('status') or 'unknown'}]")
        if len(payload["events"]) > 50:
            lines.append(f"  ... ({len(payload['events']) - 50} more)")
        return "\n".join(lines)
    return json.dumps(payload, indent=2, sort_keys=True, default=str)


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="agent_observer",
                                 description="Observe agent work from native records.")
    ap.add_argument("--db", default=_db.default_path())
    # The global flag owns the default: every subparser-level --json uses
    # SUPPRESS so it never overrides a global --json with its own default.
    ap.add_argument("--json", action="store_true", dest="as_json")
    sub = ap.add_subparsers(dest="cmd", required=True)

    from . import weekly
    w = sub.add_parser("weekly", help="attribute Chromeria turns within a half-open time window")
    w.add_argument("--since", default="7d")
    w.add_argument("--until", help="exclusive ISO timestamp or epoch seconds")
    w.add_argument("--by", choices=weekly.BY, default="task")
    w.add_argument("--hosts", nargs="+", help="expected machine names")
    w.add_argument("--environment-id", help="local Chromeria environment ID (defaults to machine)")
    w.add_argument("--export", action="store_true", help="write a local transcript-free JSON summary")
    w.add_argument("--from-summary", action="append", default=[], metavar="PATH")
    w.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    s = sub.add_parser("sync", help="import native records from every harness")
    s.add_argument("--source", default=None,
                   help="import one file (requires --harness)")
    s.add_argument("--harness", action="append", default=None,
                   choices=list(_adapters.ORDER),
                   help="limit to these harnesses (repeatable)")
    s.add_argument("--root", default=None,
                   help="override the harness record location")
    s.add_argument("--full", action="store_true",
                   help="re-read sources from the start")
    s.add_argument("--agentsmd-repo", default=None,
                   help="AgentsMD repository for the version map")
    s.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    cue = sub.add_parser("cue", help="import Cue evidence or report procedure reads")
    cues = cue.add_subparsers(dest="op", required=True)
    ci = cues.add_parser("import", help="refresh Cue metadata and settled reads, source read-only")
    ci.add_argument("--source", default=None, help="ContextMD database")
    ci.add_argument("--library", action="append", default=[], help="additional Library directory")
    cr = cues.add_parser("report", help="aggregate target reads after Cue decisions")
    cr.add_argument("--source", default=None, help="ContextMD database for availability check")
    for cp in (ci, cr):
        cp.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    ss = sub.add_parser("sessions", help="list or show imported sessions")
    ssub = ss.add_subparsers(dest="op", required=True)
    sl = ssub.add_parser("list")
    sl.add_argument("--harness", default=None)
    sl.add_argument("--project", default=None)
    sl.add_argument("--since", default=None, help="ISO date or epoch seconds")
    sl.add_argument("--limit", type=int, default=50)
    sl.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    sw = ssub.add_parser("show")
    sw.add_argument("--session", required=True)
    sw.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    sa = ssub.add_parser(
        "availability",
        help="say which indexed events still have a native source")
    sa.add_argument("--session", default=None)
    sa.add_argument("--harness", default=None)
    sa.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    k = sub.add_parser("task", help="inspect tasks and usage")
    ksub = k.add_subparsers(dest="op", required=True)
    ksub.add_parser("list").add_argument("--json", action="store_true",
                                              dest="as_json",
                                              default=argparse.SUPPRESS)
    sh = ksub.add_parser("show")
    sh.add_argument("--task", required=True)
    sh.add_argument("--prices", default=None,
                    help="offline JSON price schedule for list-price estimates")
    sh.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    def _scope(parser):
        parser.add_argument("--since", default=None, help="ISO date or epoch seconds")
        parser.add_argument("--until", default=None, help="ISO date or epoch seconds")
        parser.add_argument("--project", default=None)
        parser.add_argument("--harness", default=None)
        parser.add_argument("--agentsmd-version", default=None)
        parser.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    dg = sub.add_parser("diagnose", help="report incidents, context growth and cache observations")
    dg.add_argument("--detector", action="append", default=None,
                    choices=list(_analysis.DETECTORS))
    dg.add_argument("--session", default=None)
    dg.add_argument("--limit", type=int, default=50, help="maximum number of incidents")
    _scope(dg)

    cp = sub.add_parser("compare", help="compare behavior across groups")
    cp.add_argument("--by", default="agentsmd",
                    choices=["agentsmd", "model", "harness", "project"])
    _scope(cp)

    pb = sub.add_parser("publish", help="render or post one summary comment on GitHub")
    target = pb.add_mutually_exclusive_group(required=True)
    target.add_argument("--task", default=None)
    target.add_argument("--session", action="append", default=None)
    pb.add_argument("--repo", default=None, help="owner/name")
    pb.add_argument("--pr", type=int, default=None)
    pb.add_argument("--commit", default=None)
    pb.add_argument("--prices", default=None,
                    help="offline JSON price schedule for list-price estimates")
    pb.add_argument("--dry-run", action="store_true", help="print the comment, post nothing")
    pb.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)

    hl = sub.add_parser("health", help="check session visibility and ledger freshness")
    hl.add_argument("--sync-interval-seconds", type=_nonnegative,
                    default=_health.DEFAULT_SYNC_INTERVAL_SECONDS,
                    help="maximum native-to-ledger lag in seconds (default: %(default)s)")
    hl.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)


    ev = sub.add_parser("event", help="show the full content behind ledger events")
    evsub = ev.add_subparsers(dest="op", required=True)
    es = evsub.add_parser("show", help="read tool input, result and assistant text from the native log")
    es.add_argument("ids", nargs="*", type=int, help="event ids (the id column of trace --json)")
    es.add_argument("--ids-from", default=None, metavar="FILE",
                    help="read event ids, one per line, from FILE or - for stdin")
    es.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    esr = evsub.add_parser("search", help="find events and user messages by words, read-only")
    esr.add_argument("words", nargs="+", help="every word must appear, case-insensitively")
    esr.add_argument("--since", default=None, help="ISO date or epoch seconds")
    esr.add_argument("--until", default=None, help="ISO date or epoch seconds")
    esr.add_argument("--harness", default=None)
    esr.add_argument("--project", default=None, help="project directory contains this")
    esr.add_argument("--limit", type=int, default=50)
    esr.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    def _intervention_scope(parser):
        parser.add_argument("--since", default=None, help="ISO date or epoch seconds")
        parser.add_argument("--until", default=None, help="ISO date or epoch seconds")
        parser.add_argument("--harness", default=None)
        parser.add_argument("--project", default=None)
        parser.add_argument("--attr", action="append", default=None,
                            metavar="NAME=VALUE",
                            help="only sessions with this attribute (repeatable)")
        parser.add_argument("--json", action="store_true", dest="as_json",
                            default=argparse.SUPPRESS)

    mo = sub.add_parser("interventions",
                        help="list interventions (user messages, interrupts, rejections) for a judge")
    _intervention_scope(mo)
    mo.add_argument("--created-by", dest="created_by",
                    action="append", default=None,
                    choices=list(_interventions.CREATED_BY) + ["all"],
                    help="who acted (repeatable; default user and agent)")
    mo.add_argument("--kind", action="append", default=None,
                    choices=list(_interventions.KINDS))
    mo.add_argument("--unjudged", default=None, metavar="BEHAVIOR",
                    help="only interventions without a verdict for BEHAVIOR")
    mo.add_argument("--judge", default=None,
                    help="with --unjudged: only verdicts by this judge count")
    mo.add_argument("--limit", type=int, default=None)
    mm = sub.add_parser("intervention",
                        help="read interventions in context from the native logs")
    mmsub = mm.add_subparsers(dest="op", required=True)
    ms = mmsub.add_parser("show", help="full text, agent activity before and after, nearby prompts")
    ms.add_argument("ids", nargs="*", help="intervention ids from interventions --json")
    ms.add_argument("--ids-from", default=None, metavar="FILE",
                    help="read intervention ids, one per line, from FILE or - for stdin")
    ms.add_argument("--turns-before", type=_nonnegative, default=_interventions.DEFAULT_TURNS_BEFORE,
                    help="whole turns before the intervention (0 = the intervention alone)")
    ms.add_argument("--turns-after", type=_nonnegative, default=_interventions.DEFAULT_TURNS_AFTER,
                    help="whole turns after the intervention, the first being its own")
    ms.add_argument("--items", type=_nonnegative, default=_interventions.DEFAULT_ITEMS,
                    help="at most this many agent messages and tool calls per turn")
    ms.add_argument("--chars", type=_nonnegative, default=_interventions.DEFAULT_CHARS,
                    help="cut each agent message, tool input and output to about this many characters")
    ms.add_argument("--text-chars", type=_nonnegative, default=_interventions.DEFAULT_TEXT_CHARS,
                    help="cut the person's own text (intervention, previous and next prompt) to about this many characters")
    ms.add_argument("--strip-boilerplate", action="store_true",
                    help="replace Chromeria and AgentsMD transport text in prompts with a marker")
    ms.add_argument("--compact", action="store_true",
                    help="one-line receipt per tool call; implies --strip-boilerplate")
    ms.add_argument("--group-by-session", action="store_true",
                    help="one timeline per session, with each shared turn once")
    ms.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    vd = sub.add_parser("verdict", help="store and list judge verdicts on interventions")
    vdsub = vd.add_subparsers(dest="op", required=True)
    va = vdsub.add_parser("add", help="store JSON-line verdicts; the batch is all or nothing")
    va.add_argument("--file", default="-", help="JSON lines file, or - for stdin")
    va.add_argument("--as-of", default=None, metavar="ISO_TIMESTAMP",
                    help="skip rows whose intervention (or alias) has a verdict recorded after ISO_TIMESTAMP")
    va.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    vl = vdsub.add_parser("list", help="list stored verdicts with their interventions")
    vl.add_argument("--behavior", required=True)
    vl.add_argument("--judge", default=None)
    vl.add_argument("--verdict", default=None, choices=["yes", "no", "unclear"])
    vl.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    vg = vdsub.add_parser("groups", help="list existing groups and their problem lines")
    vg.add_argument("--behavior", required=True)
    vg.add_argument("--judge", default=None)
    vg.add_argument("--created-by", dest="created_by",
                    action="append", default=None,
                    choices=list(_interventions.CREATED_BY) + ["all"],
                    help="who acted (repeatable; default user and agent)")
    vg.add_argument("--with-ids", action="store_true",
                    help="include every group's intervention ids")
    vg.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    rc = sub.add_parser("recurrence", help="report problems that come back, from judge verdicts")
    rc.add_argument("--behavior", required=True)
    rc.add_argument("--judge", default=None)
    rc.add_argument("--created-by", dest="created_by",
                    action="append", default=None,
                    choices=list(_interventions.CREATED_BY) + ["all"],
                    help="who acted (repeatable; default user and agent)")
    _intervention_scope(rc)
    tr = sub.add_parser("trace", help="inspect the execution timeline")
    tr.add_argument("--task", default=None)
    tr.add_argument("--turn", default=None)
    tr.add_argument("--session", default=None)
    tr.add_argument("--family", default=None)
    tr.add_argument("--limit", type=int, default=200)
    tr.add_argument("--capabilities", action="store_true")
    tr.add_argument("--json", action="store_true", dest="as_json", default=argparse.SUPPRESS)
    return ap


# Only these commands write the ledger; every other command opens it
# read-only, so lookups never take the write lock or create a ledger (#73).
def _writes(ns) -> bool:
    return ns.cmd == "sync" or (ns.cmd == "cue" and ns.op == "import") or (ns.cmd, getattr(ns, "op", None)) == (
        "verdict", "add")


def _run_command(con, ns) -> int:
    try:
        if ns.cmd == "weekly":
            from . import weekly
            import time
            try:
                end = _when(ns.until) if ns.until else time.time()
                if end is None:
                    raise ValueError("invalid --until")
                start = (end - int(ns.since[:-1]) * 86400 if ns.since.endswith("d")
                         else _when(ns.since))
                if start is None or start >= end or (ns.export and ns.from_summary):
                    raise ValueError("require --since before --until and export only local data")
                machine = _identity.machine_name()
                local = weekly.export(con, start, end, machine, ns.environment_id or machine)
                if ns.export:
                    print(json.dumps(local))
                    return 0
                docs = [local]
                for path in ns.from_summary:
                    with open(path) as src:
                        docs.append(json.load(src))
                hosts = [h for item in ns.hosts or [machine] for h in item.split(",")]
                result = weekly.combine(docs, ns.by, hosts)
                print(json.dumps(result, indent=2, sort_keys=True) if ns.as_json else weekly.render(result))
                return 0
            except (ValueError, KeyError, TypeError, OSError, OverflowError) as exc:
                print(f"Invalid weekly input: {exc}", file=sys.stderr)
                return 2
        if ns.cmd == "sync":
            return _sync(con, ns)

        if ns.cmd == "cue":
            from . import cue
            if ns.op == "import":
                result = cue.import_source(con, source=ns.source, libraries=ns.library)
                con.commit()
                _emit(result, ns.as_json)
            else:
                result = cue.report(con, source=ns.source)
                print(json.dumps(result, indent=2, sort_keys=True) if ns.as_json else cue.render(result))
            return 0 if result["status"] == "ok" else 4

        if ns.cmd == "sessions":
            return _sessions(con, ns)

        if ns.cmd in ("diagnose", "compare"):
            return _analyze(con, ns)

        if ns.cmd == "publish":
            return _publish(con, ns)

        if ns.cmd in ("interventions", "intervention", "verdict", "recurrence"):
            return _judge(con, ns)

        if ns.cmd == "task":
            if ns.op == "list":
                rows = [dict(r) for r in con.execute(
                    "SELECT * FROM tasks ORDER BY task_id")]
                if ns.as_json:
                    print(json.dumps({"tasks": rows}, indent=2,
                                     sort_keys=True, default=str))
                elif not rows:
                    print("no tasks")
                else:
                    for r in rows:
                        print(f"{r['task_id']}: {r.get('title') or ''}")
                return 0
            try:
                schedule = None
                if getattr(ns, "prices", None):
                    from . import pricing as _pricing
                    try:
                        schedule = _pricing.load_schedule(ns.prices)
                    except (OSError, ValueError) as exc:
                        print(f"invalid price schedule: {exc}", file=sys.stderr)
                        return 2
                rep = _report.task_report(con, ns.task, schedule=schedule)
            except KeyError as exc:
                print(exc.args[0], file=sys.stderr)
                return 2
            rep["_view"] = "task"
            _emit(rep, ns.as_json)
            # A known task with no sessions is usually unsynced work (#147).
            if not _report.task_sessions(con, ns.task):
                print(f"task {ns.task}: the ledger has no sessions for this"
                      f" task; {_report.STALE_LEDGER_HINT}", file=sys.stderr)
                return 2
            # Missing, conflicting or wholly unbound ownership is visible.
            if rep["missing_assignments"] or rep["conflicting_assignments"] \
                    or rep.get("unbound_usage"):
                return 3
            return 0

        if ns.cmd == "event" and ns.op == "search":
            return _event_search(con, ns)
        if ns.cmd == "event":
            return _event_show(con, ns)

        if ns.cmd == "trace":
            tl = _report.timeline(con, task_id=ns.task, turn_id=ns.turn,
                                 family=ns.family, limit=ns.limit,
                                 session_key=ns.session)
            tl["_view"] = "trace"
            _emit(tl, ns.as_json)
            return 0
    except sqlite3.OperationalError as exc:
        if ns.cmd not in ("task", "publish"):
            raise
        print(f"Cannot read ledger: {exc}. Run agent-observer sync with the current version first.", file=sys.stderr)
        return 2
    return 2


def main(argv=None) -> int:
    ap = build_parser()
    ns = ap.parse_args(argv)
    try:
        if ns.cmd == "health":
            code = _health_check(ns)
        elif ns.cmd == "trace" and ns.capabilities:
            code = _capabilities(ns)
        else:
            read_only = not _writes(ns)
            lock_fd = None
            con = None
            try:
                if not read_only:
                    # Before open and migration, so a second writer cannot migrate
                    # or write the same ledger. Released on every exit, including
                    # an open or migration failure. Read-only commands skip this.
                    try:
                        lock_fd = _db.acquire_writer_lock(ns.db)
                    except _db.LedgerBusy as exc:
                        print(str(exc), file=sys.stderr)
                        return 2
                try:
                    con = _db.connect_read_only(ns.db) if read_only else _con(ns.db)
                except (RuntimeError, sqlite3.Error) as exc:
                    print(str(exc), file=sys.stderr)
                    if read_only:
                        print("Reports and lookups require an existing ledger; run agent-observer sync first.", file=sys.stderr)
                        if os.path.exists(ns.db):
                            print("If a read-only sandbox prevents access, consume a coordinator-exported task JSON instead.", file=sys.stderr)
                    return 2
                if not read_only and ns.cmd != "sync":
                    incremental.take(con)
                code = _run_command(con, ns)
            finally:
                try:
                    if con is not None:
                        con.close()
                finally:
                    if lock_fd is not None:
                        _db.release_writer_lock(lock_fd)
        sys.stdout.flush()
        return code
    except BrokenPipeError:
        try:
            devnull = os.open(os.devnull, os.O_WRONLY)
            try:
                os.dup2(devnull, sys.stdout.fileno())
            finally:
                os.close(devnull)
        except (OSError, AttributeError, ValueError):
            pass
        return 0


def _health_check(ns) -> int:
    con = None
    ledger_error = None
    try:
        os.stat(ns.db)
        con = _db.connect_read_only(ns.db)
    except FileNotFoundError:
        pass
    except (OSError, RuntimeError, sqlite3.Error) as exc:
        ledger_error = _health.error_reason(exc)
    try:
        result = _health.check(con=con, ledger_error=ledger_error,
                               sync_interval_seconds=ns.sync_interval_seconds)
    finally:
        if con is not None:
            con.close()
    if ns.as_json:
        _emit(result, True)
    else:
        print(f"checked {result['checked']['claude_sessions']} Claude sessions and "
              f"{result['checked']['processes']} agent processes: "
              f"{len(result['findings'])} invisible")
        for f in result["findings"]:
            print(f"- {f['host']} pid {f['pid']} in {f['cwd']}: {f['problem']}. Fix: {f['fix']}")
        for gap in result["unavailable"]:
            subject = f"{gap['host']} pid {gap['pid']}: " if "pid" in gap else ""
            print(f"- {subject}{gap['check']} unavailable: {gap['reason']}")
        print(f"Cue evidence: {result['cue']['status']}")
        conflicts = result.get("identity_conflicts")
        if conflicts is None:
            print("ledger not read: identity conflicts unknown")
        else:
            print(f"{len(conflicts)} unresolved user message identity conflicts")
            for c in conflicts:
                print(f"- {c['harness']} {c['source_path']} record {c['ordinal_num']}:"
                      " legacy and current rows both kept")
        for harness, roots in result["bare_roots"].items():
            for line in _bare_lines(harness, roots):
                print(f"- {harness} {line.strip()}")
        print(f"Ledger freshness (sync interval: {result['sync_interval_seconds']} seconds)")
        for harness, row in result["ledger_freshness"].items():
            native = _health.format_timestamp(row["newest_native_at"])
            imported = _health.format_timestamp(row["newest_import_at"])
            status = row["status"].replace("_", " ")
            gap = f", {row['newer_sources']} newer sources" if row["newer_sources"] is not None else ""
            if row["lag_seconds"] is not None:
                gap += f", lag {row['lag_seconds']:.0f} seconds"
            print(f"- {harness}: {status}, newest native {native}, newest import {imported}{gap}")
    stale = any(row["status"] in {"stale", "never_synced"}
                for row in result["ledger_freshness"].values())
    cue_failed = result["cue"]["status"] in {"schema_drift", "unreadable_database"}
    return 4 if stale or result["findings"] or result["unavailable"] or cue_failed else 0


def _capabilities(ns) -> int:
    caps = {"capabilities": _report.capabilities(),
            "contract": {"event": EVENT_CONTRACT_VERSION}}
    if ns.as_json:
        print(json.dumps(caps, indent=2, sort_keys=True))
    else:
        for c in caps["capabilities"]:
            mark = "yes" if c["supported"] else "no "
            print(f"{mark} {c['family']}: {c['detail']}")
    return 0


def _event_search(con, ns) -> int:
    from . import search as _search
    try:
        result = _search.search(
            con, ns.words, since=_when(ns.since), until=_when(ns.until),
            harness=ns.harness, project=ns.project, limit=ns.limit,
            machine=_identity.machine_name())
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    if ns.as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(_search.render(result))
    return 0


def _event_show(con, ns) -> int:
    from . import lookup as _lookup
    ids = list(ns.ids)
    if ns.ids_from:
        try:
            stream = sys.stdin if ns.ids_from == "-" else open(ns.ids_from, encoding="utf-8")
        except OSError as exc:
            print(f"cannot read event ids: {exc}", file=sys.stderr)
            return 2
        try:
            for line in stream:
                line = line.strip()
                if not line:
                    continue
                try:
                    ids.append(int(line))
                except ValueError:
                    print(f"not an event id: {line}", file=sys.stderr)
                    return 2
        finally:
            if stream is not sys.stdin:
                stream.close()
    if not ids:
        print("give event ids or --ids-from", file=sys.stderr)
        return 2
    items = _lookup.show(con, ids)
    if ns.as_json:
        print(json.dumps(items, indent=2, ensure_ascii=False, default=str))
    else:
        print(_lookup.render(items))
    # Any event without content is visible in the exit status.
    return 0 if all(i["status"] == "ok" for i in items) else 3


def _sync(con, ns) -> int:
    registry = _adapters.available()
    wanted = ns.harness or [h for h in _adapters.ORDER if h in registry]
    if ns.source and (not ns.harness or len(ns.harness) != 1):
        # A single file names its harness; default to Codex for rollouts.
        wanted = ns.harness or ["codex"]
    if ns.source and not os.path.exists(ns.source):
        print(f"source not found: {ns.source}", file=sys.stderr)
        return 2
    # The release map comes first so adapters can match embedded
    # instruction text at import time and keep only the hash.
    scheduled = not (ns.harness or ns.source or ns.root or ns.full)
    scan_started = _db.now()
    previous = incremental.take(con)
    if scheduled and "t3" in wanted:
        from . import cue
        cue.track_reads(con)
    mapped = tags = None
    repo = ns.agentsmd_repo or _identity.default_agentsmd_repo()
    if repo and os.path.isdir(repo):
        refs = _identity.release_tags(repo)
        tags = hashlib.sha256(refs.encode()).hexdigest()
        if scheduled and tags == previous.get("tags"):
            mapped = previous["mapped"]
        else:
            mapped = _identity.store_version_map(con, _identity.build_version_map(repo, refs))
    results = []
    with _bare.one_read():
        old = previous.get("inputs", {})
        stamps, reports, quiet, discovered = incremental.inputs(registry, old) if scheduled else ({}, {}, {}, {})
        same = {key for key, stamp in stamps.items() if old.get(key) == stamp}
        native_unchanged = bool(stamps) and (set(stamps) | set(old)) - {"t3", "cue"} <= same
        for name in wanted:
            module = registry.get(name)
            if module is None:
                results.append({"harness": name, "skipped": "adapter not built"})
                continue
            if name in same:
                row = previous["mirrors"][name]
                if name in reports:
                    row["bare_roots"] = reports[name]
                results.append(row)
                continue
            reuse = {}
            if quiet.get(name):
                reuse["unchanged_paths"] = quiet[name]
            if name in discovered:
                reuse["discovered_paths"] = discovered[name]
                if name in reports:
                    reuse["bare_report"] = reports[name]
            results.append(module.sync(con, root=ns.root, full=ns.full, source=ns.source, **reuse))
            if name != "t3" and results[-1].get("sources") != results[-1].get("unchanged"):
                native_unchanged = False
    if "t3" in wanted and len(wanted) > 1 and "t3" in registry and not native_unchanged:
        # T3 attribution reads first so transcript imports classify
        # prompts as they land, but sessions imported later in this same
        # run did not exist for that first pass. One idempotent refresh
        # closes the loop so a single sync converges; its counters fold
        # into the first T3 row.
        # Only the ledger side of the joins changed, so a mirror taken by
        # this run is not taken again.
        mirrored = all(not (r.get("failed") or r.get("skipped"))
                       for r in results if r.get("harness") == "t3")
        refresh = registry["t3"].sync(con, root=ns.root, full=ns.full,
                                      source=ns.source, rebind_only=mirrored)
        merged = False
        for row in results:
            if row.get("harness") != "t3" or merged:
                continue
            merged = True
            for key, value in refresh.items():
                if key == "failed":
                    row["failed"] = list(row.get("failed") or []) + value
                elif key in ("sources", "unchanged", "threads",
                             "turns_mapped", "links", "malformed",
                             "v2_threads", "v2_runs", "prompt_origins"):
                    # Mirror sizes, not deltas: the refresh re-reads the
                    # same state, so the larger reading wins.
                    row[key] = max(row.get(key) or 0, value or 0) \
                        if isinstance(value, int) else value
                elif isinstance(value, int):
                    row[key] = (row.get(key) or 0) + value
                elif key not in row:
                    row[key] = value
    # Native imports capture checkout diagnostics independently of T3 links.
    # Count shared sessions after the T3 refresh.
    if "t3" in wanted and not (native_unchanged and "t3" in same):
        for row in results:
            if row.get("harness") == "t3" and "skipped" not in row:
                row["shared_sessions"] = placement.record_shared_checkouts(con)
                break
    cue_result = None
    if not ns.source and "t3" in wanted:
        from . import cue
        cue_source = os.path.join(ns.root, "userdata", "contextmd.sqlite") if ns.root else None
        if "cue" in same and previous["cue"]["status"] == "ok" and cue.targets_current(con):
            if not native_unchanged:
                cue.relink_reads(con)
            cue_result = previous["cue"]
        else:
            cue_result = cue.import_source(con, source=cue_source, incremental=bool(scheduled and previous))
    if not native_unchanged or tags != previous.get("tags"):
        _identity.refresh_session_versions(con)
    # A successful scan can leave all per-source import timestamps unchanged.
    if not ns.source and not ns.root:
        con.executemany("INSERT OR REPLACE INTO schema_meta VALUES(?,?)",
                        [("last_sync_at:" + row["harness"], scan_started) for row in results
                         if not row.get("failed") and not row.get("skipped")])
    if stamps and not any(r.get("failed") or r.get("skipped") for r in results) and (
            not cue_result or cue_result["status"] in ("ok", "missing_database", "no_cue")):
        if "t3" in wanted:
            con.execute("DELETE FROM cue_changed")
        incremental.save(con, stamps, results, cue_result, tags, mapped)
    con.commit()
    payload = {"_view": "sync", "harnesses": results,
               "agentsmd_versions": mapped,
               "contract": {"schema": SCHEMA_VERSION,
                            "event": EVENT_CONTRACT_VERSION}}
    if cue_result is not None:
        payload["cue"] = cue_result
    _emit(payload, ns.as_json)
    return 1 if (any(r.get("failed") for r in results) or
                 cue_result and cue_result["status"] in {"schema_drift", "unreadable_database"}) else 0


def _when(value):
    if value is None:
        return None
    from .ingest import iso_ts
    return float(value) if str(value).replace(".", "").isdigit() else iso_ts(value)


def _nonnegative(value: str) -> int:
    number = int(value)
    if number < 0:
        raise argparse.ArgumentTypeError("must be 0 or more")
    return number


def _json_lines(path: str) -> list:
    """Records from a JSON lines file or stdin; a bad line stays a
    non-object so validation names its line number."""
    fh = sys.stdin if path == "-" else open(path, encoding="utf-8")
    try:
        records = []
        for raw in fh:
            if not raw.strip():
                continue
            try:
                records.append(json.loads(raw))
            except ValueError:
                records.append(None)
        return records
    finally:
        if fh is not sys.stdin:
            fh.close()


def _attrs(values) -> dict:
    out = {}
    for value in values or []:
        name, sep, val = value.partition("=")
        if not sep or not name:
            raise ValueError(f"--attr needs NAME=VALUE, got {value!r}")
        out[name] = val
    return out


def _judge(con, ns) -> int:
    from . import verdicts as _verdicts
    as_json = getattr(ns, "as_json", False)
    try:
        chosen = getattr(ns, "created_by", None) or []
        created_by = None if "all" in chosen \
            else tuple(chosen or _interventions.COUNTED)
        if ns.cmd == "interventions":
            if ns.judge and not ns.unjudged:
                raise ValueError("--judge needs --unjudged BEHAVIOR")
            payload = _interventions.select(
                con, since=_when(ns.since), until=_when(ns.until),
                harness=ns.harness, project=ns.project, created_by=created_by,
                kinds=ns.kind, unjudged=ns.unjudged, attrs=_attrs(ns.attr),
                limit=ns.limit, judge=ns.judge)
            if as_json:
                _emit(payload, True)
            else:
                counts = payload["counts"]
                print(f"{counts['selected']} interventions; in scope by created_by: "
                      + ", ".join(f"{k} {v}" for k, v in counts["by_created_by"].items())
                      + "; policy denials: "
                      + ", ".join(f"{k} {v}" for k, v in payload["policy_denials"].items()))
                for m in payload["interventions"]:
                    print(f"{m['id']}  {m['kind']} {m['created_by']} {m['at']} {m['project'] or ''}"
                          f" opening={json.dumps(m['opening'])}"
                          + (f" actor_reason={m['actor_reason']}" if m.get('actor_reason') else ''))
            return 0
        if ns.cmd == "intervention":
            ids = list(ns.ids)
            if ns.ids_from:
                fh = sys.stdin if ns.ids_from == "-" else open(ns.ids_from, encoding="utf-8")
                ids += [line.strip() for line in fh if line.strip()]
            if not ids:
                print("no intervention ids given", file=sys.stderr)
                return 2
            read = _interventions.show_sessions if ns.group_by_session else _interventions.show
            items = read(con, ids, turns_before=ns.turns_before,
                         turns_after=ns.turns_after, items=ns.items,
                         chars=ns.chars, text_chars=ns.text_chars,
                         strip_boilerplate=ns.strip_boilerplate, compact=ns.compact)
            if ns.group_by_session:
                if as_json:
                    _emit(items, True)
                else:
                    print(_interventions.render_sessions(items))
                items = items["unresolved"] + [
                    i for s in items["sessions"] for i in s["interventions"]]
            elif as_json:
                _emit({"interventions": items}, True)
            else:
                print(_interventions.render(items))
            return 3 if any(i["status"] != "ok" for i in items) else 0
        if ns.cmd == "verdict" and ns.op == "add":
            result = _verdicts.add(con, _json_lines(ns.file), as_of=ns.as_of)
            if as_json:
                _emit(result, True)
            else:
                msg = f"stored {result['stored']}, updated {result['updated']}"
                if "skipped_stale" in result:
                    msg += f", skipped_stale {result['skipped_stale']}"
                print(msg)
            return 0
        if ns.cmd == "verdict" and ns.op == "list":
            listed = _verdicts.listing(con, ns.behavior, judge=ns.judge,
                                       verdict=ns.verdict)
            if as_json:
                _emit({"verdicts": listed}, True)
            else:
                for v in listed:
                    print(f"{v['intervention']}  {v['verdict']} {v['group'] or '-'}"
                          f" {v['problem'] or ''}"
                          + (f" canonical={v['canonical_intervention']}"
                             if v['canonical_intervention'] not in (None, v['intervention']) else '')
                          + (f" canonical_verdict={v['canonical_verdict']}"
                             if v['canonical_verdict'] not in (None, v['verdict']) else ''))
            return 0
        if ns.cmd == "verdict":
            groups = _verdicts.groups(con, ns.behavior, judge=ns.judge,
                                      created_by=created_by, with_ids=ns.with_ids)
            if as_json:
                _emit({"groups": groups}, True)
            else:
                for g in groups:
                    print(f"{g['group']} ({g['judge']}, {g['occurrences']}x): {g['problem']}")
                    for identity in g.get("interventions", []):
                        print(f"  {identity}")
            return 0
        if ns.cmd == "recurrence":
            report = _verdicts.recurrence(
                con, ns.behavior, judge=ns.judge, since=_when(ns.since),
                until=_when(ns.until), harness=ns.harness, project=ns.project,
                attrs=_attrs(ns.attr), created_by=created_by)
            _emit(report, True) if as_json else print(_verdicts.render(report))
            return 0
    except _verdicts.VerdictError as exc:
        if as_json:
            _emit({"error": str(exc), "errors": exc.errors}, True)
        else:
            print(str(exc), file=sys.stderr)
            for e in exc.errors:
                print(f"line {e['line']}: {e['error']}", file=sys.stderr)
        return 2
    except (OSError, ValueError) as exc:
        print(str(exc), file=sys.stderr)
        return 2


def _analyze(con, ns) -> int:
    filters = {"since": _when(ns.since), "until": _when(ns.until),
               "project": ns.project, "harness": ns.harness,
               "agentsmd_version": ns.agentsmd_version}
    if ns.cmd == "diagnose":
        payload = _analysis.diagnose(con, detectors=ns.detector, limit=ns.limit,
                                     session=ns.session, **filters)
        if ns.as_json:
            _emit(payload, True)
            return 0
        print(f"{payload['sessions']} sessions; incidents: "
              + (", ".join(f"{k} {v}" for k, v in sorted(payload["counts"].items())) or "none"))
        for i in payload["incidents"]:
            mark = " (heuristic)" if i["heuristic"] else ""
            print(f"- {i['detector']}{mark} {i['session']} "
                  f"[{os.path.basename(i['project'] or '?')}] {i['summary']}")
        print(payload["note"])
        _print_diagnose_usage(payload)
        return 0
    payload = _analysis.compare(con, by=ns.by, **filters)
    if ns.as_json:
        _emit(payload, True)
        return 0
    for g in payload["groups"]:
        tokens = g["tokens_per_session"]
        prompts = g["genuine_prompts_per_session"]
        if "by_semantics" in tokens:
            median = "mixed semantics (see --json)"
        else:
            median = tokens.get("median", "-")
            median = "-" if median is None else f"{median:,}" if isinstance(median, (int, float)) else median
            if g.get("unknown_token_responses"):
                median = f">={median} (lower bound)" if median != "-" else "unknown"
        line = (f"{g['group']}: {g['sessions']} sessions, {g['projects']} projects, "
                f"median tokens {median}, "
                f"prompts/session {prompts.get('median', '-')} (n={prompts['n']}), "
                f"interrupts {g['interrupts']}")
        extras = ", ".join(f"{d} {g[d]['incidents']}" for d in _analysis.DETECTORS
                           if g[d]["incidents"])
        print(line + (f"; {extras}" if extras else ""))
    print(payload["note"])
    return 0


def _print_diagnose_usage(payload):
    def known(value):
        return "unknown" if value is None else str(value)

    print("Context growth by session (input samples labeled with their recorded turns).")
    print("Timestamps are Unix seconds. In timestamp order, ties and missing times leave order uncertain.")
    for session in payload["context_growth"]:
        print(f"- {session['session']} ({session['order']} order)")
        if not session["timeline"]:
            print("  No recorded input or compaction in scope.")
        for point in session["timeline"]:
            location = f"source {known(point['source_id'])}, ordinal {known(point['ordinal_num'])}"
            if point["kind"] == "compaction":
                observation = f"compaction (event {point['event_id']}, {location})"
            else:
                observation = (f"{known(point['input_tokens'])} input tokens "
                               f"(response {point['response_id']}, {location})")
            print(f"  {known(point['ts'])} turn {known(point['turn_id'])}: {observation}")
    print("Cache observations by harness and counter semantics")
    for item in payload["cache_observations"]:
        share = item["cached_input_share"]
        percent = "unknown" if share is None else f"{share:.1%}"
        print(f"- {item['harness']} [{known(item['semantics'])}], {item['responses']} responses: "
              f"cached input share {percent}, "
              f"creation {known(item['cache_write_input_tokens'])} vs "
              f"reads {known(item['cached_input_tokens'])} tokens")


def _publish(con, ns) -> int:
    from . import publish as _publish_mod
    if ns.task:
        try:
            keys = _report.task_sessions(con, ns.task)
        except KeyError as exc:
            print(str(exc), file=sys.stderr)
            return 2
        label = f"task {ns.task}"
    else:
        keys = set(ns.session)
        label = f"{len(keys)} session(s)"
    if not keys:
        print(_publish_mod.empty_scope_message(ns.task), file=sys.stderr)
        return 2
    schedule = None
    if getattr(ns, "prices", None):
        from . import pricing as _pricing
        try:
            schedule = _pricing.load_schedule(ns.prices)
        except (OSError, ValueError) as exc:
            print(f"invalid price schedule: {exc}", file=sys.stderr)
            return 2
    try:
        summary = _publish_mod.summarize(con, keys, label, task_id=ns.task,
                                         schedule=schedule)
    except KeyError as exc:
        print(exc.args[0], file=sys.stderr)
        return 2
    body = _publish_mod.render(
        summary, "pr" if ns.pr is not None else "commit" if ns.commit else None)
    if ns.dry_run:
        if ns.as_json:
            # Structured dry run: the same summary data plus an explicit
            # target and the rendered body, as parseable JSON.
            _emit({"dry_run": True,
                   "target": {"task": ns.task,
                              "sessions": sorted(keys),
                              "repo": ns.repo, "pr": ns.pr,
                              "commit": ns.commit},
                   "summary": summary, "body": body}, True)
        else:
            print(body)
        return 0
    if not ns.repo or (ns.pr is None) == (ns.commit is None):
        print("publish needs --repo and exactly one of --pr or --commit", file=sys.stderr)
        return 2
    try:
        result = _publish_mod.post(ns.repo, body, pr=ns.pr, commit=ns.commit)
    except (RuntimeError, ValueError) as exc:
        print(f"publish failed: {exc}", file=sys.stderr)
        return 1
    _emit(result, ns.as_json)
    return 0


def _availability_text(summary: dict) -> str:
    events = summary["events"]
    sessions = summary.get("sessions") or {}
    lines = [
        "source availability: " + summary["status"],
        "  events: " + ", ".join(
            f"{key.replace('_', '-')} {events[key]}"
            for key in ("live", "relocated", "ledger_only", "changed")),
    ]
    if sessions:
        lines.append(
            "  sessions: " + ", ".join(
                f"{key.replace('_', '-')} {sessions[key]}"
                for key in ("available", "partial", "ledger_only")))
    reasons = summary.get("reasons") or {}
    if reasons:
        lines.append("  reasons: " + ", ".join(
            f"{key} {reasons[key]}" for key in sorted(reasons)))
    for harness, bucket in sorted((summary.get("by_harness") or {}).items()):
        ev = bucket["events"]
        lines.append(
            f"  {harness}: live {ev['live']}, relocated {ev['relocated']}, "
            f"ledger-only {ev['ledger_only']}, changed {ev['changed']}")
    return "\n".join(lines)


def _sessions(con, ns) -> int:
    from . import lookup
    if ns.op == "availability":
        if ns.session:
            summary = lookup.availability(
                con, session_key=ns.session, harness=ns.harness)
        else:
            summary = lookup.availability(con, harness=ns.harness)
        if getattr(ns, "as_json", False):
            _emit(summary, True)
        else:
            print(_availability_text(summary))
        # A ledger-only or partial session is a coverage gap, not success.
        if ns.session and summary["status"] != "available":
            return 3
        if not ns.session and summary["sessions"].get("ledger_only", 0) + summary[
                "sessions"].get("partial", 0):
            return 3
        return 0
    if ns.op == "show":
        row = con.execute("SELECT * FROM sessions WHERE session_key=?",
                          (ns.session,)).fetchone()
        if row is None:
            print(f"unknown session: {ns.session}", file=sys.stderr)
            return 2
        payload = dict(row)
        payload["usage"] = _report.scope_totals(con, {ns.session})
        payload["events"] = {r["family"]: r["n"] for r in con.execute(
            "SELECT family, COUNT(*) n FROM events WHERE session_key=?"
            " GROUP BY family", (ns.session,))}
        payload["user_messages"] = {r["kind"]: r["n"] for r in con.execute(
            "SELECT kind, COUNT(*) n FROM user_messages WHERE session_key=?"
            " GROUP BY kind", (ns.session,))}
        payload["source_availability"] = lookup.availability(
            con, session_key=ns.session)
        _emit(payload, True)
        return 0
    q = ("SELECT s.* FROM sessions s WHERE 1=1")
    args: list = []
    if ns.harness:
        q += " AND s.harness=?"
        args.append(ns.harness)
    if ns.project:
        q += " AND s.project_dir LIKE ?"
        args.append(f"%{ns.project}%")
    if ns.since:
        from .ingest import iso_ts
        since = iso_ts(ns.since) if not ns.since.replace(".", "").isdigit() \
            else float(ns.since)
        since_val = since or 0
        q += " AND (s.ended_at >= ? OR (s.ended_at IS NULL AND COALESCE(s.started_at, 0) >= ?))"
        args.extend((since_val, since_val))
    q += " ORDER BY COALESCE(s.ended_at, s.started_at) DESC LIMIT ?"
    args.append(ns.limit)
    rows = [dict(r) for r in con.execute(q, args)]
    statuses = {}
    if rows:
        statuses = lookup.availability(
            con, session_keys={r["session_key"] for r in rows}).get(
                "by_session") or {}
    for r in rows:
        r["source_status"] = statuses.get(r["session_key"], "available")
        r.pop("identity_json", None)
        usage = _report.scope_totals(con, {r["session_key"]})
        r["responses"] = usage.get("responses", 0)
        if usage.get("usage_status"):
            r["usage_status"] = usage["usage_status"]
        if "total_tokens" in usage:
            r["total_tokens"] = usage.get("total_tokens")
            r["unknown_tokens"] = (usage.get("unknown_counts") or {}).get(
                "total_tokens", 0)
        elif "by_semantics" in usage:
            # Mixed counter semantics: no combined total exists.
            r.pop("total_tokens", None)
            r.pop("unknown_tokens", None)
            r["by_semantics"] = usage["by_semantics"]
        else:
            r["total_tokens"] = usage.get("total_tokens")
    _emit({"_view": "sessions", "sessions": rows}, ns.as_json)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
