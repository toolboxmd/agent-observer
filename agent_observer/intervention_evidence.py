"""Closed transport metadata from native inputs, never their private bodies."""

import re

from .ingest import text_hash


# Look behind so a quoted marker may share its final newline with the separator.
HANDOFF_MARKER = "\n\nUser message:\n"
HANDOFF_END = re.compile("(?<=" + HANDOFF_MARKER + ")")


_INTERRUPTION = " interrupted your previous turn, if it was still running, to deliver "
_INTERRUPTION_END = (
    r"\. Tool calls stopped for this message were interrupted, not refused, even if their results "
    r"say the user declined them or does not want them\. "
    r"Follow the message below before deciding whether to retry a stopped action\. "
    r"Stopped actions may have partly run, other running work may have stopped too, "
    r"and actions that finished keep their effects\.\n\n")
_STEER = re.compile(
    r"\ANote from T3 Code: the (user|agent in T3 thread [^\s()]+)"
    + _INTERRUPTION + "the message below" + _INTERRUPTION_END + r"[^\s].*\Z", re.DOTALL)
_REQUESTER = r"(?:the user|the agent in T3 thread \S+|another agent|T3 Code automation)"
_RESTART_NOTE = re.compile(
    r"\ANote from T3 Code: " + _REQUESTER + _INTERRUPTION
    + r"the (?:message below|queued message below, which " + _REQUESTER + " wrote)"
    + _INTERRUPTION_END + r"(?=\S)")
_RUNTIME_INFO = r"<runtime_info>(?:(?!</?runtime_info>).)*</runtime_info>"
_RUNTIME_SUFFIX = r"\s*(?:" + _RUNTIME_INFO + r"\s*)?\Z"
# NotificationMailbox.ts serializes the single task_status argument as JSON.
_SHORT_COMPLETION = re.compile(
    r'\ADelegated task finished\. Read the result with task_status '
    r'\{"taskId":"[^"\\\s]+"\}' + _RUNTIME_SUFFIX, re.DOTALL)
_COMPLETION = re.compile(
    r"\ADelegated task (?P<id>[^\s]+) reached a terminal state\. "
    r"Use task_status with taskId (?P=id) to read the result\." + _RUNTIME_SUFFIX, re.DOTALL)
# T3's current single-task report: optional title and child thread, the
# terminal status, then the inline result or the task_status pointer. The
# result is free text, so only the anchored header is sender evidence.
# Titles are verbatim and may span lines; a restart cut adds one footer line.
_COMPLETION_REPORT = re.compile(
    r"\ADelegated task (?P<id>\S+)(?: \(.*?\))?(?: in child thread \S+)?"
    r" \[(?:completed|failed|cancelled|interrupted)\]"
    r"(?::\n|\. Use task_status with taskId (?P=id) to read the result\."
    r"(?:\nA server restart cut the work for [^\s,]+(?:, [^\s,]+)*\."
    r" task_status reports the continuation outcome\.)?"
    + _RUNTIME_SUFFIX + r")", re.DOTALL)
_COMPLETIONS = re.compile(
    r"\ADelegated tasks [^\s,]+(?:, [^\s,]+)* reached terminal states\. "
    r"Use task_status with each taskId to read the results\." + _RUNTIME_SUFFIX, re.DOTALL)
# Chromeria Run group completion notice (RunGroups.ts: runGroupWakeDetail).
_RUN_GROUP = re.compile(
    r"\ARun group (?P<id>\S+) finished\. Each member's status and result:\n\n"
    r".*\n\ntask_status with taskId (?P=id) returns them again\."
    + _RUNTIME_SUFFIX, re.DOTALL)
# Chromeria agent, scheduled-task and MCP-tool message envelopes
# (packages/contracts/src/orchestrationV2.ts).
_AGENT_ENVELOPE = re.compile(
    r"\A\[T3 Code: (?:"
    r'the agent in T3 thread "(?:[^"\\]|\\.)+"(?: on linked environment "(?:[^"\\]|\\.)+")? sent this message, not the user\.'
    r'|scheduled task "(?:[^"\\]|\\.)+" sent this prompt, not the user typing in this chat\.'
    r"|this message came through T3 Code's tools, not from the user typing in this chat\."
    r")\](?:\n\n.*|\s*)\Z", re.DOTALL)
# Chromeria automatic server restart continuation (RestartContinuation.ts).
_RESTART_CONTINUATION = re.compile(
    r"\AContinue where you left off\. Your last turn was cut short, "
    r"so a command or other action it started may have finished or may still be running\. "
    r"Before you repeat one that changes state, confirm it did not take effect "
    r"and is not still running; if you cannot tell, say so instead of repeating it\."
    + _RUNTIME_SUFFIX, re.DOTALL)
# Chromeria watchdog post-restart verification resume (chromeria-watchdog).
_WATCHDOG_RESUME = re.compile(
    r"\Acontinue: Chromeria restarted on build [0-9a-fA-F]{7,40}; verify it live"
    r"(?: \(restart reason: [^\n]*\))?"
    + _RUNTIME_SUFFIX, re.DOTALL)

_SCHEMA = (
    "CREATE TABLE IF NOT EXISTS intervention_prompt_evidence("
    " native_id TEXT PRIMARY KEY REFERENCES user_messages(native_id)"
    " ON UPDATE CASCADE ON DELETE CASCADE,"
    " transport_kind TEXT CHECK(transport_kind IN ('steer','completion','server_envelope')),"
    " actor_kind TEXT CHECK(actor_kind IN ('client','server')),"
    " actor_reason TEXT NOT NULL)")


# Chromeria's request-first ACP prompt (t3AcpPromptWithInstructions): the
# request, then instructions that end with their own digest.
_REQUEST_OPEN = "<user_request>\n"
_REQUEST_CLOSE = "\n</user_request>\n\n<t3_code_instructions>\n"
_SIGNED = re.compile(r"(.*?)\n\n\[T3 Code ([0-9a-f]{16})\]\n</t3_code_instructions>\s*",
                     re.DOTALL)
# Chromeria's runtime notes (buildRuntimeInstructions), known by their opener.
RUNTIME_NOTES = (
    r"<runtime_info>In case you're asked: you are running in Chromeria, the fork of T3 Code"
    r"[^\n]*?</runtime_info>\s*"
    r"(?:<pull_request_linking>(?:(?!</pull_request_linking>).)*</pull_request_linking>\s*)?"
    r"(?:(?:Use )?`t3_feedback`[^\n]*\s*)?"
    r"(?:<workspace_folders>(?:(?!</workspace_folders>).)*</workspace_folders>\s*)?"
    r"(?:<t3_code_tool_use>(?:(?!</t3_code_tool_use>).)*</t3_code_tool_use>\s*)?")
_RUNTIME_ONLY = re.compile(RUNTIME_NOTES, re.DOTALL)


def is_request_first(text: str) -> bool:
    """Shaped like a request-first prompt, whether or not its signature holds."""
    return text.startswith(_REQUEST_OPEN) and _REQUEST_CLOSE in text


def signed_request(text: str) -> str | None:
    """The request inside a request-first prompt whose signature is intact."""
    # The last close wins: a request can quote an envelope.
    end = text.rfind(_REQUEST_CLOSE)
    if not text.startswith(_REQUEST_OPEN) or end < len(_REQUEST_OPEN):
        return None
    signed = _SIGNED.match(text, end + len(_REQUEST_CLOSE))
    if not signed or text_hash(signed[1])[:16] != signed[2]:
        return None
    if signed.end() < len(text) and not _RUNTIME_ONLY.fullmatch(text, signed.end()):
        return None
    return text[len(_REQUEST_OPEN):end]


def restart_message(text):
    """Remove a complete steering note without treating its requester as the author."""
    note = _RESTART_NOTE.match(text)
    return text[note.end():] if note else None


def server_envelope_reason(text: str) -> str | None:
    """Closed reason for an anchored Chromeria server/agent envelope, else None."""
    if not isinstance(text, str) or not text:
        return None
    if _RUN_GROUP.match(text):
        return 'run_group_notice'
    if _AGENT_ENVELOPE.match(text):
        return 't3_agent_envelope'
    if _RESTART_CONTINUATION.match(text):
        return 't3_restart_continuation'
    if _WATCHDOG_RESUME.match(text):
        return 'chromeria_restart_resume'
    return None


def ensure_table(con):
    row = con.execute(
        "SELECT sql FROM sqlite_master WHERE type='table'"
        " AND name='intervention_prompt_evidence'").fetchone()
    if row is None:
        con.execute(_SCHEMA)
        return
    if "'server_envelope'" in (row[0] or ""):
        return
    con.execute("ALTER TABLE intervention_prompt_evidence RENAME TO intervention_prompt_evidence_old")
    con.execute(_SCHEMA)
    con.execute(
        "INSERT INTO intervention_prompt_evidence"
        " SELECT native_id, transport_kind, actor_kind, actor_reason"
        " FROM intervention_prompt_evidence_old")
    con.execute("DROP TABLE intervention_prompt_evidence_old")


def record(con, native_id, text, *, sdk=False, allowed=True):
    """Parse only anchored transport envelopes, excluding Claude scaffolding/children.

    The envelope is sender evidence even when a native provider mislabeled the
    input as user-authored. Ordinary SDK inputs need a matching origin, never
    an inference from the thread opener or a preceding conversational turn.
    """
    kind, actor = None, None
    reason = ('native_sdk_prompt_without_matching_origin' if native_id.startswith('claude:')
              else 'native_prompt_without_matching_origin') if sdk else 'actor_evidence_missing'
    if allowed:
        steer = _STEER.match(text) if sdk else None
        if steer:
            kind = 'steer'
            actor = 'client' if steer[1] == 'user' else 'server'
            reason = 't3_steer_sender'
        elif (_COMPLETION.match(text) or _COMPLETION_REPORT.match(text)
              or _COMPLETIONS.match(text)
              or (native_id.startswith('codex:') and _SHORT_COMPLETION.match(text))):
            kind, actor, reason = 'completion', 'server', 'delegated_task_notice'
        else:
            envelope = server_envelope_reason(text)
            if envelope:
                kind, actor, reason = 'server_envelope', None, envelope
    con.execute(
        "INSERT INTO intervention_prompt_evidence VALUES(?,?,?,?)"
        " ON CONFLICT(native_id) DO UPDATE SET transport_kind=excluded.transport_kind,"
        " actor_kind=excluded.actor_kind,actor_reason=excluded.actor_reason",
        (native_id, kind, actor, reason))


def backfill_root_reasons(con, *, scoped=False):
    """Keep a stored gap even for harnesses without a transport-envelope parser."""
    ensure_table(con)
    con.execute(
        "INSERT OR IGNORE INTO intervention_prompt_evidence"
        " SELECT u.native_id,NULL,NULL,'native_prompt_without_matching_origin'"
        " FROM user_messages u JOIN sessions s ON s.session_key=u.session_key"
        " JOIN t3_threads t ON t.native_session=s.native_id"
        " WHERE t.thread_id=t.root_thread_id AND t.opened_by='client'"
        + (" AND u.session_key IN t3_dirty" if scoped else ""))
