# Contracts: ledger, adapters, capture, and query surface

Versions: schema 3, event contract 2, capture contract 1, stored in
`schema_meta`. A schema-2 ledger migrates in place on its first read-write
open (backup `<ledger>.schema-2.bak`, one transaction, rollback leaves
schema 2): `submissions` to `user_messages`; `dispatches` to `delegations`
(`owning_submission`, `worker_thread`, `worker_turn` to
`owning_user_message`, `child_thread`, `child_turn`); `attempts` to
`task_turns` (`route_requested` to `color_requested`, role `worker` to
`child`); `assignments.submission_native_id` and `assignments.attempt` to
`user_message_id` and `task_turn`; `verdicts.moment_id` to
`intervention_id`. Read-only views under the three old table names with
their schema-2 columns stay for one release. A ledger with any other
schema version is refused; move it aside and sync again.

## Ledger

SQLite, stdlib only, at `~/.local/state/agent-observer/observer.db`
(`--db` or `AGENT_OBSERVER_DB` overrides). Raw session files and the
database stay outside Git. Only sanitized fixtures under `tests/fixtures`
are committed.

| Table | Natural key | Holds |
| --- | --- | --- |
| `sources` | harness, path | One native source unit: a session file, or `opencode.db#<session id>`. Snapshot fingerprint, read offset, tail hash, import duration. |
| `sessions` | `session_key` | `<harness>:<native session id>`: project directory, branch, client version, entrypoint, parent session, start and end, instruction identity. |
| `turns` | `turn_id` | Harness turn or prompt boundary with observed model and effort, timing, state. |
| `responses` | `response_id` | One usage-bearing model response: raw counters, `semantics`, harness total. |
| `user_messages` | `native_id` | User-role inputs with `kind` genuine, synthetic, scaffolding or interrupt. |
| `events` | session_key, family, native_id | Operational events (families below). |
| `tasks`, `assignments`, `session_assignments`, `delegations`, `task_turns`, `outcomes` | see capture | Workload ownership and outcomes. |
| `t3_turn_origins`, `t3_threads`, `t3_links` | T3 message, thread, link ids | Chromeria turn origins, thread to native-session map with who opened each thread (`opened_by`: client, server or unknown), thread-tree links with PR snapshot state, mirrored read-only from T3 state. |
| `t3_spawns`, `t3_messages` | T3 thread id, T3 message id | Child thread parent, depth and creation time; sender, target and time of each attributed `message_thread` delivery. Ids and times only. |
| `verdicts` | intervention id, behavior, judge | An outside judge's `yes`, `no` or `unclear` on one intervention, with a redacted one-line problem and an optional group id for `yes`. |
| `session_attributes` | session_key, name | Attributes other tools supply (contextmd's `arm`), used only as report filters. |
| `t3_outcome_provenance` (`router_outcome_provenance`) | task id | Last adapter-written outcome snapshot; a row that differs is user-owned and survives re-import. |
| `router_jobs`, `router_invocations`, `router_readings` | router ids | Model Router ledger rows, copied read-only. |
| `agentsmd_versions` | AGENTS.md SHA-256 | Release map from the local AgentsMD tags. |
| `cue_import` | one snapshot | ContextMD import status, time and source watermark; unavailable evidence is a gap. |
| `cue_moments`, `cue_candidates` | source moment id, candidate id | Moment metadata including user-message boundaries with unknown epoch/arm, Cue scores, all candidate outcomes and delivery stages; version-matched targets, never prompt, window or served text. |
| `cue_reads` | harness, session, epoch, path, kind, moment, time | Settled successful ContextMD reads with optional exact native event linkage; no duplicate native events are inserted. |
| `import_errors` | none | Quarantined records; prior valid data is kept. |

Every natural key carries its harness prefix (`t3:`, `codex:`, `claude:`,
`opencode:`, `grok:`, `muse:`, `antigravity:`, `router:`) except event native ids, which are unique
within their session and family. Rows are keyed by session, not by source
file, so re-reading a file, a grown log, or a copied file never adds usage
twice.

## Adapter contract

An adapter is `agent_observer/adapters/<harness>.py` with `HARNESS`,
`CAPABILITIES` (family, supported, detail) and
`sync(con, root=None, full=False, source=None) -> dict` returning at least
`harness`, `sources`, `unchanged`, `responses_inserted`, `events_inserted`,
`user_messages_inserted`, `malformed` and `failed` (list of
`{path, error}`). It must:

1. Read native records only, read-only. Never write a harness's files or
   database.
2. Be idempotent: insert under natural keys with `INSERT OR IGNORE`. A
   repeated immutable record with different counters is a conflict recorded
   in `import_errors`, never a second row and never a silent overwrite.
   Mutable native rows (a message still streaming) are imported only once
   final, or updated in place when the harness finalizes them.
3. Use `ingest.JsonlSource` for append-only JSONL files (it resumes at the
   last complete line when the preceding bytes are unchanged).
4. Write one `sessions` row per native session through `db.upsert_session`,
   with project directory, branch, client version, start and end where
   recorded, and instruction identity from `identity.SessionIdentity`
   (feed it message texts that may carry the AgentsMD direction block and
   every file path the session read).
5. Keep native counter meaning. `responses.semantics` names it; the raw
   columns hold native values; `total_tokens` is the harness's own total.
   Unknown counters stay NULL, never zero.
6. Ledger privacy, fail closed, implemented once in
   `agent_observer/privacy.py` (adapters keep no private copies):
   `user_messages.text_excerpt` is empty unless the user message is a
   genuine one typed by a person in the main session; then that text up to the
   first tag-like marker (`<` followed by a letter, `/` or `!`, or the
   first `<<<`), whitespace-collapsed, at most 300 characters. Assistant
   excerpts keep the last 400 characters of each assistant text block
   only when that span holds no marker: the Claude Code adapter calls
   the helper once per nonempty assistant text block and emits one
   assistant_message event per text block, so a message with several
   blocks keeps one excerpt per block; the Codex adapter concatenates
   the text items of an assistant message and keeps one excerpt for
   the combined message. Grok emits one per native assistant chunk;
   OpenCode emits one per assistant text part, updated as the part streams.
   Every source records the privacy rules version; a version
   change fully re-imports the source, updating rows in place and
   replacing that source's `import_errors`. `import_errors.error` is
   exactly one closed category (`malformed_json`, `unknown_record`,
   `schema_error`, `missing_id`, `malformed_usage`, `usage_conflict`,
   `source_unreadable`, `unsupported_schema`, `identity_conflict`,
   fallback `import_error`);
   `line_excerpt` holds only sorted top-level JSON key names (200 chars
   max). `events.detail_json` keeps only per-family allowlisted keys with
   correctly typed values (numbers, booleans, fixed-length hashes, native
   identifiers, paths, commands, closed status/kind enums); targets follow
   the same type rules, and target filtering is family-aware: `skill_read`
   and `skill_invoke` targets hold only a validated native skill
   identifier under the same complete identifier rule as names, so a
   free-text skill title or an installed directory path never persists
   as a target. The installed skill file path lives only in detail
   `skill_path` (`skill_read` and `skill_invoke`), marker- and
   type-checked; `skill_invoke` keeps it only when the native invocation
   supplies a directory. Never titles, messages, error text, outputs,
   content, arguments or other free text. A privacy-version change also
   replaces source-owned session identity (`identity_json`,
   `agentsmd_version`, `instructions_sha256`, `preferences_sha256`,
   `direction_status`): omitted or invalid values clear to NULL instead
   of COALESCE-keeping old content.
7. Tables not named above store no free text from native records beyond
   identifiers, model and provider names, paths and commands. Native
   free-text titles are discarded. Two tables hold free text written by
   tools other than the harness: `verdicts.problem` (one line of at most
   200 characters from an outside judge that read private session
   content; known secret shapes redacted) and `session_attributes.value`
   (one line of at most 80 characters). Neither is published.
8. Tool arguments: `events.target` keeps the full path or command a tool
   call names, up to 65,536 characters (`privacy.ARGUMENT_CHARS`). The
   longest real values measured on 2026-09-29 were 42,102 characters
   (Claude Code Bash) and 54,843 (Codex exec). For Codex, a code-mode
   `exec` program or other custom tool input is the command; function
   arguments give their path key or `cmd`/`command`. Before storage,
   known secret shapes (private key blocks, `sk-`, `ghp_`, `github_pat_`,
   `glpat-`, `xox?-`, AWS, Google and JWT tokens, secret-named
   assignments and flags, bearer tokens, URL passwords) become
   `[redacted]`. Every `apply_patch` hunk keeps only its
   `*** Add/Update/Delete File:` and `*** Move to:` lines. A heredoc
   whose introducing line redirects to a file or pipes into `tee` keeps
   its delimiters and `[content omitted]` instead of its body, and so
   does the payload of `echo` or `printf` whose pipeline writes stdout
   to a file (`>`, `>>`, `1>`, `&>`, `>&file`) or pipes into `tee` in any
   later stage, and a here-string (`<<<`) feeding `tee` or a file
   redirect. A heredoc's introducing line ends at the first real or
   escaped (`\n`, as in a Codex `exec` string) newline, and its body
   closes at a terminator line of the same kind, so commands after the
   terminator stay. A heredoc feeding an interpreter (`python3 - <<EOF`)
   is the program and stays. Known limits: redirects applied to a whole group
   or shell (`exec >f`, `{ echo x; } >f`, `( … ) >f`) and programmatic
   writes (`python3 -c` writing a literal) keep their payloads. Other arguments (messages, prompts, edit strings, Codex
   function arguments that are not a JSON object) are free text and stay
   out.

### Counter semantics by harness

| Harness | `semantics` | total_tokens |
| --- | --- | --- |
| Codex | `codex:input_includes_cached,output_includes_reasoning` | input + output (native `total_tokens`) |
| Claude Code | `claude:input_excludes_cache,output_includes_thinking` | input + cache_creation + cache_read + output |
| OpenCode | `opencode:input_excludes_cache,reasoning_separate` | input + output + reasoning + cache read + cache write |
| Grok Build | `grok:<per native record>` | as reported per prompt completion |
| Antigravity | `antigravity:input_excludes_cache,output_includes_reasoning` | uncached input + cache read + cache write + inclusive output |
| Muse | none: usage is not imported (`model_usage` unsupported) | sessions read unmeasured, never zero |

### Event families

| Family | Meaning | Key detail |
| --- | --- | --- |
| `tool_call` | Model requested a tool | name, argument fingerprint, `target` (full file path or command when present, rule 8) |
| `tool_result` | Tool returned | status (`ok`, `error`, `denied`), size, truncation, duration, exit code in detail |
| `read` | Observed file read | `target` path; content identity when recorded |
| `skill_read` | Read under an installed Skill directory | validated skill identifier in `target` (never a title or directory path); installed file path only in detail `skill_path`; skill name and AgentsMD version from the path |
| `skill_invoke` | Explicit Skill invocation (for example Claude's `Skill` tool) | validated skill identifier in `target`; installed `SKILL.md` path only in detail `skill_path` when the native record supplies a directory |
| `file_change` | Edit or write by the agent | path, change kind, content size and hash |
| `compaction` | Context compaction boundary | trigger, before and after sizes when recorded; Codex native `compaction_response_id` and `turn_id` in detail |
| `lifecycle` | Turn start, completion, abort, subagent activity, stop reasons | duration, reason |
| `assistant_message` | Native assistant text | last 400 characters per Claude block, Codex message, Grok chunk or OpenCode text part |
| `permission` | Permission request or denial | tool, outcome; Claude's denial kind (`user-rejected`, `permission-rule`, `automode-blocked`, `interrupted`) in detail `denial` |

A tool call joins its result only on an equal native call id. Nothing is
guessed into a join.

`tool_call` and `tool_result` may carry detail `tool_source` (closed set
`mcp`, `builtin`, `unknown`) with `mcp_server` and `mcp_tool` identifiers
for `mcp`. Only a harness's own MCP identity record sets `mcp`; a name
prefix never does. Today only Muse writes these keys.

`insert_event(..., reconcile=True)` is for an adapter that rebuilds every
event from a whole changed source (Muse): an existing row takes every given
evidence value, so evidence that arrived later fills the same row, and it
counts as updated only when a value changed. The default and `update` paths
are unchanged.

## Instruction identity

`identity.SessionIdentity` records, where evidence exists:
`instructions_sha256`, `preferences_sha256` and `direction_status` from the
`AGENTSMD_PROJECT_DIRECTION_V1` hook block, and `agentsmd_version` from the
most-read versioned plugin path (`.../agentsmd/<x.y.z>/...`). The block is
sanitized centrally in `identity.py`, fail closed: `direction_status` must
belong to exactly `ready`, `missing`, `stale`, `potentially_stale`,
`invalid`, `uninitialized`, `not_in_repository`, SHA-256 fields must be exactly
64 lowercase hex characters, the git head must be the fixed-length
lowercase hex Git digest, paths must be absolute and marker-free, direction
files are limited to the approved `VISION.md`, `MISSION.md`, `OBJECTIVE.md`
names, and `identity_json` serializes only that approved allowlist of
fields, never the raw block, titles, contents or free text. `sync`
rebuilds `agentsmd_versions` from the AgentsMD repository behind the global
instruction link (or `--agentsmd-repo`) and resolves versions from hashes.
Unresolved hashes stay unresolved.

## Capture contract (CLI `capture`)

The Skill is query-only: no agent runs capture commands. The CLI keeps
them for Router ownership and explicit human use.

- `create-task`: stable task identity with project, family, title, Issue link.
- `assign`: binds one genuine user message to one task with task turn, phase,
  and evidence. Every genuine user message needs a binding, including
  followups. A user message with no binding is reported missing and never
  inherits the prior task. Binding the same user message to several tasks
  with `--shared`
  keeps the response joint; tokens are shown under each task as shared and
  never divided. Bindings without `--shared` to several tasks are reported
  as conflicting. Bare native ids resolve when unique.
- `assign-session`: explicit whole-session binding with `--exclusive` and
  delegation evidence, only for a session dedicated to that task. Unknown
  sessions and conflicts with prior user-message/session ownership are refused.
- `delegation` (old name `dispatch`): links an owning user message to a child
  thread with requested model and effort, policy version, and reason. The
  request stays separate from the observed model and effort on the task turn.
- `task-turn` (old name `attempt`): observed turn with role parent or child
  (`worker` is accepted as the old name for child), model, effort, timing,
  terminal state, and whether output was usable. Re-capture updates state and
  supplied model/effort/usable evidence without erasing omitted observations.
- `outcome`: explicit acceptance state per task. A zero process exit never
  implies acceptance.
- Router reads `observer_task_id` from task JSON, falling back to
  `router:<request-id>` when absent or invalid. Several jobs may map to one
  task. Their task turns and dedicated sessions retain native invocation evidence;
  a shared planner session remains unbound. Reimport preserves explicit capture
  metadata/outcomes and replaces the same invocation's legacy adapter binding.
  Default discovery covers the configured `DURABLE_RUNNER_STATE_DIR`, current
  `~/.local/share/durable-runner` and legacy `~/.local/state/model-router`,
  deduplicated by canonical source path. Explicit `--root`/`--source` stays scoped.

Outcome states: `complete`, `active`, `cancelled`, `failed`,
`quota_blocked`, `crashed`, `unknown`. Crashed task turns with no usable output
are counted separately and excluded from useful-work comparisons.

## Query surface

- `sync`: import every available harness, or `--harness` / `--source`.
- `sessions list|show`: sessions with project, AgentsMD version and usage.
  `list` adds `source_status` (`available`, `partial` or `ledger_only`).
  `show` embeds `source_availability` for that session, including each
  source path, status and reason.
- `sessions availability [--session K] [--harness H]`: how many indexed
  events are `live`, `relocated`, `ledger_only` or `changed`, and why.
  The machine summary names no paths. Exit 3 when any listed session is
  `ledger_only` or `partial`. `available` means every indexed event is
  still readable, including a unique archived copy whose tail matches.
  An OpenCode source is the session row. A Grok session whose
  `updates.jsonl` is gone or replaced is not available. A session with
  no indexed events is still unavailable when a source backing the
  session, its responses, or its submissions is gone or replaced.
- `task list|show --task ID [--prices schedule.json]`: attributed, shared joint, and unassigned token
  buckets over the sessions the task touches; per-model rows with native
  buckets and exact semantics; missing and conflicting
  assignments; crash count; explicit acceptance state; outcome with
  candidate, proof, repairs and corrections; task turns; delegations; active
  work; snapshot identity with source cutoff and measured set; task-scoped
  diagnostics and time with session context labeled; native cost and
  sourced estimate with coverage. `total_cost` states one estimated
  total for the task's work: its own usage plus the whole shared pool,
  never a divided share, with `shared_with_tasks` naming the other tasks
  that count the same pool (sums across tasks overlap by it). Text
  output leads with it. When the only coverage gaps are interrupted or
  failed turns with no final usage, `status` is `lower_bound`, `usd` is
  null, `lower_bound_usd` is the priced subtotal, and the text is
  `>=$X (lower bound, N interrupted turns)` (failed turns are named
  failed). Unplaced responses in the task's sessions also make a
  reconciled total a `lower_bound`, whatever reason Chromeria gives for the
  unscoped run; the text adds `N unplaced responses $Y`. Any other gap keeps the text
  `unknown (observed priced subtotal $X)` with `usd` null. A task with
  no such gap keeps its known total. Published summaries use that same
  text and never present the figure as exact. Exit 3 when
  missing, conflicting or wholly unbound ownership exists: a task whose
  sessions hold measured responses but nothing attributed or shared
  reports those sessions as `unbound_usage` instead of a silent
  `missing assignments: none`. Every command accepts `--json`.
- `interventions`, `intervention show`, `verdict add|list|groups`, `recurrence`,
  `session-attr add`: the judge interface (README "Judge interventions").
  Intervention ids are `sub:<user message native id>` (genuine or interrupt
  user messages, and synthetic ones that Chromeria records as agent-sent,
  created by `agent`) and `ev:<session_key>/<family>/<native id>` (Codex
  `turn_aborted` or Grok `turn_ended` interrupted/cancelled; a denied
  permission that is `user-rejected`
  on Claude or kindless elsewhere). An interrupt user message within one
  second after a `user-rejected` denial in the same session is the same
  act and no intervention. `permission-rule` and `automode-blocked` denials are
  `policy_denials`, never interventions. `created_by` precedence: T3 turn origin
  (Claude uuid), then V2 origin by harness, native session and message/turn id,
  then a headless entrypoint (`agent`); for interrupts and rejections a
  T3 child thread, or a top-level thread not opened by a person
  (`launched`: V2 `createdBy` agent or system, or no evidence; V1
  threads and V2 legacy imports take the first turn start's actor), is
  `unknown`; then `user-rejected` (`user`), an
  interactive entrypoint (`user`), and for interrupts and rejections a
  top-level T3 thread (`user`); otherwise `unknown`. A batch naming one intervention, behavior and judge twice is
  rejected. Intervention text and
  context are read from native logs on request, redacted, never stored.
  `intervention show` returns whole turns (`--turns-before`, `--turns-after`,
  `--items`, `--chars`, `--text-chars`) and echoes them as `window`.
  `interventions`, `recurrence` and `verdict groups` default to
  `created_by` `user` and `agent`; `recurrence` headline numbers combine them,
  `by_created_by` gives each alone, and yes verdicts outside the chosen
  values appear only under `other_created_by`. Per-origin recurrence numbers
  are not additive with the headline when a group mixes origins: the combined
  group can span multiple sessions even when neither origin does alone.
  A verdict batch is validated whole; `recurrence` counts a group as
  recurring when its yes verdicts span two or more sessions.
- `publish --task ID|--session KEY [--prices schedule.json] --repo owner/name --pr N|--commit SHA`:
  render or post the summary comment; `--dry-run` prints the comment
  without posting, and `--dry-run --json` prints a JSON payload with the
  same summary data, the rendered body, and an explicit target naming the
  task or sessions plus any repo, PR or commit. The body leads with a
  title, one headline (the `total_cost` total, responses, sessions, wall
  time), a per-model table and one flags line from existing diagnostics
  and coverage gaps; snapshot, prices, coverage, counter semantics and
  reconciliation sit in one collapsed details block. Task summaries carry the
  same usage, models, shared rows, outcome, coverage, scope, diagnostics,
  measured set, snapshot and cost as task JSON. Session summaries name
  their limited scope and carry no task outcome.
- `claims --session claude:ID`: read-only claim audit of one Claude Code
  session's final report. Resolves the transcript through `sources.path`,
  numbers tool calls and received messages (user-role text and
  `queued_command` attachments), and asks Claude Opus 5.5 once, through
  `claude -p` with no tools, hooks, MCP servers or saved session, for
  claims with cited numbers. Citations naming no evidence are dropped; a
  claim with none left is `unsupported`. Output: `claims` (claim, status
  `backed` or `unsupported`, calls, reason), `total`, `unsupported`,
  `unsupported_rate`, `invalid_citations`, `models`, `cost_usd`. Exit 2 for
  an unknown or non-Claude session, an unreadable transcript, no final
  report, or a failed model call. The ledger is not written.
- `event search WORD... [--since] [--until] [--harness] [--project]
  [--limit N]`: read-only search of event name, target and assistant
  excerpt, and user message excerpts; every word must appear in one record,
  case-insensitively and literally. Output: `machine`, `words`, `filters`,
  `ledger_synced_at`, `total`, `truncated`, `matches` (newest first: `type`
  `event` or `user_message`, `id`, `at`, `session`, `project`, `family`,
  `anchor`). Exit 0 with or without matches, 2 for a missing ledger or no
  words. Native logs are not read and the ledger is not written.
- `trace --task ID | --session KEY | --turn ID [--family F]`: ordered events
  with tool join status. `trace --capabilities` prints coverage per harness.

Raw counter buckets are only ever summed within one counter semantics. A
scope mixing semantics, including a known semantics beside missing
semantics, omits the top-level raw buckets (`input_tokens`,
`cached_input_tokens`, `cache_write_input_tokens`, `output_tokens`,
`reasoning_output_tokens`, `total_tokens`) and reports complete
per-semantics totals under `by_semantics` instead; response and overlap
counts are preserved. This holds for scope totals, for every
`task_report` counter section (attributed, shared joint, unassigned in
scope, nested scope), for publish model rows (grouped by
harness, model, effort and semantics) and summaries (mixed shared scope
exposes `shared_by_semantics` with no combined total), for `sessions
list`/`show` (mixed sessions expose `by_semantics` with no combined
total; text renders `mixed semantics (see --json)`), and for `compare`
per-session and group token cells (mixed groups expose `by_semantics`
with no median, mean or total).

Reconciliation: attributed plus shared plus unassigned equals the scope
total. Responses must partition exactly; token sums are compared per
counter semantics when the scope is mixed, so an absent mixed total is
never treated as zero. A report never claims completeness from arithmetic alone; the
`complete` flag requires zero missing and zero conflicting bindings, source
availability `available` (no ledger-only or changed in-scope events), and no
recorded active work, missing native sessions/usage or unbound child sessions.
Captured delegations without explicit child ownership are coverage gaps too;
the delegation edge alone never assigns the child's usage to the task.
Conflicts between whole-session and user-message ownership stay shared and incomplete.
Active task turns, crashes and missing evidence stay visible alongside the
arithmetic.

## Report identity, time and acceptance

- `snapshot_id` is a SHA-256 over the selected task, sorted sessions,
  response counters with semantics and model/effort/turn, assignments,
  outcome, task turns, delegations, source cutoff, price schedule and coverage
  evidence (including source availability, the ledger-only event count,
  the session keys that are not available, and the source ids that are
  not readable),
  and ownership that another task records in the same session. `source_cutoff`
  is the max native `imported_at` backing the scope. Repeats without
  ledger changes keep the identity; changed evidence changes it. The
  `measured` set names the task, sessions and attributed/shared/
  unassigned response ids with the cutoff. No prompt or transcript
  content participates.
- `acceptance_state` is explicit, defaulting to `unknown` when no outcome
  row exists. Process success, zero exit or a successful task turn never
  implies acceptance. The T3 adapter completes `origin='t3'` tasks whose
  thread tree links a PR snapshot with state `merged` (proof is the PR
  URL); every other PR state and Issue-only links stay an explicit
  `unknown`. A T3-owned row advances only while it matches the
  `t3_outcome_provenance` snapshot; any other pre-existing row is
  human-owned and survives re-import.
- `diagnostics` holds task-turn scoped detector counts plus session
  context counts kept explicitly separate. `time` holds task-turn elapsed
  with its source, or unavailable when no task turn timing exists, with
  the whole-session span labeled session context, never a task-only fact.

## Sourced pricing

Without `--prices`, task reports price from T3's LiteLLM rate table
(`$T3CODE_HOME/userdata/usage-model-rates.json`, default `~/.t3`) when it
names an observed model; the bundled `agent_observer/prices.json` stays as
the offline fallback per model. Converted entries serve the observed
counter semantics (TTL-split cache writes for Claude-only models, flat
otherwise; 200k-token long tier when T3 names it) and carry their T3 key;
the winning source stays labeled on `source_url` with the bundled URL on
`fallback_source_url`. An absent or unusable T3 table prices everything
from the bundle.

`agent_observer/prices.json` supplies dated, sourced standard API list-price
rates for exact supported model identities. It is an equivalent-cost estimate,
not a subscription invoice; discounts and service-tier premiums are excluded. A caller schedule is JSON with `source_url` (http(s) or file),
`as_of`/`effective_date`, `currency` USD, `unit` per million tokens and
`models` mapping model ids to `semantics` (exact supported strings) and
`rates` (USD per million per bucket). Rates must be finite numbers at or
above zero; booleans, negatives, infinities and NaNs invalidate the file.
A dict rate marks TTL-keyed pricing. Claude's native `cache_creation`
5-minute and 1-hour counters are retained separately and must reconcile to
total cache writes. Older sources replay once to enrich accepted rows without
changing finalized usage; contradictory TTL evidence is quarantined. Missing
TTL remains unknown. `long_context_threshold` with optional
`long_context_rates` selects the long tier by input size; unknown input
or a missing long rate for an over-threshold response stays unknown. Long-tier
rates never inherit standard rates for an omitted nonzero component.

Pricing is per response under its native semantics. Codex input includes
cached and output includes reasoning, so priced parts are input minus
cached and output minus reasoning; Claude input excludes cache with
output including thinking; OpenCode prices separate buckets directly. Other
semantics, including unverified Grok billing semantics, stay unpriced.
Every needed bucket must be known; missing rates for nonzero parts,
unknown counters and inconsistent subset rows stay unknown, never zero.
An unknown reasoning split does not block pricing inclusive output when both
parts have the same verified rate; the measured reasoning count stays unknown.
Muse Contributor Free uses its sourced promotional route price of zero, not
the price of a different paid model or a subscription cost allocation.
The harness total is never priced from and counters are never averaged.
`price_scope` returns priced/unpriced response counts, a partial subtotal
of priced responses kept separate from the complete total (present only
when every response prices), per-model priced coverage and unpriced
reasons. Native `cost_usd` has a separate known subtotal, with a complete total only
when every selected response reports cost; subscription quota readings
are account evidence and are never a cost estimate.

## Work phase and activity

`phases` partitions attributed responses without duplication. It uses explicit
user-message `phase`, an exact-turn `capture task-turn --phase` label when supplied,
or the recorded Router stage of a wholly owned dedicated session. Several
stages in one scope produce `mixed`; absent/unknown labels stay `unclassified`.
A turn-level phase labels the entire turn, not an invented transition within it.
An explicit `mixed` label is appropriate when a long turn spans phases.
Shared and unassigned responses remain outside phase-attributed costs.

Each phase exposes native buckets, per-model estimates and recorded tool calls,
MCP results, reads, skill invocations, file changes and failed tool results.
Phases include events of exclusively owned sessions that have no responses.
An MCP result is one whose detail `tool_source` is `mcp`; a result without
`tool_source` keeps the older `mcp.` name rule (Codex). Each counter depends
on one capability (`tool_calls`, `tool_results`, `read_evidence`,
`file_change`, `skill_invocation`) of each contributing session's own native
harness, never of the importer that attributed it (Router). When no
contributor supports it the counter is `null` and `activity_coverage` names it
`unavailable`; when only some do, the measured count stays and is `partial`.
The session-context cell reports the same under
`activity_session_context_coverage`.

An unmeasured session has no responses and either its harness declares
`model_usage` unsupported (Muse), or its usage database is measured separately
from its transcript (Antigravity). It joins the
partition its responses would take (`attributed`, `shared_joint`, and always
`scope`) and every phase its events are labeled into. That total gains
`unmeasured_sessions` and `usage_status`: `unknown` with `null` raw buckets
when the partition has no responses, `lower_bound` when its numbers are a
measured subtotal (mixed semantics keep `by_semantics` only). The phase
estimate then has no complete total. A partition with no unmeasured session
is unchanged, including exact zeros. Task text prints `>=N (lower bound)` and
`; N unmeasured sessions`; publication adds an `unmeasured sessions (N)` row
with unknown buckets. Children whose `parent_session_key` is an owned session
but which the task does not own are `unbound_child_sessions`; a link never
assigns ownership. These activity
observations can overlap and depend on harness coverage. They are not a split
of the token bill: a later model input can include many earlier tool results.
Reasoning and other generated output form a separate dimension inside every
phase. Inclusive output is decomposed only with valid native split counters;
OpenCode's separate counters are added for this denominator. Reasoning share is
reasoning / generated tokens, never reasoning / input-plus-output. Missing
splits stay visible and suppress a complete percentage. Other output includes
code, tool calls and replies, not implementation alone.

## Publication

Rendering is offline and deterministic; posting needs the explicit
`publish` command with a validated target (`owner/name`, positive PR,
6-40 hex commit). Only aggregates leave the machine. Dynamic model, task
and target fields escape table pipes, backticks, HTML and control
characters with newlines collapsed. Candidate, proof, repairs and
corrections render only as public GitHub URLs, owner/name identifiers,
numeric PRs, hex SHAs or fixed hashes; free-form text renders as
withheld. Session summaries carry `scope_kind` session with an explicit
limited-scope note and no acceptance. Repeats update only the
authenticated Observer-owned marker comment; foreign markers are left
alone and duplicates are reported.

## Verifier separation

ccusage is a pinned development cross-check only. Runtime code never imports
or executes it. `tests/test_cli.py` asserts that no runtime module imports
or calls it.

## Chromeria/T3 attribution (`sync --harness t3`)

T3 state is read from a live database copy or snapshot, never written:
`$T3CODE_HOME/userdata/chromeria-v2.sqlite` (default `~/.t3`) opens
read-only when present, else `state.sqlite`, and `sync --source` accepts
an explicit state file. Chromeria seeded the V2 file from `state.sqlite`,
so it also holds the frozen V1 tables; legacy threads keep their V1 ids,
so one read covers both without double counting. The mirror is a full
re-read every sync; workload bindings are durable ledger rows.

- Chromeria V2: thread payload `lineage` gives parent and root; V2 ids
  carry no `sub.` prefix. `pullRequests` snapshots are PR links (a V2
  snapshot replaces the V1 row for the same thread and PR). Each provider
  thread's strong `nativeThreadRef.nativeId` is a native Claude, Codex,
  Grok or OpenCode session of its thread. Each run names its user message;
  its attempts name provider turns, whose `nativeTurnRef` joins the native
  message or turn in that exact harness session. `createdBy=user` from
  `web` or `mobile` is a person; `agent` or `system` is an agent. Missing
  or conflicting identity stays unknown and is counted in actor coverage.
  Older synthetic refs that have no native counterpart stay unmatched.
  Native Claude uuid evidence takes precedence. Legacy copies of V1
  messages (`user` from `server`) are no evidence. No prompt text or hash
  is used for attribution. Prompts classified at import keep their excerpt.
- Usage closure: a finished Claude or Codex provider turn may carry
  `usageClosure` and, for Claude, `nativeResponseIds`. The mirror keeps a
  version 1 closure only as `main_agent_only` with the driver's witness
  (`process_ledger` for Claude, `event_stream` for Codex) and its
  `uncountedCompactions` count, or as `open` with a snake_case reason; any
  other version, state, witness, key or malformed value is no statement.
  Listed response ids must all be distinct native identifiers.
- Rejected rows: every row of a projection table that decides completeness
  (`runs`, `run_attempts`, `provider_turns`, `provider_threads` with their
  native operations and pending background tasks, `subagents`, subagent
  `turn_items` selected by their `type` column, which Chromeria writes with
  the payload in one statement, native segments) is either
  mirrored, out of scope by a named rule (a readable run without `purpose`
  and the rows that belong to it, provider turns without an attempt on a
  provider-native child's provider thread), or recorded in
  `t3_purpose_rejects` with the run, thread and task references it still
  carries. A run whose purpose fails validation is mirrored and also
  rejected. Copies that disagree on a row's identity, a missing table, and a
  reference to a row that does not exist are rejects too.
- Run classes: `t3_seen_runs` records every raw run row with a readable id
  once, per source, with exactly one class, and `t3_source_classes` holds the
  class each run has in its source now. Every refresh first gives every run a
  source path mirrors a current class, including retained paths this code
  has not refreshed (from the runs they mirror), so a mirrored run is never
  read as absent. A refresh inserts a run's recorded
  class once and changes it only to heal an `invalid` record (below); read
  commands never write it. Before a refresh replaces its source's
  rows, the runs the ledger already mirrors are recorded too, so a ledger
  written by 1.7.0 keeps the purpose runs it knew (it never mirrored
  pre-purpose runs, so those are recorded from the first 1.8.0 sync on). The class decides, for a run that
  is present and for one its source has since deleted (Chromeria's thread
  deletion removes runs, subagents and turn items and keeps attempts and
  provider turns):

  | Class | Raw run | Present | Deleted from its source | Rows that name it |
  | --- | --- | --- | --- | --- |
  | `task` | valid single-task purpose | counted for its task | `native_run_deleted` for its task | reach its task |
  | `unscoped` | valid unscoped purpose | no gap for any task | no gap | reach no task |
  | `legacy` | readable, no `purpose` key | out of scope | no gap | reach no task |
  | `invalid` with a task reference | any other run whose scope reference parses | `native_run_invalid` for that task | same | reach that task |
  | `invalid` without one | any other run, including an unreadable payload | `native_run_invalid` for every task of the source | same | reach every task of the source |
  | none (never seen) | a run the ledger never recorded | not applicable | not applicable | reach every task of the source |

  A rejected row reaches a task by its own task reference or through the
  class of the run, or the runs on the thread, it names
  (`native_rows_rejected`); a rejected run row is represented by its class,
  and a run or attempt row whose run id cannot be read names a run in no
  class. Chromeria refuses to change a run's purpose once it exists, so for
  a run present in its source now:
  - A recorded `invalid` run that now parses as `task` or `unscoped` heals to
    that class when it has no stored task reference, or when its reference
    names the task it now parses under. Only the parser can have changed.
  - Any other difference between the recorded and current class or task,
    including an `invalid` run whose reference names another task than it
    now parses under, an `invalid` run that now reads as `legacy`, and a
    `legacy` run that gains a purpose, is a conflict for both tasks, or for
    every task of the source when the recorded `invalid` run has no
    reference (`conflicting_native_run_records`).
  A run absent from its source keeps its recorded class. A deleted run's responses lose their purpose witness and leave
  the task's subtotal; the gap says that run's usage is missing.
- Unsupported providers: a provider thread whose driver is a well-formed
  name Observer cannot read (for example `devReplay`, `acpRegistry`,
  `cursor`) is mirrored. Its runs' provider turns are kept as
  `t3_purpose_unsupported_turns`, and its native operations whose source is
  one of its runs, with the same purpose, as
  `t3_purpose_unsupported_operations`. They join no response, and each run
  with either is a `provider_unsupported` run. A native operation on such a
  driver whose declared purpose disagrees with its run is rejected, tied to
  that run and to the task it declares; one whose run cannot be resolved is
  rejected, tied to its thread.
- Never ran: the refresh decides from raw rows before validation whether a
  run never ran: terminal, an explicit null `startedAt`, an active attempt
  that is null or one of its attempts, and every attempt with a null
  `startedAt`, no named turn and no turn that references it. An unreadable
  row, or a turn naming an attempt with no row, proves nothing for any run
  of the source.
- Codex compaction: one native compaction writes a `compacted` record,
  whose event keeps the native response and turn, and a `ContextCompaction`
  marker tagged with the same turn. A closed turn's compactions must each
  name a joined response and must number what the closure states; a
  compaction no turn can own leaves the session's closed turns unresolved.

- Turn origin: `thread.turn-start-requested` `actor_kind` (`client` human,
  `server` dispatch) joins the native Claude user-message uuid through
  `projection_turns`. A listed Claude `sdk` prompt is `genuine` on client
  turns and `synthetic` on server turns, at import and by backfill
  (backfilled rows gain their turn but no excerpt). Scaffolding, command
  and interrupt verdicts fail closed; unlisted records (typed prompts,
  Router `sdk-cli` workers) never move; unknown stays unknown.
- Legacy thread trees: `sub.<parent>.<suffix>` ids (nesting allowed) group under
  their root. Each linked PR or Issue becomes one task (on github.com,
  `owner/repo#N`; elsewhere, `host/owner/repo/issue#N` or `host/owner/repo/pr#N`)
  (`origin='t3'`); every ledger session in the tree (cursor sessions plus
  Claude subagent children plus rotated sessions found by turn uuid) binds
  whole to every tree task as historical session context. A thread link alone cannot place a response.
  For new Claude or Codex events, the importer can observe the forge,
  repository and branch of a checkout named by a tool path. Reports join
  those observations to individual responses and list matching PR heads in
  `legacy_checkout_observations`. A path can change owners before its first
  import. These observations establish which checkout Observer saw at sync.
  Billing requires independent evidence of the response's owner.
  Whole-session sharing from links stays visible outside the outcome cost.
  Ghostty bodies and unknown cursor shapes are skipped.
- Outcomes come from the PR snapshot (`merged` completes); exit codes are
  never read.
- Spawns and messages: every `sub.` thread in `projection_threads` records
  its parent, depth (count of `sub.` levels) and creation time. Every
  `user` message whose first line is Chromeria's
  `[Message from <title> (thread <id>)]` records sender id, target thread
  and time; Chromeria adds that line only when the target is not the
  sender's child. V2 children record their lineage parent and depth; a V2
  agent message with a `senderThreadId` into a thread that is not the
  sender's child records the same fields. `thread-misuse` reads these two
  tables only and follows the recorded parents for chains.

## Antigravity (`sync --harness antigravity`)

A conversation database under `conversations/` and a transcript under
`brain/<conversationId>/.system_generated/logs/` share the session key
`antigravity:<conversationId>`. An explicit `--root` selects a Gemini home.
Default discovery also reads Chromeria's per-instance `antigravity-acp`
directories under `$T3CODE_HOME/{userdata,dev}/providers/antigravity/`.
The full transcript takes precedence over its compact sibling.

Each explicit user input opens a turn. A planner step supplies assistant text
and ordered tool calls. Observer stores the privacy-filtered assistant excerpt,
argument fingerprints and recognized path or command targets. `event show` reads content from the transcript
on demand. A step with an unsupported shape appears in `import_errors`.
Turn completion and tool results remain unknown.

Database usage follows Chromeria's protobuf decoder. Primary and retry
measurements keep their own model. Rows sharing native response aliases count
once, including aliases linked by a third row. Each counter takes the maximum
across copies. Without an alias, the conversation, table, row index and retry
slot identify a measurement. Field 2 is uncached input. Output is the larger
of field 3 and fields 9 plus 10, with reasoning already included. A transcript
alone provides no measured consumption. A strong Chromeria Antigravity thread
reference binds the corresponding session.

## Muse (`sync --harness muse`)

Default root `~/.local/share/muse/sessions`: each
`YYYY/MM/DD/<session id>/session.jsonl` and its internal child logs at
`<session dir>/subagent/<child id>/session.jsonl`, read-only. Frames carry
`payload_type`, `schema_version`, native `sequence`, frame `id`,
`recorded_at` (microseconds) and `stream.id` (the session id).

- A changed file is parsed whole (complete lines only), then each event is
  written with its final values (`reconcile=True`). No join state is kept.
  Event `ordinal_num` is native `sequence`; import errors use line numbers.
- One native call is one `tool_call` and at most one `tool_result`, keyed by
  `call_id`. The terminal `tool_batch` effect gives `ok`/`error`; the
  committed result gives `size_bytes` as UTF-8 bytes. Either may be missing
  and stays NULL. Effects never add calls.
- `read_file` also writes a `read` attempt with its path and the result
  status; `read_skill` writes one `skill_invoke`. `skill_read_observed`
  adds nothing.
- `tool_source` is a session-level rule: in the session's
  `mcp_tool_identity_catalog` (one server and raw tool) is `mcp`; in the
  active toolset and in no catalog is `builtin`; otherwise `unknown`.
- Run frames (`payload.kind=run`) only: `turn_started` and `turn_ended` keyed
  by their frame ids, turn `muse:<run id>` (the id Chromeria's
  `nativeTurnRef` carries). Internal `kind=task` frames are skipped.
- A child link writes `subagent_spawned` and the child session row
  (`parent_session_key`, role `subagent`). A child log takes its parent only
  from its own `<parent>/subagent/<child>/` location when the directory
  matches its `stream.id`; a mismatch is an `identity_conflict`. Record-supplied
  log paths are never opened or stored. A linked child with no backing source
  reads `ledger_only` (`no_source`) in `sessions availability`.
- Consumed variants (catalog, session metadata, opened, branch and end,
  effect started and terminal, and the listed `kind=run` events) need
  `schema_version` and `payload_schema_version` 1, else `unsupported_schema`.
  A run frame whose `event.kind` is not a string, or a terminal without an
  outcome `kind` string, is a `schema_error`; a call or result batch with any
  item lacking its `call_id`/`name` or `tool_call_id` is a `missing_id` and is
  rejected whole, keeping none of its items; that terminal's result keeps
  an unknown status. Each bad record is quarantined alone at its line number
  with key names only: it neither sets the session identity nor widens the
  session span, and the rest of the file still imports. Unconsumed
  kinds (the envelope, `kind=task`, usage) are skipped silently. Prompts, result
  text, outcome reasons, hooks, memory and usage are never stored.
- T3 maps `driver: muse` strong `nativeThreadRef` to `muse:<native id>`.

## Codex model context across imports

Each source preserves the native model/effort context at its imported byte
offset. An append resumes that context; deferred fallback usage preserves the
context at each record, including model changes. Older sources, or offsets
advanced by an older reader, replay once in place to repair model metadata
without deleting ownership or adding response counters. Unchanged sources then
retain the fast path. No model is inferred when native context is absent.
