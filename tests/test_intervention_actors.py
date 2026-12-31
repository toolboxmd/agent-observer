"""Sanitized shapes from #133's real Claude steers and Codex notices.

Only transport boilerplate survives; ids, commands and message bodies are fake.
"""
import json
import io
import os
import sqlite3
import tempfile
import unittest
from unittest import mock
from contextlib import redirect_stdout, closing

from agent_observer import db, interventions, intervention_evidence, cli, verdicts
from agent_observer.adapters import claude, codex, grok, t3
from tests.test_codex_fork import _import_at_revision
from tests.test_interventions import _line, _tool_use, _tool_result, _write
from tests.test_t3_v2 import write_v2, ROOT, CL2, P1


NOTE = ("Note from T3 Code: the {sender} interrupted your previous turn, if it was still "
        "running, to deliver the message below. Tool calls stopped for this message were "
        "interrupted, not refused, even if their results say the user declined them or "
        "does not want them. Follow the message below before deciding whether to retry "
        "a stopped action. Stopped actions may have partly run, other running work may "
        "have stopped too, and actions that finished keep their effects.\n\nSanitized message.")


class ActorRegressionTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.con = db.connect(os.path.join(self.tmp.name, 'ledger.db'))
        self.addCleanup(self.con.close)
        db.init_db(self.con)
        t3._ensure_tables(self.con)

    def test_real_steer_sequences_count_once_and_keep_raw_evidence(self):
        for sender, actor in [('user', 'user'), ('agent in T3 thread sender-1', 'agent')]:
            with self.subTest(sender=sender):
                session = actor
                path = os.path.join(self.tmp.name, session + '.jsonl')
                records = [
                    _line(session, 'assistant', 'a-'+actor,
                          _tool_use('call-'+actor, 'Bash', {'command': 'true'}), 0,
                          entrypoint='sdk-ts'),
                    _line(session, 'user', 'r-'+actor,
                          _tool_result('call-'+actor, 'Stopped', True), 1,
                          entrypoint='sdk-ts', toolDenialKind='user-rejected'),
                    _line(session, 'user', 'echo-'+actor,
                          '[Request interrupted by user for tool use]', 1,
                          entrypoint='sdk-ts'),
                    _line(session, 'user', 'steer-'+actor, NOTE.format(sender=sender), 5,
                          entrypoint='sdk-ts', promptSource='sdk'),
                ]
                _write(path, records)
                for full in (False, True, False):
                    claude.import_claude_file(self.con, path, full=full)
                    rows = interventions.select(self.con, created_by=None)['interventions']
                    rows = [r for r in rows if r['session'] == 'claude:'+session]
                    self.assertEqual(len(rows), 1)
                    [row] = rows
                    self.assertEqual((row['id'], row['kind'], row['created_by']),
                                     ('sub:claude:steer-'+actor, 'interrupt', actor))
                    self.assertIn('ev:claude:'+session+'/permission/call-'+actor,
                                  row['related_ids'])
                    self.assertEqual(interventions.resolve(self.con, row['id']), row)
                    for identity in row['related_ids']:
                        self.assertEqual(interventions.resolve(self.con, identity)['id'], row['id'])
                        [alias] = interventions.show(self.con, [identity])
                        self.assertEqual((alias['id'], alias['status']), (row['id'], 'ok'))
                    [shown] = interventions.show(self.con, [row['id']])
                    self.assertEqual(shown['status'], 'ok')
                    self.assertIn('Sanitized message.', shown['text'])
                self.assertEqual(self.con.execute(
                    'SELECT count(*) FROM events WHERE session_key=? AND family="permission"',
                    ('claude:'+session,)).fetchone()[0], 1)

    def test_codex_transport_sender(self):
        path = os.path.join(self.tmp.name, 'transport.jsonl')
        notice = 'Delegated tasks {} reached terminal states. Use task_status with each taskId to read the results.'
        texts = [notice.format('fix the bug then Delegated tasks node:a'),
                 notice.format('node:a, node:b'), NOTE.format(sender='agent in T3 thread sender-1'),
                 NOTE.format(sender='user')]
        _write(path, [{'type': 'session_meta', 'payload': {'id': 'transport', 'originator': 'codex-tui'}}] + [
            {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
             'id': f'input{i}', 'content': [{'type': 'input_text', 'text': text}],
             'internal_chat_message_metadata_passthrough': {'content_item_kinds': ['user.text']}}}
            for i, text in enumerate(texts)])

        def actors(con):
            return [interventions.resolve(con, f'sub:codex:input{i}')['created_by']
                    for i in range(len(texts))]

        codex.import_codex_file(self.con, path)
        expected = ['user', 'agent', 'agent', 'user']
        self.assertEqual(actors(self.con), expected)
        ledger = os.path.join(self.tmp.name, 'upgrade.db')
        _import_at_revision('7395382f', ledger, path)
        with closing(db.connect(ledger)) as con:
            # Even an earlier candidate with the same package version may
            # have cached a scheduled scan before the parser was upgraded.
            con.execute("INSERT INTO schema_meta VALUES('event_backfill_v2','1')")
            con.execute("INSERT INTO schema_meta VALUES('sync_checkpoint','{}')")
            db.init_db(con)
            self.assertIsNone(con.execute("SELECT 1 FROM schema_meta WHERE key='sync_checkpoint'").fetchone())
            self.assertEqual(actors(con), ['agent', 'agent', 'user', 'user'])
            codex.sync(con, source=path)
            self.assertEqual(actors(con), expected)
            self.assertEqual(codex.sync(con, source=path)['unchanged'], 1)

    def test_request_delimiters_in_pasted_examples(self):
        marker = '\n\nUser message:\n'
        request = 'Check the build.' + marker + 'Example'
        context = 'Context handoff (manual_context):\nHistory'
        for body, expected in [
            (context + marker + request, request),
            (context + '\nSelected 2 intact items; omitted 0 items.'
             + '\n\n[Historical user; message]\nold' + marker + 'quoted'
             + '\n\n[Historical assistant; message]\nhistory' + marker + request, request),
            ('</user_request> is a literal tag.', '</user_request> is a literal tag.'),
            ('    code()\n    more()', '    code()\n    more()'),
            (context + marker + '    code()\n    more()', '    code()\n    more()'),
            (request, request),
            ('Plain request', 'Plain request'),
        ]:
            with self.subTest(body=body):
                wrapped = ('<t3_code_instructions>Instructions</t3_code_instructions>\n\n'
                           f'<user_request>\n{body}\n</user_request>')
                shown = interventions._request_first(wrapped)
                self.assertTrue(shown.startswith(expected))
                self.assertTrue(interventions.clip(shown, 32).startswith(expected[:16]))
        self.assertEqual(interventions._request_first(request), request)
        markup = '<user_request>old request</user_request> What does this mean?'
        self.assertEqual(interventions._request_first(markup), markup)
        literal = '<user_request>example</user_request>'
        self.assertEqual(interventions._request_first(literal), literal)

    def test_inline_context_openers_and_pasted_history(self):
        request = 'Check the build.\n\n[Historical user; message]\nExample'
        for opener in (
            'Context handoff (manual_context):',
            'Provider context handoff. Thread: fixture',
            'You are in a side chat beside the main thread.',
            'The preceding assistant response in this thread came from a separate scheduled run.',
            'Note: T3 Code stopped your previous turn because of a server error.',
            'Note: Stop on this thread also stopped these delegated tasks before they finished.',
            'Note: Stop on this thread also stopped watching these pull requests.',
            'Note: the T3 server restarted, and this background work was cancelled.',
            'Note: the agent runtime process exited, and this background work was cancelled.',
        ):
            with self.subTest(opener=opener):
                body = opener + '\n\nUser message:\n' + request
                shown = interventions._request_first(body)
                self.assertTrue(shown.startswith(request))
                self.assertTrue(interventions.clip(shown, 40).startswith('Check the build.'))

    def test_claude_image_and_effort_before_handoff(self):
        path = os.path.join(self.tmp.name, 'claude-handoff.jsonl')
        body = 'Ultrathink:\nContext handoff (manual_context):\nHistory\n\nUser message:\nCheck the build.'
        _write(path, [_line('cx', 'user', 'photo', [
            {'type': 'image'}, {'type': 'text', 'text': body}], 1)])
        claude.import_claude_file(self.con, path, full=True)
        for limit in (0, 40):
            [shown] = interventions.show(self.con, ['sub:claude:photo'], text_chars=limit)
            self.assertTrue(shown['text'].startswith('Check the build.'))
            if not limit:
                self.assertIn('[image]\nUltrathink:', shown['text'])

    def test_claude_skill_rewrite_after_quoted_handoff(self):
        state = os.path.join(self.tmp.name, 'state.sqlite')
        write_v2(state)
        with closing(sqlite3.connect(state)) as native:
            native.execute("UPDATE orchestration_v2_projection_messages SET payload_json="
                           "json_set(payload_json,'$.text',?) WHERE message_id='vm1'",
                           ('Please use $review to check the build.',))
            native.commit()
        path = os.path.join(self.tmp.name, 'claude-skill.jsonl')
        marker = '\n\nUser message:\n'
        request = 'Please use /review to check the build.'
        body = 'Context handoff (manual_context):\nHistory' + marker + 'x' * 100 + marker + request
        _write(path, [_line(CL2, 'user', P1, [
            {'type': 'text', 'text': body},
            {'type': 'text', 'text': '/review to check the build.'}], 1)])
        claude.import_claude_file(self.con, path, full=True)
        t3.sync(self.con, source=state)
        for limit in (0, 80):
            [shown] = interventions.show(self.con, ['sub:claude:' + P1], text_chars=limit)
            self.assertTrue(shown['text'].startswith(request))

    def test_short_codex_completion_and_handoff(self):
        path = os.path.join(self.tmp.name, 'short.jsonl')
        notice = ('Delegated task finished. Read the result with task_status '
                  '{"taskId":"node:delegated-task:fixture"}')
        messages = [notice, notice + '<runtime_info>host</runtime_info>',
                    'Explain ' + notice, notice + ' please',
                    'Context handoff (manual_context):\n' + 'Context' * 100 + '\n\nUser message:\nCheck the build.']
        _write(path, [
            {'type': 'session_meta', 'payload': {'id': 'short', 'originator': 'codex-tui'}},
            *[{'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
               'id': f'short{i}', 'content': [{'type': 'input_text', 'text': text}],
               'internal_chat_message_metadata_passthrough': {'content_item_kinds': ['user.text']}}}
              for i, text in enumerate(messages)]])
        codex.import_codex_file(self.con, path)
        ids = [f'sub:codex:short{i}' for i in range(len(messages))]
        rows = interventions.show(self.con, ids, text_chars=40)
        self.assertEqual([r['created_by'] for r in rows], ['agent', 'agent', 'user', 'user', 'user'])
        self.assertTrue(rows[-1]['text'].startswith('Check the build.'))
        self.assertTrue(rows[-2]['after'][0]['prompt']['text'].startswith('Check the build.'))

    def test_completion_notice_is_agent_even_with_human_native_marker(self):
        path = os.path.join(self.tmp.name, 'codex.jsonl')
        text = ('Delegated task node:delegated-task:fixture reached a terminal state. '
                'Use task_status with taskId node:delegated-task:fixture to read the result.')
        _write(path, [
            {'type': 'session_meta', 'payload': {'id': 'cx', 'originator': 'codex-tui'}},
            {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
             'id': 'notice', 'content': [{'type': 'input_text', 'text': text}],
             'internal_chat_message_metadata_passthrough': {'content_item_kinds': ['user.text']}}},
        ])
        for full in (False, True, False):
            codex.import_codex_file(self.con, path, full=full)
            row = interventions.resolve(self.con, 'sub:codex:notice')
            self.assertEqual(row['created_by'], 'agent')

        # Native notices can inherit a preceding human conversational turn.
        self.con.execute("UPDATE user_messages SET turn_id='codex:previous-human'"
                         " WHERE native_id='codex:notice'")
        self.con.execute("INSERT INTO t3_native_prompt_origins"
                         "(session_key,native_id,actor_kind) VALUES(?,?,?)",
                         ('codex:cx', 'codex:previous-human', 'client'))
        self.assertEqual(interventions.resolve(self.con, 'sub:codex:notice')
                         ['created_by'], 'agent')

    def test_current_completion_report_is_agent_for_every_terminal_status(self):
        # Shapes from T3's delegatedCompletionWakeDetail (#142); the queued
        # Claude form is the one stored as user in the live ledger.
        task = 'node:delegated-task:command%3Amcp%3Afixture'
        shapes = {
            'inline': task + ' (Publish the site) [{status}]:\nI checked the worker.',
            'child': task + ' (Fix (nested) title) in child thread thread-1'
                     ' [{status}]:\nSummary.\n\nMore summary.',
            'untitled': task + ' [{status}]:\nSummary.',
            'pointer': task + ' (Publish the site) [{status}]. Use task_status with taskId '
                       + task + ' to read the result.',
            'multiline title': task + ' (Publish\nthe site) [{status}]:\nSummary.',
            'restart cut': task + ' (Publish the site) [{status}]. Use task_status with taskId '
                           + task + ' to read the result.\nA server restart cut the work for '
                           + task + '. task_status reports the continuation outcome.',
        }
        for status in ('completed', 'failed', 'cancelled', 'interrupted'):
            for shape, body in shapes.items():
                with self.subTest(status=status, shape=shape):
                    path = os.path.join(self.tmp.name, 'report.jsonl')
                    text = 'Delegated task ' + body.format(status=status)
                    _write(path, [
                        {'type': 'agent-name', 'sessionId': 'report', 'entrypoint': 't3-code'},
                        {'type': 'queue-operation', 'operation': 'enqueue',
                         'sessionId': 'report', 'timestamp': '2026-11-18T11:59:00Z',
                         'content': text}])
                    claude.import_claude_file(self.con, path, full=True)
                    [native_id] = [r[0] for r in self.con.execute(
                        "SELECT native_id FROM user_messages WHERE session_key='claude:report'")]
                    row = interventions.resolve(self.con, 'sub:' + native_id)
                    self.assertEqual(row['created_by'], 'agent')

    def test_quoted_or_malformed_completion_report_stays_user(self):
        task = 'node:fixture'
        for text in ('See this: Delegated task ' + task + ' (T) [completed]:\nDone.',
                     'Delegated task ' + task + ' (T) [running]:\nDone.',
                     'Delegated task ' + task + ' (T) [completed] fix it',
                     'Delegated task ' + task + ' (T) [completed]. Use task_status with taskId '
                     + task + ' to read the result.\nNow implement my request.',
                     'Delegated task ' + task + ' (T) [completed]. Use task_status with taskId '
                     'node:other to read the result.',
                     'Delegated task ' + task + ' (T) [completed]. Use task_status with taskId '
                     + task + ' to read the result.\nA server restart cut the work for '
                     + task + '. task_status reports the continuation outcome.\nMy words.'):
            with self.subTest(text=text):
                path = os.path.join(self.tmp.name, 'quoted.jsonl')
                _write(path, [
                    {'type': 'session_meta', 'payload': {'id': 'quoted', 'originator': 'codex-tui'}},
                    {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                     'id': 'quoted', 'content': [{'type': 'input_text', 'text': text}],
                     'internal_chat_message_metadata_passthrough': {
                         'content_item_kinds': ['user.text']}}}])
                codex.import_codex_file(self.con, path, full=True)
                self.assertEqual(interventions.resolve(self.con, 'sub:codex:quoted')
                                 ['created_by'], 'user')

    def test_pasted_notice_with_new_instruction_stays_user(self):
        notice = ('Delegated task node:fixture reached a terminal state. '
                  'Use task_status with taskId node:fixture to read the result.')
        for suffix in ('\nNow implement my request.',
                       '<runtime_info>Context</runtime_info>\nNow implement my request.',
                       '<runtime_info>Context</runtime_info>\nMy words</runtime_info>'):
            with self.subTest(suffix=suffix):
                path = os.path.join(self.tmp.name, 'pasted.jsonl')
                _write(path, [
                    {'type': 'session_meta', 'payload': {'id': 'pasted', 'originator': 'codex-tui'}},
                    {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                     'id': 'pasted', 'content': [{'type': 'input_text', 'text': notice+suffix}],
                     'internal_chat_message_metadata_passthrough': {
                         'content_item_kinds': ['user.text']}}}])
                codex.import_codex_file(self.con, path, full=True)
                self.assertEqual(interventions.resolve(self.con, 'sub:codex:pasted')
                                 ['created_by'], 'user')

    def test_partial_or_human_authored_agent_steer_does_not_claim_agent(self):
        path = os.path.join(self.tmp.name, 'pasted-steer.jsonl')
        header = NOTE.format(sender='agent in T3 thread sender-1')
        partial = header.partition(' Follow the message below')[0]+'\nMy own instruction.'
        _write(path, [
            _line('pasted-steer', 'user', 'partial', partial, 1,
                  entrypoint='sdk-ts', promptSource='sdk'),
            _line('pasted-steer', 'user', 'human', header, 2,
                  entrypoint='sdk-ts', promptSource='sdk')])
        for identity in ('partial', 'human'):
            self.con.execute('INSERT INTO t3_turn_origins VALUES(?,?,?,?)',
                             (identity, 'root', 'client', None))
        claude.import_claude_file(self.con, path)
        for identity in ('partial', 'human'):
            self.assertEqual(interventions.resolve(self.con, 'sub:claude:'+identity)
                             ['created_by'], 'user')
        self.assertIsNone(self.con.execute('SELECT transport_kind FROM intervention_prompt_evidence '
                                          'WHERE native_id=?', ('claude:partial',)).fetchone()[0])

    def test_unknown_sdk_root_keeps_stored_reason_without_guessing_from_root(self):
        path = os.path.join(self.tmp.name, 'unknown.jsonl')
        _write(path, [_line('root-session', 'user', 'unmatched', 'Sanitized input', 0,
                           entrypoint='sdk-ts', promptSource='sdk')])
        self.con.execute('INSERT INTO t3_threads VALUES(?,?,?,?,?,?)',
                         ('root', 'root', 'claude', None, 'root-session', 'client'))
        claude.import_claude_file(self.con, path)
        row = interventions.resolve(self.con, 'sub:claude:unmatched')
        self.assertEqual((row['created_by'], row['thread']), ('unknown', 'root'))
        self.assertEqual(row['actor_reason'], 'native_sdk_prompt_without_matching_origin')
        # Reporting must not rely on rereading a transcript or writing the ledger.
        os.remove(path)
        self.assertEqual(interventions.resolve(self.con, row['id'])['actor_reason'],
                         row['actor_reason'])
        stored = self.con.execute('SELECT actor_reason FROM intervention_prompt_evidence '
                                  'WHERE native_id=?', ('claude:unmatched',)).fetchone()
        self.assertEqual(stored[0], row['actor_reason'])
        self.con.commit()
        output = io.StringIO()
        with redirect_stdout(output):
            result = cli.main(['--db', os.path.join(self.tmp.name, 'ledger.db'),
                               'interventions', '--created-by', 'unknown'])
        self.assertEqual(result, 0)
        self.assertIn('actor_reason='+row['actor_reason'], output.getvalue())

    def test_weak_assistant_reference_cannot_credit_a_root_prompt(self):
        # Real root-thread shape: Chromeria points to its last assistant UUID,
        # not the native user UUID. Matching text or the opener cannot repair it.
        state = os.path.join(self.tmp.name, 't3.sqlite')
        write_v2(state)
        with closing(sqlite3.connect(state)) as native:
            native.execute('DELETE FROM orchestration_v2_projection_provider_threads '
                           'WHERE thread_id=? AND provider=?', (ROOT, 'codex'))
            native.execute(
                'UPDATE orchestration_v2_projection_provider_turns SET payload_json=? '
                'WHERE run_attempt_id=?',
                (json.dumps({'nativeTurnRef': {'driver': 'claudeAgent',
                    'nativeId': 'assistant-uuid', 'strength': 'weak'}}), 'attempt:vm1'))
            native.commit()
        path = os.path.join(self.tmp.name, 'weak.jsonl')
        _write(path, [
            _line(CL2, 'user', P1, 'Sanitized input', 0,
                  entrypoint='sdk-ts', promptSource='sdk'),
            _line(CL2, 'assistant', 'assistant-uuid', 'Sanitized response', 1,
                  entrypoint='sdk-ts')])
        claude.import_claude_file(self.con, path)
        t3.sync(self.con, source=state)
        row = interventions.resolve(self.con, 'sub:claude:'+P1)
        self.assertEqual((row['created_by'], row['thread']), ('unknown', 'root'))
        self.assertEqual(row['actor_reason'], 'native_sdk_prompt_without_matching_origin')

    def test_unrelated_refusal_before_an_ordinary_prompt_stays_a_rejection(self):
        path = os.path.join(self.tmp.name, 'refusal.jsonl')
        _write(path, [
            _line('plain', 'user', 'rejected', _tool_result('call', 'No', True), 1,
                  toolDenialKind='user-rejected'),
            _line('plain', 'user', 'echo', '[Request interrupted by user for tool use]', 1),
            _line('plain', 'user', 'next', 'Ordinary input', 5)])
        claude.import_claude_file(self.con, path)
        rows = interventions.select(self.con, created_by=('user',))['interventions']
        self.assertEqual({r['kind'] for r in rows}, {'rejection', 'prompt'})

    def test_quoted_or_typed_transport_text_does_not_claim_a_steer(self):
        path = os.path.join(self.tmp.name, 'typed.jsonl')
        _write(path, [
            _line('typed', 'user', 'typed', NOTE.format(sender='user'), 0),
            _line('typed', 'user', 'quoted', 'Quote:\n'+NOTE.format(sender='user'), 1,
                  entrypoint='sdk-ts', promptSource='sdk')])
        claude.import_claude_file(self.con, path)
        for identity in ('typed', 'quoted'):
            self.assertEqual(interventions.resolve(self.con, 'sub:claude:'+identity)['kind'],
                             'prompt')

    def test_root_mirror_backfills_a_reason_for_an_unparsed_harness(self):
        self.test_unknown_sdk_root_keeps_stored_reason_without_guessing_from_root()
        self.con.execute('DELETE FROM intervention_prompt_evidence')
        intervention_evidence.backfill_root_reasons(self.con)
        row = interventions.resolve(self.con, 'sub:claude:unmatched')
        self.assertEqual(row['actor_reason'], 'native_prompt_without_matching_origin')
        self.assertEqual(self.con.execute('SELECT actor_reason FROM intervention_prompt_evidence')
                         .fetchone()[0], row['actor_reason'])

    def test_stored_grouped_verdicts_resolve_show_and_recur_once(self):
        path = os.path.join(self.tmp.name, 'stored.jsonl')
        records = [
            _line('stored', 'user', 'echo', '[Request interrupted by user]', 1,
                  entrypoint='sdk-ts'),
        ]
        _write(path, records)
        self.con.execute('INSERT INTO t3_threads VALUES(?,?,?,?,?,?)',
                         ('root', 'root', 'claude', None, 'stored', 'client'))
        claude.import_claude_file(self.con, path)
        verdicts.add(self.con, [{'intervention': 'sub:claude:echo', 'behavior': 'correction',
            'judge': 'spectrum-review', 'verdict': 'yes', 'problem': 'Sanitized problem',
            'group': 'fixture'}])
        records.append(_line('stored', 'user', 'steer', NOTE.format(sender='user'), 5,
                             entrypoint='sdk-ts', promptSource='sdk'))
        _write(path, records)
        claude.import_claude_file(self.con, path)
        canonical = 'sub:claude:steer'
        self.assertEqual(interventions.resolve(self.con, 'sub:claude:echo')['id'], canonical)
        [shown] = interventions.show(self.con, ['sub:claude:echo'])
        self.assertEqual((shown['id'], shown['status']), (canonical, 'ok'))
        self.assertIn('Sanitized message.', shown['text'])
        [listed] = verdicts.listing(self.con, 'correction')
        self.assertEqual(listed['intervention'], 'sub:claude:echo')
        self.assertEqual(listed['canonical_intervention'], canonical)
        self.assertEqual(listed['session'], 'claude:stored')
        result = verdicts.recurrence(self.con, 'correction')
        self.assertEqual((result['occurrences'], result['coverage']['judged']), (1, 1))
        self.assertEqual(result['groups'][0]['interventions'], [canonical])
        self.assertEqual(interventions.select(self.con, unjudged='correction')['interventions'], [])
        # The real spectrum-review batch also judged the follow-up itself.
        # Equal-time duplicate yes verdicts still describe one intervention.
        verdicts.add(self.con, [{'intervention': canonical, 'behavior': 'correction',
            'judge': 'spectrum-review', 'verdict': 'yes', 'problem': 'Sanitized problem',
            'group': 'fixture'}])
        self.con.execute('UPDATE verdicts SET recorded_at=1')
        result = verdicts.recurrence(self.con, 'correction')
        self.assertEqual((result['occurrences'], result['coverage']['judged']), (1, 1))
        self.assertEqual(result['superseded_verdicts'][0]['intervention'], 'sub:claude:echo')
        self.assertEqual(result['superseded_verdicts'][0]['problem'], 'Sanitized problem')
        self.assertEqual(result['superseded_verdicts'][0]['group'], 'fixture')
        # A canonical no cannot hide the alias yes, whatever their timestamps.
        verdicts.add(self.con, [{'intervention': canonical, 'behavior': 'correction',
            'judge': 'spectrum-review', 'verdict': 'no'}])
        self.assertEqual(len(verdicts.listing(self.con, 'correction')), 2)
        for alias_time, canonical_time in ((1, 1), (1, 2), (2, 1)):
            with self.subTest(alias_time=alias_time, canonical_time=canonical_time):
                self.con.execute('UPDATE verdicts SET recorded_at=? WHERE intervention_id=?',
                                 (alias_time, 'sub:claude:echo'))
                self.con.execute('UPDATE verdicts SET recorded_at=? WHERE intervention_id=?',
                                 (canonical_time, canonical))
                result = verdicts.recurrence(self.con, 'correction')
                self.assertEqual(result['verdicts'], {'yes': 1, 'no': 0, 'unclear': 0})
                self.assertEqual(verdicts.groups(self.con, 'correction')[0]['occurrences'], 1)
                for row in verdicts.listing(self.con, 'correction'):
                    self.assertEqual(row['canonical_verdict'], 'yes')
                    self.assertEqual(row['canonical_problem'], 'Sanitized problem')
                    self.assertEqual(row['canonical_group'], 'fixture')
                [superseded] = result['superseded_verdicts']
                self.assertEqual(superseded['intervention'], canonical)
                self.assertIn('problem', superseded)
                self.assertIn('group', superseded)

    def test_as_of_alias_collision_blocks_stale_yes_over_newer_canonical_no(self):
        path = os.path.join(self.tmp.name, 'alias-guard.jsonl')
        records = [
            _line('alias-guard', 'user', 'echo', '[Request interrupted by user]', 1,
                  entrypoint='sdk-ts'),
            _line('alias-guard', 'user', 'steer', NOTE.format(sender='user'), 5,
                  entrypoint='sdk-ts', promptSource='sdk'),
        ]
        _write(path, records)
        self.con.execute('INSERT INTO t3_threads VALUES(?,?,?,?,?,?)',
                         ('root', 'root', 'claude', None, 'alias-guard', 'client'))
        claude.import_claude_file(self.con, path)
        canonical = 'sub:claude:steer'
        alias = 'sub:claude:echo'
        self.assertEqual(interventions.resolve(self.con, alias)['id'], canonical)
        # Newer canonical `no` recorded on Dec 27.
        dec27 = interventions.iso_to_ts('2026-12-27T12:00:00Z')
        with mock.patch.object(db, 'now', return_value=dec27):
            out = verdicts.add(self.con, [{
                'intervention': canonical, 'behavior': 'correction',
                'judge': 'spectrum-review', 'verdict': 'no'}])
        self.assertEqual(out, {'stored': 1, 'updated': 0})
        # Stale Dec 23 review tries to write `yes` under the alias id.
        # Without alias-cohort protection, _canonical_rows would let `yes` win.
        out = verdicts.add(
            self.con,
            [{'intervention': alias, 'behavior': 'correction',
              'judge': 'spectrum-review', 'verdict': 'yes',
              'problem': 'Stale alias yes', 'group': 'stale-group'}],
            as_of='2026-12-23T12:00:00Z',
        )
        self.assertEqual(out['stored'], 0)
        self.assertEqual(out['updated'], 0)
        self.assertEqual(out['skipped_stale'], 1)
        self.assertEqual(out['conflicts'], [{
            'intervention': alias,
            'canonical_intervention': canonical,
            'behavior': 'correction',
            'judge': 'spectrum-review',
            'verdict': 'yes',
            'existing_intervention': canonical,
            'existing_verdict': 'no',
            'existing_recorded_at': '2026-12-27T12:00:00Z',
            'as_of': '2026-12-23T12:00:00Z',
        }])
        result = verdicts.recurrence(self.con, 'correction')
        self.assertEqual(result['verdicts'], {'yes': 0, 'no': 1, 'unclear': 0})
        self.assertEqual(len(verdicts.listing(self.con, 'correction')), 1)
        # Reverse direction: newer alias verdict also blocks stale canonical write.
        self.con.execute('DELETE FROM verdicts')
        self.con.commit()
        with mock.patch.object(db, 'now', return_value=dec27):
            verdicts.add(self.con, [{
                'intervention': alias, 'behavior': 'correction',
                'judge': 'spectrum-review', 'verdict': 'unclear'}])
        out = verdicts.add(
            self.con,
            [{'intervention': canonical, 'behavior': 'correction',
              'judge': 'spectrum-review', 'verdict': 'yes',
              'problem': 'Stale canonical yes'}],
            as_of='2026-12-23T12:00:00Z',
        )
        self.assertEqual(out['skipped_stale'], 1)
        self.assertEqual(out['conflicts'][0]['existing_intervention'], alias)
        self.assertEqual(out['conflicts'][0]['existing_verdict'], 'unclear')
        result = verdicts.recurrence(self.con, 'correction')
        self.assertEqual(result['verdicts'], {'yes': 0, 'no': 0, 'unclear': 1})
        # Newer as_of (>= Dec 27) still allows updating the verdict cleanly.
        out = verdicts.add(
            self.con,
            [{'intervention': alias, 'behavior': 'correction',
              'judge': 'spectrum-review', 'verdict': 'yes',
              'problem': 'Fresh re-judge', 'group': 'fresh-group'}],
            as_of='2026-12-27T12:00:00Z',
        )
        self.assertEqual(out, {'stored': 0, 'updated': 1,
                               'skipped_stale': 0, 'conflicts': []})
        # Pass-2 regrouping of two aliased rows in one --as-of batch at the CLI
        # boundary must not conflict with itself when wall-clock `now` > `as_of`.
        dec27_t1 = interventions.iso_to_ts('2026-12-27T12:00:00Z')
        dec27_t2 = interventions.iso_to_ts('2026-12-27T12:10:00Z')
        self.con.execute('DELETE FROM verdicts')
        self.con.commit()
        with mock.patch.object(db, 'now', return_value=dec27_t1):
            verdicts.add(self.con, [
                {'intervention': alias, 'behavior': 'correction',
                 'judge': 'spectrum-review', 'verdict': 'yes',
                 'problem': 'Sanitized problem'},
                {'intervention': canonical, 'behavior': 'correction',
                 'judge': 'spectrum-review', 'verdict': 'yes',
                 'problem': 'Sanitized problem'},
            ])
        batch = '\n'.join(json.dumps(r) for r in (
            {'intervention': alias, 'behavior': 'correction',
             'judge': 'spectrum-review', 'verdict': 'yes',
             'problem': 'Sanitized problem', 'group': 'pass2-group'},
            {'intervention': canonical, 'behavior': 'correction',
             'judge': 'spectrum-review', 'verdict': 'yes',
             'problem': 'Sanitized problem', 'group': 'pass2-group'},
        ))
        buf = io.StringIO()
        with mock.patch.object(db, 'now', return_value=dec27_t2), \
                mock.patch('sys.stdin', io.StringIO(batch)), \
                redirect_stdout(buf):
            code = cli.main([
                '--db', os.path.join(self.tmp.name, 'ledger.db'),
                'verdict', 'add', '--as-of', '2026-12-27T12:05:00Z', '--json',
            ])
        self.assertEqual(code, 0, buf.getvalue())
        self.assertEqual(json.loads(buf.getvalue()), {
            'stored': 0, 'updated': 2, 'skipped_stale': 0, 'conflicts': []})
        rows = self.con.execute(
            'SELECT intervention_id, group_id FROM verdicts ORDER BY intervention_id'
        ).fetchall()
        self.assertEqual([(r['intervention_id'], r['group_id']) for r in rows],
                         [(alias, 'pass2-group'), (canonical, 'pass2-group')])

    def test_grok_records_agent_steer_and_completion_metadata(self):
        path = os.path.join(self.tmp.name, 'grok-session')
        texts = [NOTE.format(sender='agent in T3 thread sender-1'),
                 'Delegated task node:fixture reached a terminal state. '
                 'Use task_status with taskId node:fixture to read the result.'
                 '<runtime_info>Sanitized runtime</runtime_info>']
        texts += ['<t3_code_instructions>Sanitized instructions</t3_code_instructions>\n'
                  '<user_request>'+text+'</user_request>' for text in texts[:1]]
        texts += ['<t3_code_instructions>Sanitized instructions</t3_code_instructions>\n'
                  '<user_request>Delegated task node:wrapped reached a terminal state. '
                  'Use task_status with taskId node:wrapped to read the result.</user_request>'
                  '<runtime_info>Sanitized runtime</runtime_info>']
        texts += ['Quoted notice: '+texts[1]]
        native_context = '<pull_request_linking>Sanitized linking</pull_request_linking>'
        texts += [texts[1]+native_context, texts[1]+native_context+'\nMy own instruction.']
        tool_context = '<t3_code_tool_use>Sanitized tools</t3_code_tool_use>'
        texts += [texts[1]+native_context+tool_context,
                  texts[1]+native_context+tool_context+'\nMy own instruction.']
        _write(os.path.join(path, 'updates.jsonl'), [
            {'timestamp': 1791367200 + i, 'method': 'session/update', 'params': {
                'sessionId': 'grok-session', 'update': {'sessionUpdate': 'user_message_chunk',
                'content': {'type': 'text', 'text': text}, '_meta': {'promptIndex': i}}}}
            for i, text in enumerate(texts)])
        for full in (False, True, False):
            grok.import_grok_session(self.con, path, full=full)
            for i, kind in enumerate(('interrupt', 'prompt', 'interrupt', 'prompt')):
                row = interventions.resolve(self.con, f'sub:grok:grok-session:prompt:{i}')
                self.assertEqual((row['created_by'], row['kind']), ('agent', kind))
            quoted = interventions.resolve(self.con, 'sub:grok:grok-session:prompt:4')
            self.assertEqual((quoted['created_by'], quoted['kind']), ('unknown', 'prompt'))
            self.assertEqual(quoted['actor_reason'], 'native_prompt_without_matching_origin')
            self.assertEqual(interventions.resolve(self.con, 'sub:grok:grok-session:prompt:5')
                             ['created_by'], 'agent')
            self.assertEqual(interventions.resolve(self.con, 'sub:grok:grok-session:prompt:6')
                             ['created_by'], 'unknown')
            self.assertEqual(interventions.resolve(self.con, 'sub:grok:grok-session:prompt:7')
                             ['created_by'], 'agent')
            self.assertEqual(interventions.resolve(self.con, 'sub:grok:grok-session:prompt:8')
                             ['created_by'], 'unknown')
        # A ledger from the old importer must replay unchanged native files once.
        self.con.execute('DELETE FROM intervention_prompt_evidence')
        self.con.execute('UPDATE grok_session_meta SET summary_fp=?',
                         ('44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a',))
        with mock.patch.object(grok, '_load_jsonl_records', wraps=grok._load_jsonl_records) as load:
            grok.import_grok_session(self.con, path)
            self.assertTrue(load.called)
        self.assertEqual(interventions.resolve(self.con, 'sub:grok:grok-session:prompt:1')
                         ['created_by'], 'agent')
        with mock.patch.object(grok, '_load_jsonl_records', wraps=grok._load_jsonl_records) as load:
            grok.import_grok_session(self.con, path)
            load.assert_not_called()

    def test_server_envelopes_are_unknown_without_chromeria_and_agent_with_server_origin(self):
        group_id = 'run-group:command:mcp:fixture:group-1'
        cases = [
            ('run_group', 'run_group_notice',
             f'Run group {group_id} finished. Each member\'s status and result:\n\n'
             f'[node:1 · model] completed\nSummary.\n\n'
             f'task_status with taskId {group_id} returns them again.'),
            ('agent_local', 't3_agent_envelope',
             '[T3 Code: the agent in T3 thread "thread-1" sent this message, not the user.]\n\n'
             'Follow up on the task.'),
            ('agent_linked', 't3_agent_envelope',
             '[T3 Code: the agent in T3 thread "thread-1" on linked environment "env-1" '
             'sent this message, not the user.]\n\nStatus update.'),
            ('scheduled_task', 't3_agent_envelope',
             '[T3 Code: scheduled task "sched-1" sent this prompt, '
             'not the user typing in this chat.]\n\nRun check.'),
            ('mcp_tools', 't3_agent_envelope',
             "[T3 Code: this message came through T3 Code's tools, "
             'not from the user typing in this chat.]\n\nCheck status.'),
            ('restart_cont', 't3_restart_continuation',
             'Continue where you left off. Your last turn was cut short, '
             'so a command or other action it started may have finished or may still be running. '
             'Before you repeat one that changes state, confirm it did not take effect '
             'and is not still running; if you cannot tell, say so instead of repeating it.'),
            ('watchdog_resume', 'chromeria_restart_resume',
             'continue: Chromeria restarted on build 3f600aecfb54; verify it live '
             '(restart reason: Install merged main 3f600aecfb54)'),
            ('watchdog_resume_bare', 'chromeria_restart_resume',
             'continue: Chromeria restarted on build b479a040d3a5; verify it live'),
        ]
        for label, expected_reason, text in cases:
            with self.subTest(case=label):
                path = os.path.join(self.tmp.name, f'{label}.jsonl')
                _write(path, [
                    {'type': 'session_meta', 'payload': {'id': label, 'originator': 'codex-tui'}},
                    {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                     'id': f'msg_{label}', 'content': [{'type': 'input_text', 'text': text}],
                     'internal_chat_message_metadata_passthrough': {
                         'content_item_kinds': ['user.text']}}}])
                codex.import_codex_file(self.con, path, full=True)
                # Without Chromeria evidence, even an interactive entrypoint stays unknown.
                row = interventions.resolve(self.con, f'sub:codex:msg_{label}')
                self.assertEqual(row['created_by'], 'unknown')
                self.assertEqual(row['actor_reason'], expected_reason)
                # A preceding human turn_id in Chromeria origins cannot flip it to user.
                self.con.execute(
                    "UPDATE user_messages SET turn_id=? WHERE native_id=?",
                    (f'codex:turn_{label}', f'codex:msg_{label}'))
                self.con.execute(
                    "INSERT OR REPLACE INTO t3_native_prompt_origins VALUES(?,?,?)",
                    (f'codex:{label}', f'codex:turn_{label}', 'client'))
                row = interventions.resolve(self.con, f'sub:codex:msg_{label}')
                self.assertEqual(row['created_by'], 'unknown')
                self.assertEqual(row['actor_reason'], expected_reason)
                # Explicit Chromeria server origin promotes it to agent.
                self.con.execute(
                    "UPDATE t3_native_prompt_origins SET actor_kind='server'"
                    " WHERE session_key=? AND native_id=?",
                    (f'codex:{label}', f'codex:turn_{label}'))
                row = interventions.resolve(self.con, f'sub:codex:msg_{label}')
                self.assertEqual(row['created_by'], 'agent')

    def test_quoted_or_human_text_and_created_by_user_stay_user(self):
        group_id = 'run-group:fixture'
        human_texts = [
            ('quoted_agent',
             'See this: [T3 Code: the agent in T3 thread "t1" sent this message, not the user.]'),
            ('quoted_run_group',
             f'Quote:\nRun group {group_id} finished. Each member\'s status and result:\n\n'
             f'[node:1] completed\nDone.\n\ntask_status with taskId {group_id} returns them again.'),
            ('mismatched_run_group',
             f'Run group {group_id} finished. Each member\'s status and result:\n\n'
             f'[node:1] completed\nDone.\n\ntask_status with taskId run-group:other returns them again.'),
            ('short_continue', 'Continue where you left off.'),
            ('custom_continue', 'continue: check the staging build when ready'),
            ('server_error_note',
             'Note: T3 Code stopped your previous turn because of a server error, '
             'not because of the user.\n\nUser message:\nPlease wait for my confirmation.'),
        ]
        for label, text in human_texts:
            with self.subTest(case=label):
                path = os.path.join(self.tmp.name, f'human_{label}.jsonl')
                _write(path, [
                    {'type': 'session_meta', 'payload': {'id': f'h_{label}', 'originator': 'codex-tui'}},
                    {'type': 'response_item', 'payload': {'type': 'message', 'role': 'user',
                     'id': f'hm_{label}', 'content': [{'type': 'input_text', 'text': text}],
                     'internal_chat_message_metadata_passthrough': {
                         'content_item_kinds': ['user.text']}}}])
                codex.import_codex_file(self.con, path, full=True)
                row = interventions.resolve(self.con, f'sub:codex:hm_{label}')
                self.assertEqual(row['created_by'], 'user')

    def test_grok_t3_instruction_wrapper_keeps_user_and_unwraps_watchdog_resume(self):
        state = os.path.join(self.tmp.name, 't3_grok.sqlite')
        write_v2(state)
        grok_sid = 'grok-v2-session'
        request = 'Please check the invoices.'
        pasted = '<t3_code_instructions>Example</t3_code_instructions><user_request>old</user_request>'
        citation = '[Assistant quote](t3-citation://v1/env/thread/message?text=abc&start=0&end=3&prefix=&suffix=)'
        quoted = 'x' * 100 + '\n\nUser message:\n' + request
        handoff = ('Context handoff (manual_context):\nSelected 1 intact item; omitted 0 items.'
                   '\n\n[Historical assistant; message]\nPrevious context\n\nUser message:\n' + quoted)
        with closing(sqlite3.connect(state)) as native:
            native.execute(
                "INSERT INTO orchestration_v2_projection_provider_threads"
                " (provider_thread_id, thread_id, provider, status, updated_at, payload_json, driver)"
                " VALUES(?,?,?,?,?,?,?)",
                ('pt:grok', ROOT, 'grok', 'idle', '2026-12-12T15:26:28Z', json.dumps({
                    'driver': 'grok',
                    'nativeThreadRef': {'driver': 'grok', 'nativeId': grok_sid, 'strength': 'strong'},
                }), 'grok'))
            for idx, (mid, run_id, text, extra) in enumerate([
                ('m-human', 'run:grok:1', request, {}),
                ('msg-resume-1234567890abcdef', 'run:grok:2',
                 'continue: Chromeria restarted on build 607e9a9e7bbf; verify it live '
                 '(restart reason: install merged main 607e9a9e7bbf)', {}),
                ('m-sender', 'run:grok:3', 'Automated handoff.',
                 {'senderThreadId': 'thread:parent-1'}),
                ('m-quote', 'run:grok:4', quoted, {}),
                ('m-screenshot', 'run:grok:5', request, {}),
                ('m-whole', 'run:grok:6', handoff, {}),
                ('m-link', 'run:grok:7', request + ' [Checkout](t3-context://v1/preview-annotation/ctx_p)', {}),
                ('m-image', 'run:grok:8', request + ' ![Screenshot](t3-context://v1/image/ctx_s)', {}),
                ('m-citation', 'run:grok:9', request + ' ' + citation, {}),
                ('m-paste', 'run:grok:10', pasted, {}),
                ('m-overlap', 'run:grok:11', request, {}),
                ('m-both', 'run:grok:12', request + ' [Checkout](t3-context://v1/preview-annotation/ctx_p)', {}),
            ]):
                at = f'2026-12-12T15:26:{20 + idx}Z'
                native.execute(
                    "INSERT INTO orchestration_v2_projection_runs"
                    " (run_id, thread_id, ordinal, provider, provider_thread_id, status,"
                    " requested_at, payload_json) VALUES(?,?,?,?,?,?,?,?)",
                    (run_id, ROOT, 10 + idx, 'grok', 'pt:grok', 'completed', at,
                     json.dumps({'id': run_id, 'userMessageId': mid})))
                native.execute(
                    "INSERT INTO orchestration_v2_projection_run_attempts"
                    " (attempt_id, run_id, thread_id, provider_thread_id) VALUES(?,?,?,?)",
                    (f'att:grok:{idx}', run_id, ROOT, 'pt:grok'))
                payload = {'createdBy': 'user', 'creationSource': 'web', 'text': text, **extra}
                native.execute(
                    "INSERT INTO orchestration_v2_projection_messages"
                    " (message_id, thread_id, run_id, role, streaming, created_at, updated_at,"
                    " payload_json) VALUES(?,?,?,?,?,?,?,?)",
                    (mid, ROOT, run_id, 'user', 0, at, at, json.dumps(payload)))
                native.execute(
                    "INSERT INTO orchestration_v2_projection_provider_turns"
                    " (provider_thread_id, run_attempt_id, payload_json) VALUES(?,?,?)",
                    ('pt:grok', f'att:grok:{idx}', json.dumps({
                        'nativeTurnRef': {'driver': 'grok', 'nativeId': f'prompt:{idx}', 'strength': 'strong'},
                    })))
            native.commit()
        path = os.path.join(self.tmp.name, grok_sid)
        wrap = (
            '<t3_code_instructions>' + 'instructions' * 1800 + '</t3_code_instructions>\n\n'
            '<user_request>\n{body}\n</user_request>'
            '<runtime_info>Sanitized runtime</runtime_info>\n\n'
            '<t3_code_tool_use>Sanitized tools</t3_code_tool_use>'
        )
        _write(os.path.join(path, 'updates.jsonl'), [
            {'timestamp': 1791367200 + i, 'method': 'session/update', 'params': {
                'sessionId': grok_sid, 'update': {'sessionUpdate': 'user_message_chunk',
                'content': {'type': 'text', 'text': body if body == pasted else wrap.format(body=body)},
                '_meta': {'promptIndex': i}}}}
            for i, body in enumerate([
                handoff,
                'continue: Chromeria restarted on build 607e9a9e7bbf; verify it live '
                '(restart reason: install merged main 607e9a9e7bbf)',
                'Automated handoff.',
                handoff,
                handoff + '\n\n[Attached image "screen.png" is saved at: /example/screen.png]',
                handoff,
                handoff + ' [Preview annotation: Checkout; ref=ctx_p]\n\n<t3_context version="1">\n'
                '<context kind="preview-annotation" id="ctx_p">page</context>\n</t3_context>',
                handoff + ' [Image: Screenshot; ref=ctx_s]\n\n<t3_context version="1">\n'
                '<context kind="image" id="ctx_s">image</context>\n</t3_context>',
                handoff + ' [assistant-quote-1]\n\n<assistant_citations>excerpt</assistant_citations>',
                pasted,
                handoff[:-len(request)] + '\nUser message:\n' + request,
                handoff + ' [Preview annotation: Checkout; ref=ctx_p]\n\n<t3_context version="1">\n'
                '<context kind="preview-annotation" id="ctx_p">comment: quote\n\nUser message:\n'
                'example</context>\n</t3_context>\n\n[Attached file "a.txt" is saved at: /example/a.txt]',
            ])])
        grok.import_grok_session(self.con, path, full=True)
        t3.sync(self.con, source=state)
        human = interventions.resolve(self.con, f'sub:grok:{grok_sid}:prompt:0')
        resume = interventions.resolve(self.con, f'sub:grok:{grok_sid}:prompt:1')
        sender = interventions.resolve(self.con, f'sub:grok:{grok_sid}:prompt:2')
        self.assertEqual(human['created_by'], 'user')
        self.assertEqual(resume['created_by'], 'unknown')
        self.assertEqual(resume['actor_reason'], 'chromeria_restart_resume')
        self.assertEqual(sender['created_by'], 'agent')

        for limit in (0, 80, interventions.DEFAULT_TEXT_CHARS):
            with self.subTest(limit=limit):
                [shown] = interventions.show(self.con, [human['id']], text_chars=limit)
                self.assertTrue(shown['text'].startswith(request))
                [other] = interventions.show(self.con, [f'sub:grok:{grok_sid}:prompt:3'], text_chars=limit)
                self.assertTrue(other['text'].startswith(quoted[:40] if limit else quoted))
                for idx, expected in ((4, request), (5, handoff), (6, request), (7, request), (8, request), (9, pasted), (10, request), (11, request)):
                    [item] = interventions.show(self.con, [f'sub:grok:{grok_sid}:prompt:{idx}'],
                                                text_chars=limit)
                    self.assertTrue(item['text'].startswith(expected[:40] if limit else expected))
                if not limit:
                    self.assertIn('<t3_code_instructions>', shown['text'])
                    self.assertIn('Previous context', shown['text'])
                    self.assertNotIn('Automated handoff.', shown['text'])
        [shown] = interventions.show(self.con, [sender['id']], text_chars=40)
        self.assertTrue(shown['text'].startswith('Automated handoff.'))

        # A refreshed source must retire the old boundary with its claim.
        with closing(sqlite3.connect(state)) as native:
            native.execute("UPDATE orchestration_v2_projection_messages SET payload_json="
                           "json_set(payload_json,'$.text',?) WHERE message_id='m-quote'", (request,))
            native.commit()
        t3.sync(self.con, source=state, full=True)
        [shown] = interventions.show(self.con, [other['id']], text_chars=80)
        self.assertTrue(shown['text'].startswith(request))

    def test_claude_restart_continuation_beats_rebound_client_origin(self):
        text = (
            'Continue where you left off. Your last turn was cut short, '
            'so a command or other action it started may have finished or may still be running. '
            'Before you repeat one that changes state, confirm it did not take effect '
            'and is not still running; if you cannot tell, say so instead of repeating it.'
        )
        path = os.path.join(self.tmp.name, 'claude-cont.jsonl')
        _write(path, [
            {'type': 'agent-name', 'sessionId': 'claude-cont', 'entrypoint': 't3-code'},
            {'type': 'queue-operation', 'operation': 'enqueue',
             'sessionId': 'claude-cont', 'timestamp': '2026-12-14T10:00:00Z',
             'content': text}])
        claude.import_claude_file(self.con, path, full=True)
        [native_id] = [r[0] for r in self.con.execute(
            "SELECT native_id FROM user_messages WHERE session_key='claude:claude-cont'")]
        self.con.execute(
            "INSERT INTO t3_native_prompt_origins VALUES(?,?,?)",
            ('claude:claude-cont', native_id, 'client'))
        row = interventions.resolve(self.con, 'sub:' + native_id)
        self.assertEqual(row['created_by'], 'unknown')
        self.assertEqual(row['actor_reason'], 't3_restart_continuation')

    def test_ensure_table_migrates_legacy_check_constraint(self):
        legacy = db.connect(os.path.join(self.tmp.name, 'legacy.db'))
        self.addCleanup(legacy.close)
        db.init_db(legacy)
        legacy.execute(
            "CREATE TABLE intervention_prompt_evidence("
            " native_id TEXT PRIMARY KEY REFERENCES user_messages(native_id)"
            " ON UPDATE CASCADE ON DELETE CASCADE,"
            " transport_kind TEXT CHECK(transport_kind IN ('steer','completion')),"
            " actor_kind TEXT CHECK(actor_kind IN ('client','server')),"
            " actor_reason TEXT NOT NULL)")
        legacy.execute(
            "INSERT INTO sessions(session_key, harness, native_id, updated_at)"
            " VALUES('codex:s', 'codex', 's', 0)")
        legacy.execute(
            "INSERT INTO user_messages(native_id, session_key, kind, text_hash, text_excerpt, is_genuine)"
            " VALUES('codex:m1', 'codex:s', 'genuine', 'h1', '', 1)")
        legacy.execute(
            "INSERT INTO user_messages(native_id, session_key, kind, text_hash, text_excerpt, is_genuine)"
            " VALUES('codex:m2', 'codex:s', 'genuine', 'h2', '', 1)")
        legacy.execute(
            "INSERT INTO intervention_prompt_evidence VALUES('codex:m1','completion','server','delegated_task_notice')")
        intervention_evidence.ensure_table(legacy)
        intervention_evidence.record(
            legacy, 'codex:m2',
            'continue: Chromeria restarted on build b479a040d3a5; verify it live')
        rows = dict(legacy.execute(
            "SELECT native_id, transport_kind FROM intervention_prompt_evidence").fetchall())
        self.assertEqual(rows, {'codex:m1': 'completion', 'codex:m2': 'server_envelope'})


if __name__ == '__main__':
    unittest.main()
