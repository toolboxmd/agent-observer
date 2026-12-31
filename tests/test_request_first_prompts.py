"""Both ACP importers unwrap Chromeria's signed request-first prompt (#207)."""

import os
import tempfile
import unittest
from unittest import mock

from agent_observer import db, intervention_evidence
from agent_observer.adapters import antigravity_prompt, grok
from tests.test_intervention_actors import _write
from tests.test_intervention_compact import CHROMERIA_RUNTIME, request_first

REQUEST = "Fix the build.\n\n    keep(indent)"
# The request quotes an envelope; only the outer one is framing.
QUOTING = "Why this?\n" + request_first("quoted")
OLD = ("<t3_code_instructions>Rules.</t3_code_instructions>\n"
       f"<user_request>\n{REQUEST}\n</user_request>\n<runtime_info>info</runtime_info>")
BROKEN = request_first(REQUEST).replace("Rules.", "Edited.")
# With agent feedback off, Chromeria omits the t3_feedback line.
FEEDBACK_OFF = "".join(line for line in CHROMERIA_RUNTIME.splitlines(True)
                       if "t3_feedback" not in line)
# (label, native prompt, the request each importer must end up with)
CASES = (
    ("signed", request_first(REQUEST), REQUEST),
    ("runtime_notes", request_first(REQUEST) + CHROMERIA_RUNTIME, REQUEST),
    ("quoted_envelope", request_first(QUOTING), QUOTING),
    ("instructions_first", OLD, REQUEST),
    ("broken_signature", BROKEN, BROKEN),
    ("notes_feedback_off", request_first(REQUEST) + FEEDBACK_OFF, REQUEST),
    ("broken_with_notes", BROKEN + CHROMERIA_RUNTIME, BROKEN + CHROMERIA_RUNTIME),
    ("broken_feedback_off", BROKEN + FEEDBACK_OFF, BROKEN + FEEDBACK_OFF),
)


class AntigravityRequestFirstTest(unittest.TestCase):
    def test_delivered_prompt_offers_the_inner_request(self):
        for label, text, expected in CASES:
            with self.subTest(label):
                content = f"<USER_REQUEST>\n{text}\n</USER_REQUEST>"
                offered = [request for _, request in antigravity_prompt._requests(content)]
                self.assertEqual(offered[0], text.strip())
                self.assertEqual(offered[-1], expected.strip())


class GrokRequestFirstTest(unittest.TestCase):
    def test_import_reads_the_inner_request(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "grok-session")
            _write(os.path.join(path, "updates.jsonl"), [
                {"timestamp": 1791367200 + i, "method": "session/update", "params": {
                    "sessionId": "grok-session", "update": {
                        "sessionUpdate": "user_message_chunk",
                        "content": {"type": "text", "text": text}, "_meta": {"promptIndex": i}}}}
                for i, (_, text, _) in enumerate(CASES)])
            con = db.connect(os.path.join(tmp, "ledger.db"))
            self.addCleanup(con.close)
            db.init_db(con)
            with mock.patch.object(intervention_evidence, "record",
                                   wraps=intervention_evidence.record) as record:
                grok.import_grok_session(con, path)
            seen = {call.args[1]: call.args[2] for call in record.call_args_list}
        for i, (label, _, expected) in enumerate(CASES):
            with self.subTest(label):
                self.assertEqual(seen[f"grok:grok-session:prompt:{i}"], expected)


if __name__ == "__main__":
    unittest.main()
