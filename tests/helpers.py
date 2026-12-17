"""Shared test helpers."""

import os
import sqlite3
import tempfile
import unittest

from agent_observer import db
from agent_observer.adapters.codex import import_codex_file

FIXTURES = os.path.join(os.path.dirname(__file__), "fixtures")


def fixture(name):
    return os.path.join(FIXTURES, name)


class LedgerCase(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmp.name, "test.db")
        self.con = db.connect(self.db_path)
        db.init_db(self.con)

    def tearDown(self):
        self.con.close()
        self.tmp.cleanup()

    def sync(self, name):
        return import_codex_file(self.con, fixture(name))

    def query(self, sql, args=()):
        return self.con.execute(sql, args).fetchall()


def seed(path, *, task=None, submission=None, shared=False, session=None,
         evidence="fixture", worker=None, turn=None, role=None, phase=None,
         state=None, candidate=None, proof=None, repairs=None, corrections=None):
    """Populate existing ownership and outcome rows for report tests."""
    from contextlib import closing
    with closing(db.connect(path)) as con, con:
        if task:
            con.execute("INSERT OR IGNORE INTO tasks(task_id,created_at) VALUES(?,1)", (task,))
        if submission:
            message = "codex:" + submission
            if worker:
                con.execute("INSERT INTO delegations(owning_user_message,child_thread,created_at)"
                            " VALUES(?,?,1)", (message, worker))
            else:
                con.execute("INSERT INTO assignments(user_message_id,task_id,phase,shared,created_at)"
                            " VALUES(?,?,?,?,1)", (message, task, phase, shared))
        if session:
            con.execute("INSERT INTO session_assignments VALUES(?,?,?,1)", (session, task, evidence))
        if turn:
            con.execute("INSERT INTO task_turns(task_id,turn_id,role,harness,stage,state)"
                        " VALUES(?,?,?,'codex',?,?)", (task, turn, role, phase, state or 'active'))
        elif state:
            con.execute("INSERT INTO outcomes(task_id,candidate,proof_ref,acceptance_state,"
                        "repairs,corrections,updated_at) VALUES(?,?,?,?,?,?,2)",
                        (task, candidate, proof, state, repairs, corrections))
