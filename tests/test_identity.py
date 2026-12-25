"""Instruction identity: direction block, versioned paths, embedded text."""

import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from unittest import mock

from agent_observer import identity
from tests.helpers import LedgerCase


def block(payload: dict) -> str:
    return ("prefix <<<AGENTSMD_PROJECT_DIRECTION_V1>>>\n" + json.dumps(payload)
            + "\n<<<END_AGENTSMD_PROJECT_DIRECTION_V1>>> suffix")


INST = "cda5d15cf67856d4674b05324a77faf7043caca2f8016312644aa8895106e5e4"
PREF = "77cc39dd5fb2a2c9df54d9286cb58123b8d251e640b7278029d101cdd29888c0"
VISION = "010eb056bda2c80910656784c27f52a00a189ed658b0bec4eb1f8151debd3da7"
HEAD = "89905efc43cfff0b7187ded9af4a652a0a41a6ec"


class ParseTest(unittest.TestCase):
    def test_block_keeps_valid_hashes_paths_and_statuses(self):
        parsed = identity.parse_direction_block(block({
            "status": "ready",
            "repository_root": "/repo",
            "git": {"head": {"sha": HEAD}},
            "files": [{"path": "/repo/VISION.md", "sha256": VISION,
                       "content": "private vision text"}],
            "instructions": {"sha256": INST, "resolved_target": "/a/AGENTS.md"},
            "preferences": {"sha256": PREF, "status": "ready",
                            "content": "private preference text"},
        }))
        self.assertEqual(parsed["instructions_sha256"], INST)
        self.assertEqual(parsed["instructions_path"], "/a/AGENTS.md")
        self.assertEqual(parsed["preferences_sha256"], PREF)
        self.assertEqual(parsed["preferences_status"], "ready")
        self.assertEqual(parsed["direction_sha256"], {"VISION.md": VISION})
        self.assertEqual(parsed["repository_root"], "/repo")
        self.assertEqual(parsed["git_head"], HEAD)
        self.assertEqual(parsed["status"], "ready")
        self.assertNotIn("private", json.dumps(parsed))

    def test_direction_status_closed_set_matches_canonical_loader(self):
        # Planner ruling: the direction status closed set is exactly the
        # statuses the canonical AgentsMD Project Direction loader emits.
        # Confirmed read-only against bin/project-direction.
        self.assertEqual(identity.DIRECTION_STATUSES,
                         {"ready", "missing", "stale", "potentially_stale",
                          "invalid", "uninitialized", "not_in_repository"})
        for status in ("ready", "missing", "stale", "potentially_stale",
                       "invalid", "uninitialized", "not_in_repository"):
            parsed = identity.parse_direction_block(block({"status": status}))
            self.assertEqual(parsed.get("status"), status, status)
            ident = identity.SessionIdentity()
            ident.observe_text(block({"status": status}))
            self.assertEqual(ident.fields().get("direction_status"),
                             status, status)
            payload = json.loads(ident.fields()["identity_json"])
            self.assertEqual(payload.get("direction_status"), status, status)
        # Instruction-link and preference-only statuses never survive as
        # direction status.
        for bad in ("absent", "unreadable", "oversized",
                    "cache-bound-target", "cache-bound-link", "non-symlink",
                    "broken-link", "invalid-link-target", "valid-stable-link",
                    "divergent-link", "source-unavailable", "source-ambiguous",
                    "read_required", "unparsed", "definitely-ready", "",
                    None, 42):
            parsed = identity.parse_direction_block(block({"status": bad}))
            self.assertNotIn("status", parsed, repr(bad))
            ident = identity.SessionIdentity()
            ident.observe_text(block({"status": bad}))
            self.assertNotIn("direction_status", ident.fields(),
                             repr(bad))

    def test_invalid_statuses_hashes_paths_heads_and_names_are_dropped(self):
        parsed = identity.parse_direction_block(block({
            "status": "definitely-ready",
            "repository_root": "relative/repo",
            "git": {"head": {"sha": "abc123"}},
            "files": [{"path": "/repo/EVIL.md", "sha256": VISION},
                      {"path": "/repo/VISION.md", "sha256": "v1"},
                      {"path": "/repo/MISSION.md", "sha256": VISION}],
            "instructions": {"sha256": "inst-sha",
                             "resolved_target": "relative/AGENTS.md"},
            "preferences": {"sha256": "pref-sha", "status": "super-ready"},
        }))
        self.assertNotIn("status", parsed)
        self.assertNotIn("instructions_sha256", parsed)
        self.assertNotIn("instructions_path", parsed)
        self.assertNotIn("preferences_sha256", parsed)
        self.assertNotIn("preferences_status", parsed)
        self.assertNotIn("repository_root", parsed)
        self.assertNotIn("git_head", parsed)
        # Only the approved direction file with a valid hash survives.
        self.assertEqual(parsed.get("direction_sha256"),
                         {"MISSION.md": VISION})

    def test_wrong_types_and_malformed_values_are_dropped(self):
        parsed = identity.parse_direction_block(block({
            "status": "ready",
            "repository_root": "/repo\x00injected",
            "git": {"head": {"sha": HEAD.upper()}},
            "files": "not-a-list",
            "instructions": {"sha256": 42, "resolved_target": None},
            "preferences": {"sha256": ["x"], "status": None},
        }))
        self.assertEqual(parsed.get("status"), "ready")
        for key in ("instructions_sha256", "instructions_path",
                    "preferences_sha256", "preferences_status",
                    "direction_sha256", "repository_root", "git_head"):
            self.assertNotIn(key, parsed)

    def test_marker_shaped_paths_and_text_never_persist(self):
        evil = "SECRET-MARKER-aaa111 <<<AGENTSMD_PROJECT_DIRECTION_V1>>>"
        parsed = identity.parse_direction_block(block({
            "status": "ready",
            "repository_root": "/repo/<<<injected",
            "git": {"head": {"sha": HEAD}},
            "files": [{"path": "/repo/VISION.md", "sha256": VISION}],
            "instructions": {"sha256": INST,
                             "resolved_target": "/a/<b>AGENTS.md"},
            "preferences": {"sha256": PREF, "status": "ready"},
        }))
        self.assertNotIn("repository_root", parsed)
        self.assertNotIn("instructions_path", parsed)
        blob = json.dumps(parsed)
        self.assertNotIn("SECRET-MARKER", blob)
        self.assertNotIn("AGENTSMD_PROJECT_DIRECTION_V1", blob)
        self.assertNotIn("content", blob)
        self.assertIn(VISION, blob)

    def test_identity_json_holds_only_sanitized_allowlisted_fields(self):
        ident = identity.SessionIdentity()
        ident.observe_text(block({
            "status": "ready",
            "repository_root": "/repo",
            "git": {"head": {"sha": HEAD}},
            "files": [{"path": "/repo/VISION.md", "sha256": VISION,
                       "content": "SECRET-VISION-CONTENT-aaa111"}],
            "instructions": {"sha256": INST, "resolved_target": "/a/AGENTS.md",
                             "content": "SECRET-INSTR-CONTENT-bbb222"},
            "preferences": {"sha256": PREF, "status": "ready",
                            "content": "SECRET-PREF-CONTENT-ccc333"},
            "title": "SECRET-TITLE-ddd444",
            "arbitrary": {"free": "SECRET-FREE-eee555"},
        }))
        fields = ident.fields()
        payload = json.loads(fields["identity_json"])
        allowed = {"direction_status", "instructions_sha256",
                   "preferences_sha256", "preferences_status",
                   "instructions_path", "direction_sha256",
                   "repository_root", "git_head",
                   "loaded_instructions_match", "embedded_match",
                   "plugin_paths"}
        self.assertTrue(set(payload) <= allowed, set(payload) - allowed)
        blob = fields["identity_json"]
        for sentinel in ("SECRET-VISION-CONTENT", "SECRET-INSTR-CONTENT",
                         "SECRET-PREF-CONTENT", "SECRET-TITLE",
                         "SECRET-FREE", "AGENTSMD_PROJECT_DIRECTION",
                         "direction_block", "arbitrary", "content"):
            self.assertNotIn(sentinel, blob)
        self.assertEqual(payload["direction_status"], "ready")
        self.assertEqual(payload["instructions_sha256"], INST)

    def test_text_without_block_has_no_identity(self):
        self.assertIsNone(identity.parse_direction_block("plain text"))
        self.assertEqual(identity.parse_direction_block(
            "<<<AGENTSMD_PROJECT_DIRECTION_V1>>> not json"), {"status": "unparsed"})

    def test_version_and_skill_come_only_from_installed_paths(self):
        path = "/u/.claude/plugins/cache/toolboxmd/agentsmd/12.0.1/skills/operations/SKILL.md"
        self.assertEqual(identity.version_from_path(path), "12.0.1")
        self.assertEqual(identity.skill_from_path(path), "operations")
        self.assertIsNone(identity.version_from_path("/dev/agentsmd/AGENTS.md"))
        self.assertIsNone(identity.version_from_path("/other/1.2.3/file"))

    def test_most_read_version_wins(self):
        ident = identity.SessionIdentity()
        for version, times in (("11.4.0", 1), ("12.0.1", 3)):
            for _ in range(times):
                ident.observe_path(f"/p/agentsmd/{version}/skills/operations/x.md")
        self.assertEqual(ident.fields()["agentsmd_version"], "12.0.1")


class VersionMapTest(unittest.TestCase):
    def test_releases_resolve_in_one_git_process(self):
        with tempfile.TemporaryDirectory() as repo:
            def git(*args):
                return subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.org",
                                       "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false",
                                       "-c", "core.hooksPath=/dev/null", *args],
                                      check=True, capture_output=True, text=True).stdout.strip()
            git("init", "-q")
            git("commit", "-q", "--allow-empty", "-m", "no instructions yet")
            git("tag", "v0.1.0")
            commits = []
            # The second body has no final newline and looks like a batch header.
            for body in (b"first\n", b"second\nabc blob 3"):
                with open(os.path.join(repo, "AGENTS.md"), "wb") as out:
                    out.write(body)
                git("add", "AGENTS.md")
                git("commit", "-q", "-m", "release")
                commits.append(git("rev-parse", "HEAD"))
                if len(commits) == 1:
                    git("tag", "v1.0.0")
                else:
                    git("tag", "-a", "-m", "annotated", "v1.1.0")
            git("tag", "not-a-release")
            tags = identity.release_tags(repo)
            with mock.patch.object(identity.subprocess, "run", wraps=subprocess.run) as run:
                rows = identity.build_version_map(repo, tags)
            self.assertEqual(run.call_count, 1)
        self.assertEqual({r["version"]: (r["sha256"], r["size_bytes"], r["commit_sha"]) for r in rows}, {
            "1.0.0": (hashlib.sha256(b"first\n").hexdigest(), 6, commits[0]),
            "1.1.0": (hashlib.sha256(b"second\nabc blob 3").hexdigest(), 17, commits[1])})


class EmbeddedTest(LedgerCase):
    def test_release_text_matches_as_prefix_and_text_is_not_kept(self):
        release = b"# Global Agent Rules\n\nrelease body\n"
        sha = hashlib.sha256(release).hexdigest()
        identity.store_version_map(self.con, [{
            "sha256": sha, "size_bytes": len(release), "version": "12.0.1",
            "commit_sha": "c", "released_at": 1.0}])
        ident = identity.SessionIdentity()
        ident.observe_text("# AGENTS.md instructions for /p\n\n<INSTRUCTIONS>\n"
                           + release.decode() + "\nproject rules\n</INSTRUCTIONS>")
        fields = ident.fields(self.con)
        self.assertEqual(fields["instructions_sha256"], sha)
        self.assertNotIn("release body", fields["identity_json"])
        self.assertNotIn("project rules", fields["identity_json"])

    def test_unknown_embedded_text_stays_unknown(self):
        ident = identity.SessionIdentity()
        ident.observe_text("<INSTRUCTIONS>\nunreleased edit\n</INSTRUCTIONS>")
        self.assertNotIn("instructions_sha256", ident.fields(self.con))


class DefaultRepoTest(unittest.TestCase):
    def setUp(self):
        self._old_home = os.environ.get("HOME")
        self._old_repo = os.environ.pop("AGENT_OBSERVER_AGENTSMD_REPO", None)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(self._restore_env)

    def _restore_env(self):
        if self._old_home is None:
            os.environ.pop("HOME", None)
        else:
            os.environ["HOME"] = self._old_home
        if self._old_repo is None:
            os.environ.pop("AGENT_OBSERVER_AGENTSMD_REPO", None)
        else:
            os.environ["AGENT_OBSERVER_AGENTSMD_REPO"] = self._old_repo

    def _link_claude(self, target):
        home = os.path.join(self.tmp.name, "home")
        os.makedirs(os.path.join(home, ".claude"))
        os.environ["HOME"] = home
        os.symlink(target, os.path.join(home, ".claude", "CLAUDE.md"))

    def test_global_link_resolves_to_the_clone_root(self):
        repo = os.path.join(self.tmp.name, "agentsmd")
        global_dir = os.path.join(repo, "global")
        os.makedirs(global_dir)
        agents = os.path.join(global_dir, "AGENTS.md")
        with open(agents, "w", encoding="utf-8") as fh:
            fh.write("rules\n")
        with open(os.path.join(repo, ".git"), "w", encoding="utf-8") as fh:
            fh.write("gitdir: /unused\n")
        self._link_claude(agents)
        self.assertEqual(identity.default_agentsmd_repo(), os.path.realpath(repo))

    def test_link_directory_itself_can_be_the_git_root(self):
        repo = os.path.join(self.tmp.name, "agentsmd")
        os.makedirs(repo)
        subprocess.run(["git", "init", "-q", repo], check=True)
        agents = os.path.join(repo, "AGENTS.md")
        with open(agents, "w", encoding="utf-8") as fh:
            fh.write("rules\n")
        self._link_claude(agents)
        self.assertEqual(identity.default_agentsmd_repo(), os.path.realpath(repo))

    def test_env_override_wins_unchanged(self):
        repo = os.path.join(self.tmp.name, "agentsmd")
        global_dir = os.path.join(repo, "global")
        os.makedirs(global_dir)
        agents = os.path.join(global_dir, "AGENTS.md")
        with open(agents, "w", encoding="utf-8") as fh:
            fh.write("rules\n")
        with open(os.path.join(repo, ".git"), "w", encoding="utf-8") as fh:
            fh.write("gitdir: /unused\n")
        self._link_claude(agents)
        os.environ["AGENT_OBSERVER_AGENTSMD_REPO"] = "/override/repo"
        self.assertEqual(identity.default_agentsmd_repo(), "/override/repo")

    def test_missing_claude_link_does_not_claim_an_ancestor_repo(self):
        home = os.path.join(self.tmp.name, "home")
        os.makedirs(os.path.join(home, ".codex"))
        subprocess.run(["git", "init", "-q", home], check=True)
        os.environ["HOME"] = home
        other = os.path.join(self.tmp.name, "agentsmd")
        global_dir = os.path.join(other, "global")
        os.makedirs(global_dir)
        agents = os.path.join(global_dir, "AGENTS.md")
        with open(agents, "w", encoding="utf-8") as fh:
            fh.write("rules\n")
        with open(os.path.join(other, ".git"), "w", encoding="utf-8") as fh:
            fh.write("gitdir: /unused\n")
        os.symlink(agents, os.path.join(home, ".codex", "AGENTS.md"))
        self.assertFalse(os.path.exists(os.path.join(home, ".claude", "CLAUDE.md")))
        self.assertEqual(identity.default_agentsmd_repo(), os.path.realpath(other))
