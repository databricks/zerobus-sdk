import json
import os
import re
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch

import review_pr
import run_review

BASE, HEAD, OLD = "b" * 40, "a" * 40, "c" * 40
PR = {"state": "open", "draft": False, "base": {"ref": "main", "sha": BASE},
      "head": {"sha": HEAD}, "title": "A change", "body": "", "changed_files": 1}
FILE = {"filename": "rust/example.rs", "status": "modified", "changes": 2,
        "patch": "@@ -10,2 +10,2 @@\n context\n-old\n+new"}
FINDING = {"severity": "Blocker", "path": FILE["filename"], "body": "A specific defect",
           "line": 11, "side": "RIGHT"}
SETTINGS = {"DEFAULT_BRANCH": "main", "GATEWAY_BASE_URL": "https://test.invalid/ai-gateway",
            "AI_REVIEW_CLAUDE_MODEL": "test-claude", "AI_REVIEW_CODEX_MODEL": "test-codex"}


def stamp(head=OLD):
    return {"body": f"<!-- zerobus-ai-review:v1 {BASE} {head} -->\nReport",
            "user": {"id": review_pr.BOT_ID}, "state": "COMMENTED", "commit_id": head}


@patch.dict(os.environ, SETTINGS)
class ReviewTests(unittest.TestCase):
    def collect(self, files, force=True):
        pr = dict(PR, changed_files=len(files))
        with patch.object(review_pr, "github", side_effect=[pr, files, pr]):
            return review_pr.prepare(2, force)

    def test_full_review_and_pinned_publication(self):
        context = self.collect([FILE])
        calls = []

        def fake(role, harness, model, rules, task, gateway):
            calls.append((role, harness, model))
            self.assertEqual(task["files"][0]["patch"], FILE["patch"])
            self.assertIn("# rust/CLAUDE.md", rules)
            if role == "verify":
                self.assertEqual(task["candidates"], [FINDING, FINDING])
                return [1]
            return [FINDING]

        findings = run_review.review(context, fake)
        self.assertEqual(calls, [("maintainer", "claude-sdk", "test-claude"),
                                 ("bindings", "codex", "test-codex"),
                                 ("verify", "codex", "test-codex")])
        with patch.object(review_pr, "github", side_effect=[PR, {}]) as gh:
            review_pr.publish(context, findings)
        report = gh.call_args.kwargs["payload"]
        self.assertEqual(report["event"], "COMMENT")
        self.assertEqual(report["commit_id"], HEAD)
        self.assertEqual(report["comments"][0]["line"], 11)
        self.assertEqual(len(report["comments"]), 1)
        self.assertEqual(review_pr.baseline([dict(stamp(HEAD), body=report["body"])], BASE), HEAD)

    def test_untrusted_and_partial_stamps_ignored(self):
        for invalid in [dict(stamp(), user={"id": 1}), dict(stamp(), commit_id=HEAD),
                        dict(stamp(), body="<!-- zerobus-ai-review:partial -->"),
                        dict(stamp(), body="quoted\n" + stamp()["body"])]:
            self.assertIsNone(review_pr.baseline([invalid], BASE))
        self.assertIsNone(review_pr.baseline([stamp()], "e" * 40))

    def test_existing_review_skips_same_head(self):
        with patch.object(review_pr, "github", side_effect=[PR, [stamp(HEAD)]]):
            self.assertIsNone(review_pr.prepare(2, False))

    def test_incremental_uses_pr_hunks_and_renames(self):
        comparison = {"status": "ahead", "merge_base_commit": {"sha": OLD},
                      "files": [{"filename": FILE["filename"], "previous_filename": "old.rs"}]}
        with patch.object(review_pr, "github", return_value=comparison):
            self.assertEqual(review_pr.select_scope([FILE, {"filename": "other"}], OLD, HEAD),
                             ([FILE], OLD))
        for invalid in [dict(comparison, status="diverged"), dict(comparison, files=[{}] * 300)]:
            with patch.object(review_pr, "github", return_value=invalid):
                self.assertEqual(review_pr.select_scope([FILE], OLD, HEAD), ([FILE], None))

    def test_partial_coverage_does_not_establish_baseline(self):
        context = self.collect([dict(FILE, changes=9), {"filename": "binary", "status": "added",
                                                       "changes": 0}])
        self.assertEqual(context["omitted"], 2)
        report = review_pr.review_payload(context, run_review.review(context))
        self.assertIn("Partial coverage", report["body"])
        self.assertIsNone(review_pr.baseline([dict(stamp(HEAD), body=report["body"])], BASE))

    def test_stale_publish_makes_no_write(self):
        context = self.collect([FILE])
        with patch.object(review_pr, "github", return_value=dict(PR, head={"sha": OLD})) as gh:
            with self.assertRaisesRegex(RuntimeError, "changed before publication"):
                review_pr.publish(context, [])
        gh.assert_called_once_with("pulls/2")

    def test_deleted_lines_and_unanchored_comments(self):
        context = self.collect([FILE])
        self.assertEqual(review_pr.changed_lines(FILE["patch"]), {("LEFT", 11), ("RIGHT", 11)})
        items = [dict(FINDING, side="LEFT"), dict(FINDING, body="![link](somewhere) @someone", line=7)]
        report = review_pr.review_payload(context, items)
        self.assertEqual(len(report["comments"]), 1)
        self.assertEqual(report["comments"][0]["side"], "LEFT")
        self.assertIn("(line 7)", report["body"])
        self.assertNotIn("![link]", report["body"])
        self.assertNotIn("@someone", report["body"])

    def test_verifier_may_only_select_valid_candidates(self):
        context = self.collect([FILE])
        for answer in ([99], [False], [0, 0], {"accepted": [0]}):
            with self.assertRaises(ValueError):
                run_review.review(context, lambda role, *args: answer if role == "verify" else [FINDING])
        with self.assertRaises(ValueError):
            run_review.validate_findings([dict(FINDING, path="some/other/file")], {FILE["filename"]})

    @patch.dict(os.environ, {"LLM_API_KEY": "test-only-key", "GH_TOKEN": "test-only-github"})
    def test_runtime_isolation_and_output_contract(self):
        gateway = run_review.providers(SETTINGS["GATEWAY_BASE_URL"], "claude", "codex")

        def fake_process(cmd, **kwargs):
            bundle = Path(cmd[-1])
            spec = json.loads((bundle / "config.yaml").read_text())
            self.assertEqual(spec["skills"], "none")
            self.assertIn("no_tools", spec["guardrails"]["policies"])
            self.assertNotIn("GH_TOKEN", kwargs["env"])
            self.assertNotIn("ACTIONS_ID_TOKEN_REQUEST_TOKEN", kwargs["env"])
            self.assertEqual(kwargs["env"]["HARNESS_CODEX_DISABLE_NATIVE_TOOLS"], "1")
            key = re.search(r"BEGIN_(REVIEW_[a-f0-9]+)", kwargs["input"])[1]
            return subprocess.CompletedProcess(cmd, 0, f"BEGIN_{key}\n[]\nEND_{key}")

        with patch.object(subprocess, "run", fake_process):
            self.assertEqual(run_review.run_agent("verify", "codex", "codex", "rules", {}, gateway), [])
        self.assertEqual(run_review.no_tools({"type": "tool_call"})["result"], "DENY")
        with self.assertRaises(ValueError):
            run_review.providers("http://example.test/ai-gateway", "claude", "codex")
