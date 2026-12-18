import hashlib
import io
import json
import os
import re
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.parse import parse_qs

import run_review


@patch.dict(os.environ, GATEWAY_BASE_URL="https://example.com/ai-gateway", LLM_API_KEY="ignored-personal-key",
            DATABRICKS_ACCOUNT_ID="account", DATABRICKS_CLIENT_ID="application",
            ACTIONS_ID_TOKEN_REQUEST_URL="https://actions.invalid/id?job=123",
            AI_REVIEW_CLAUDE_MODEL="first", AI_REVIEW_CODEX_MODEL="second", GH_TOKEN="fake",
            JFROG_ACCESS_TOKEN="fake", ACTIONS_ID_TOKEN_REQUEST_TOKEN="fake")
class ReviewTests(unittest.TestCase):
    def test_archive_is_verified_before_extraction(self):
        with tempfile.TemporaryDirectory() as temp:
            directory = Path(temp)
            archive = directory / "engine.tar.gz"
            with tarfile.open(archive, "w:gz") as file:
                info = tarfile.TarInfo("engine.py")
                info.size = 4
                file.addfile(info, io.BytesIO(b"test"))
            with self.assertRaises(ValueError):
                run_review.install(directory, "0" * 64)
            self.assertFalse((directory / "engine").exists())
            run_review.install(directory, hashlib.sha256(archive.read_bytes()).hexdigest())
            self.assertEqual((directory / "engine/engine.py").read_text(), "test")

    def test_gateway_and_tool_policy(self):
        for url in ("http://example.org/ai-gateway", "https://example.org/other"):
            with self.assertRaises(ValueError):
                run_review.providers(url, "a", "b")
        self.assertEqual(run_review.no_tools({"type": "tool_call"})["result"], "DENY")

    def test_sessions_preserve_markdown_and_isolate_credentials(self):
        answer = "=== COMMENTS.MD ===\ntext\n=== END ==="

        def invoke(args, *, input, env, **kwargs):
            self.assertEqual(env["LLM_API_KEY"], "dummy-key")
            self.assertNotIn("DATABRICKS_CLIENT_ID", env)
            self.assertNotIn("GH_TOKEN", env)
            self.assertNotIn("JFROG_ACCESS_TOKEN", env)
            self.assertNotIn("ACTIONS_ID_TOKEN_REQUEST_TOKEN", env)
            work = Path(env["HOME"])
            self.assertEqual(Path(env["CODEX_HOME"]), work / ".codex")
            self.assertEqual(Path(env["CLAUDE_CONFIG_DIR"]), work / ".claude")
            executor = json.loads((work / "agent/config.yaml").read_text())["executor"]
            self.assertEqual(executor["auth"], {"type": "provider", "name": "gateway"})
            self.assertIn(executor["model"], ("first", "second"))
            marker = re.search(r"BEGIN_(REVIEW_\w+)", input)[1]
            return SimpleNamespace(returncode=0, stdout=f"BEGIN_{marker}\n{answer}\nEND_{marker}")

        with patch.object(run_review.subprocess, "run", invoke):
            for role in ("claude", "codex"):
                self.assertEqual(run_review.run_agent(role, "request", key="dummy-key"), answer)
            answer = "dummy-key"
            with self.assertRaises(RuntimeError):
                run_review.run_agent("claude", "request", key="dummy-key")

    def test_missing_markers_and_oversized_input_fail(self):
        with patch.object(run_review.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="")):
            with self.assertRaises(RuntimeError):
                run_review.run_agent("codex", "request", key="dummy-key")
            with self.assertRaises(ValueError):
                run_review.run_agent("codex", "x" * 500_001, key="dummy-key")

    @patch.object(run_review, "build_opener")
    def test_workspace_oauth_uses_the_environment_identity(self, opener):
        http = opener.return_value.open
        http.side_effect = [io.BytesIO(b'{"value":"job-id"}'), io.BytesIO(b'{"access_token":"short-lived"}')]
        self.assertEqual(run_review.gateway_token(), "short-lived")
        identity, exchange = [call.args[0] for call in http.call_args_list]
        self.assertEqual(identity.full_url, "https://actions.invalid/id?job=123&audience=account")
        self.assertEqual(identity.get_header("Authorization"), "Bearer fake")
        self.assertEqual(exchange.full_url, "https://example.com/oidc/v1/token")
        self.assertIsNone(exchange.get_header("Authorization"))
        self.assertEqual(parse_qs(exchange.data.decode()), {
            "client_id": ["application"],
            "subject_token": ["job-id"],
            "grant_type": ["urn:ietf:params:oauth:grant-type:token-exchange"],
            "subject_token_type": ["urn:ietf:params:oauth:token-type:jwt"],
            "scope": ["all-apis"],
        })
        opener.assert_called_once_with(run_review.NoRedirect)

    @patch.object(run_review, "build_opener")
    def test_rejected_federation_never_falls_back_to_a_personal_key(self, opener):
        with patch.dict(os.environ, DATABRICKS_CLIENT_ID=""), self.assertRaises(ValueError):
            run_review.gateway_token()
        opener.assert_not_called()
        engine = Mock()
        opener.return_value.open.side_effect = [
            io.BytesIO(b'{"value":"job-id"}'), HTTPError("https://test.invalid", 403, "Denied", {}, None)
        ]
        with (tempfile.TemporaryDirectory() as temp, patch.dict(sys.modules, engine=engine),
              patch.dict(os.environ, GITHUB_OUTPUT=str(Path(temp) / "output"))):
            with self.assertRaises(HTTPError):
                run_review.main("review", Path(temp))
            self.assertEqual(Path(os.environ["GITHUB_OUTPUT"]).read_text(), "federation_failed=true\n")
        engine.review.assert_not_called()

    @patch.dict(os.environ, DRY_RUN="true")
    def test_dry_run_cannot_post(self):
        engine = Mock()
        with patch.dict(sys.modules, engine=engine), self.assertRaisesRegex(RuntimeError, "dry run"):
            run_review.main("publish", Path("."))
        engine.publish.assert_not_called()

    def test_only_review_uses_federation_and_only_emits_a_flag(self):
        engine = Mock()
        calls = []

        def review(directory, model):
            calls.extend(model(role, "task") for role in ("claude", "codex"))
            return True

        engine.review.side_effect = review
        with (tempfile.TemporaryDirectory() as temp, patch.dict(sys.modules, engine=engine),
              patch.object(run_review, "gateway_token", return_value="ephemeral") as token,
              patch.object(run_review, "run_agent", side_effect=lambda role, task, key: key),
              patch.dict(os.environ, GITHUB_OUTPUT=str(Path(temp) / "output"))):
            run_review.main("prepare", Path(temp))
            token.assert_not_called()
            run_review.main("review", Path(temp))
            run_review.main("publish", Path(temp))
            token.assert_called_once_with()
            self.assertEqual(calls, ["ephemeral", "ephemeral"])
            self.assertEqual(Path(os.environ["GITHUB_OUTPUT"]).read_text(), "review=true\npublish=true\n")
            self.assertEqual(os.environ["LLM_API_KEY"], "ignored-personal-key")
