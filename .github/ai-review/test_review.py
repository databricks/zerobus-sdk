import hashlib
import io
import json
import os
import re
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import run_review


@patch.dict(os.environ, GATEWAY_BASE_URL="https://example.com/ai-gateway", LLM_API_KEY="dummy-key",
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
                self.assertEqual(run_review.run_agent(role, "request"), answer)
            answer = "dummy-key"
            with self.assertRaises(RuntimeError):
                run_review.run_agent("claude", "request")

    def test_missing_markers_and_oversized_input_fail(self):
        with patch.object(run_review.subprocess, "run", return_value=SimpleNamespace(returncode=0, stdout="")):
            with self.assertRaises(RuntimeError):
                run_review.run_agent("codex", "request")
            with self.assertRaises(ValueError):
                run_review.run_agent("codex", "x" * 500_001)
