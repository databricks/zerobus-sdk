import os
import unittest
from unittest.mock import patch

import authorize


class AuthorizationTests(unittest.TestCase):
    def setUp(self):
        self.payload = {"repository": {"owner": {"type": "Organization"}},
                        "sender": {"type": "User", "login": "member"}}
        self.permissions = {
            "member": (1, "write"), "admin": (2, "admin"), "maintainer": (3, "maintain"),
            "outsider": (4, "write"), "reader": (5, "read"),
        }

    def api(self, endpoint, *, pages=False):
        if endpoint == "collaborators?affiliation=outside&per_page=100":
            self.assertTrue(pages, "Membership checks must read every page")
            return [{"id": 4}]
        _, login, _ = endpoint.split("/")
        user_id, level = self.permissions[login]
        return {"permission": level, "user": {"id": user_id, "type": "User"}}

    def request(self, event, actor="member", rerun_by=None):
        self.payload["sender"]["login"] = actor
        return authorize.review_request(event, self.payload, actor, rerun_by or actor)

    def comment(self, author, body="/review"):
        self.payload.update(issue={"number": 42, "pull_request": {"url": "example"}},
                            comment={"body": body, "user": {"login": author, "type": "User"}})

    def test_commands_require_membership_and_write(self):
        with patch.object(authorize, "github", self.api):
            for login in ("member", "admin", "maintainer"):
                for command, action in (("/review", "review"), ("please\r\n/review full\r\n", "full"),
                                        ("/review stop", "stop")):
                    with self.subTest(login=login, command=command):
                        self.comment(login, command)
                        self.assertEqual(self.request("issue_comment", actor=login), (42, action))
            for login in ("outsider", "reader"):
                for command in ("/review", "/review full", "/review stop"):
                    self.comment(login, command)
                    self.assertIsNone(self.request("issue_comment", actor=login))

    def test_automatic_review_checks_both_event_actor_and_pr_author(self):
        with patch.object(authorize, "github", self.api):
            for author, actor in (("member", "outsider"), ("outsider", "member"),
                                  ("outsider", "outsider"), ("member", "maintainer")):
                self.payload["pull_request"] = {"number": 42, "draft": False,
                                                "user": {"login": author, "type": "User"}}
                expected = None if "outsider" in (author, actor) else (42, "auto")
                self.assertEqual(self.request("pull_request_target", actor), expected)

    def test_dispatch_and_reruns_check_current_requester(self):
        self.payload["inputs"] = {"pr": "42", "full_review": True}
        with patch.object(authorize, "github", self.api):
            self.assertIsNone(self.request("workflow_dispatch", actor="outsider"))
            self.assertIsNone(self.request("workflow_dispatch", rerun_by="outsider"))
            self.assertEqual(self.request("workflow_dispatch", rerun_by="admin"), ("42", "full"))
            self.comment("member")
            self.assertIsNone(self.request("issue_comment", rerun_by="outsider"))

    def test_reject_bots_and_non_commands_before_looking_up_permissions(self):
        with patch.object(authorize, "github") as api:
            self.comment("member", "/review something")
            self.assertIsNone(self.request("issue_comment"))
            self.comment("member")
            self.payload["comment"]["user"]["type"] = "Bot"
            self.assertIsNone(self.request("issue_comment"))
            api.assert_not_called()

    def test_affiliation_lookup_failure_stops_the_run(self):
        self.comment("member")
        with patch.object(authorize, "github", side_effect=[
            self.api("collaborators/member/permission"), RuntimeError("GitHub unavailable"),
        ]):
            with self.assertRaises(RuntimeError):
                self.request("issue_comment")

    def test_multiple_commands_are_ambiguous(self):
        with patch.object(authorize, "github") as api:
            self.comment("member", "/review\n/review stop")
            self.assertIsNone(self.request("issue_comment"))
            api.assert_not_called()

    @patch.dict(os.environ, GITHUB_RUN_ATTEMPT="1")
    def test_pause_survives_fresh_runner_and_ignores_imitations(self):
        comments = []

        def api(endpoint, *, pages=False, payload=None):
            if pages:
                return comments
            comments.append({"user": {"id": authorize.BOT_ID}, "body": payload["body"]})

        with patch.object(authorize, "github", api):
            self.assertFalse(authorize.start(42, "stop", {}))
            comments.append({"user": {"id": 9}, "body": authorize.RESUMED})
            self.assertFalse(authorize.start(42, "auto", {}))
            with patch.dict(os.environ, GITHUB_RUN_ATTEMPT="2"):
                self.assertFalse(authorize.start(42, "review", {}))
            self.assertTrue(authorize.start(42, "full", {}))
            self.assertTrue(authorize.start(42, "auto", {}))

    @patch.dict(os.environ, GITHUB_RUN_ATTEMPT="1")
    def test_acknowledge_the_requested_comment(self):
        with patch.object(authorize, "github", return_value=[]) as api:
            self.assertTrue(authorize.start(42, "review", {"comment": {"id": 123}}))
            api.assert_called_with("issues/comments/123/reactions", payload={"content": "eyes"})

    def test_bot_and_draft_events_cannot_start_automatic_review(self):
        with patch.object(authorize, "github") as api:
            self.payload["pull_request"] = {"number": 42, "draft": True,
                                            "user": {"login": "member", "type": "User"}}
            self.assertIsNone(self.request("pull_request_target"))
            self.payload["pull_request"]["draft"] = False
            self.payload["sender"]["type"] = "Bot"
            self.assertIsNone(self.request("pull_request_target"))
            api.assert_not_called()

    @patch.dict(os.environ, DRY_RUN="true")
    def test_dry_run_leaves_the_pr_and_pause_state_untouched(self):
        with patch.object(authorize, "github") as github:
            self.assertTrue(authorize.start(42, "full", {}))
            github.assert_not_called()
