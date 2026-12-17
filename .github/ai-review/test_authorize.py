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
                for command, full in (("/review", False), ("/review full", True)):
                    with self.subTest(login=login, command=command):
                        self.comment(login, command)
                        self.assertEqual(self.request("issue_comment", actor=login), (42, full))
            for login in ("outsider", "reader"):
                for command in ("/review", "/review full"):
                    self.comment(login, command)
                    self.assertIsNone(self.request("issue_comment", actor=login))

    def test_automatic_review_checks_both_event_actor_and_pr_author(self):
        with patch.object(authorize, "github", self.api):
            for author, actor in (("member", "outsider"), ("outsider", "member"),
                                  ("outsider", "outsider"), ("member", "maintainer")):
                self.payload["pull_request"] = {"number": 42, "draft": False,
                                                "user": {"login": author, "type": "User"}}
                expected = None if "outsider" in (author, actor) else (42, False)
                self.assertEqual(self.request("pull_request_target", actor), expected)

    def test_dispatch_and_reruns_check_current_requester(self):
        self.payload["inputs"] = {"pr": "42", "full_review": True}
        with patch.object(authorize, "github", self.api):
            self.assertIsNone(self.request("workflow_dispatch", actor="outsider"))
            self.assertIsNone(self.request("workflow_dispatch", rerun_by="outsider"))
            self.assertEqual(self.request("workflow_dispatch", rerun_by="admin"), ("42", True))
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
