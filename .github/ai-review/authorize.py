"""Authorize a paid review using current GitHub repository permissions."""

import json
import os
import re
import sys
from pathlib import Path
from urllib.parse import quote

from review_pr import github


def review_request(event, payload, actor, triggering_actor):
    if payload["repository"]["owner"]["type"] != "Organization" or payload["sender"]["type"] != "User":
        return None
    # On a rerun GitHub retains the original actor's privileges. Check both people.
    people = {actor, triggering_actor, payload["sender"]["login"]}
    full = False
    if event == "issue_comment":
        comment = payload["comment"]
        command = comment["body"].strip()
        if (not payload["issue"].get("pull_request") or comment["user"]["type"] != "User"
                or command not in ("/review", "/review full")):
            return None
        people.add(comment["user"]["login"])
        number = payload["issue"]["number"]
        full = command == "/review full"
    elif event == "pull_request_target":
        pr = payload["pull_request"]
        if pr["draft"] or pr["user"]["type"] != "User":
            return None
        people.add(pr["user"]["login"])
        number = pr["number"]
    elif event == "workflow_dispatch":
        number = payload["inputs"]["pr"]
        full = str(payload["inputs"].get("full_review")).lower() == "true"
    else:
        return None
    if not re.fullmatch(r"[1-9][0-9]*", str(number)) or not all(people):
        return None

    writers = set()
    for login in people:
        permission = github(f"collaborators/{quote(login, safe='')}/permission")
        if permission["permission"] not in ("write", "maintain", "admin") or permission["user"]["type"] != "User":
            return None
        writers.add(permission["user"]["id"])

    # GitHub's outside affiliation includes direct collaborators who are not
    # organization members. It also works when a member's membership is private.
    outside = github("collaborators?affiliation=outside&per_page=100", pages=True)
    if any(person["id"] in writers for person in outside):
        return None
    return number, full


if __name__ == "__main__":
    request = review_request(os.environ["GITHUB_EVENT_NAME"],
                             json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text()),
                             os.environ["GITHUB_ACTOR"], os.environ["GITHUB_TRIGGERING_ACTOR"])
    if request is None:
        print("::notice::AI review requires an organization member with repository write access.")
        sys.exit(1 if "--require" in sys.argv else 0)
    number, full = request
    with open(os.environ["GITHUB_OUTPUT"], "a") as outputs:
        print(f"pr={number}", file=outputs)
        print(f"full={str(full).lower()}", file=outputs)
