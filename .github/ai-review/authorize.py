"""Authorize a paid review using current GitHub repository permissions."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.parse import quote

BOT_ID = 41898282  # github-actions[bot]
COMMAND = re.compile(r"^[ \t]*/review(?:[ \t]+(full|stop))?[ \t]*\r?$", re.MULTILINE)
PAUSED = "<!-- zerobus-review:paused -->\nAutomated reviews paused until the next `/review`."
RESUMED = "<!-- zerobus-review:resumed -->\nAutomated reviews resumed."


def github(endpoint, *, pages=False, payload=None):
    cmd = ["gh", "api", "repos/" + os.environ["GITHUB_REPOSITORY"] + "/" + endpoint]
    if pages:
        cmd.extend(["--paginate", "--slurp"])
    if payload is not None:
        cmd.extend(["--method", "POST", "--input", "-"])
    result = subprocess.run(cmd, input=json.dumps(payload) if payload is not None else None,
                            capture_output=True, text=True, timeout=120)
    if result.returncode:
        raise RuntimeError(f"GitHub request to {endpoint.split('?')[0]} failed")
    data = json.loads(result.stdout)
    return [item for page in data for item in page] if pages else data


def review_request(event, payload, actor, triggering_actor):
    if payload["repository"]["owner"]["type"] != "Organization" or payload["sender"]["type"] != "User":
        return None
    # On a rerun GitHub retains the original actor's privileges. Check both people.
    people = {actor, triggering_actor, payload["sender"]["login"]}
    action = "auto"
    if event == "issue_comment":
        comment = payload["comment"]
        commands = COMMAND.findall(comment["body"])
        if (not payload["issue"].get("pull_request") or comment["user"]["type"] != "User"
                or len(commands) != 1):
            return None
        people.add(comment["user"]["login"])
        number = payload["issue"]["number"]
        action = commands[0] or "review"
    elif event == "pull_request_target":
        pr = payload["pull_request"]
        if pr["draft"] or pr["user"]["type"] != "User":
            return None
        people.add(pr["user"]["login"])
        number = pr["number"]
    elif event == "workflow_dispatch":
        number = payload["inputs"]["pr"]
        action = "full" if str(payload["inputs"].get("full_review")).lower() == "true" else "review"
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
    return number, action


def start(number, action, payload):
    """Serialize pause/resume with the review job. Only a fresh explicit request resumes."""
    if os.environ.get("DRY_RUN") == "true":
        return True
    if action == "stop" and os.environ["GITHUB_RUN_ATTEMPT"] != "1":
        return False
    comments = github(f"issues/{number}/comments?per_page=100", pages=True)
    paused = next((c["body"] == PAUSED for c in reversed(comments)
                   if c["user"] and c["user"]["id"] == BOT_ID and c["body"] in (PAUSED, RESUMED)), False)
    if paused and (action == "auto" or os.environ["GITHUB_RUN_ATTEMPT"] != "1"):
        return False
    if (action == "stop") != paused:
        github(f"issues/{number}/comments", payload={"body": PAUSED if action == "stop" else RESUMED})
    if "comment" in payload:
        github(f"issues/comments/{payload['comment']['id']}/reactions", payload={"content": "eyes"})
    return action != "stop"


if __name__ == "__main__":
    payload = json.loads(Path(os.environ["GITHUB_EVENT_PATH"]).read_text())
    request = review_request(os.environ["GITHUB_EVENT_NAME"], payload,
                             os.environ["GITHUB_ACTOR"], os.environ["GITHUB_TRIGGERING_ACTOR"])
    if request is None:
        print("::notice::AI review requires an organization member with repository write access.")
        sys.exit(1 if "--start" in sys.argv else 0)
    number, action = request
    with open(os.environ["GITHUB_OUTPUT"], "a") as outputs:
        if "--start" in sys.argv:
            if str(number) != os.environ["PR_NUMBER"] or action != os.environ["REVIEW_ACTION"]:
                sys.exit("Review request changed after authorization.")
            if start(number, action, payload):
                print("run=true", file=outputs)
        else:
            print(f"pr={number}", file=outputs)
            print(f"action={action}", file=outputs)
