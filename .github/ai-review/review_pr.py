"""Collect a pinned PR diff, then publish validated findings as a GitHub review."""

import argparse
import html
import json
import os
import re
import subprocess
from pathlib import Path

BOT_ID = 41898282  # github-actions[bot] on github.com
STAMP = re.compile(r"<!-- zerobus-ai-review:v1 ([0-9a-f]{40}) ([0-9a-f]{40}) -->")
HUNK = re.compile(r"^@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@")
PATCH_BYTES = 120_000
SDK_DIRS = {"rust", "python", "go", "purego", "purec", "cpp", "dotnet", "java", "typescript"}
ROOT = Path(__file__).resolve().parents[2]
SEVERITIES = ("Blocker", "Should fix", "Nit")


def github(endpoint, *, pages=False, payload=None):
    cmd = ["gh", "api", "repos/" + os.environ["GITHUB_REPOSITORY"] + "/" + endpoint]
    if pages:
        cmd.extend(["--paginate", "--slurp"])
    if payload is not None:
        cmd.extend(["--method", "POST", "--input", "-"])
    result = subprocess.run(cmd, input=json.dumps(payload) if payload is not None else None,
                            capture_output=True, text=True)
    if result.returncode:
        # The response can echo rejected comments. Avoid logging model or PR text.
        raise RuntimeError(f"GitHub request to {endpoint.split('?')[0]} failed") from None
    data = json.loads(result.stdout)
    return [item for page in data for item in page] if pages else data


def changed_lines(patch):
    """Map added/deleted lines to GitHub's RIGHT/LEFT review coordinates."""
    lines = set()
    old = new = None
    for row in patch.split("\n"):
        if header := HUNK.match(row):
            old, new = map(int, header.groups())
        elif old is not None and row.startswith("+"):
            lines.add(("RIGHT", new))
            new += 1
        elif old is not None and row.startswith("-"):
            lines.add(("LEFT", old))
            old += 1
        elif old is not None and row.startswith(" "):
            old += 1
            new += 1
    return lines


def baseline(reviews, base):
    for review in reversed(reviews):
        first_line = (review["body"] or "").partition("\n")[0]
        match = STAMP.fullmatch(first_line)
        if (match and review["user"] and review["user"]["id"] == BOT_ID
                and review["state"] == "COMMENTED" and match[1] == base
                and review["commit_id"] == match[2]):
            return match[2]
    return None


def select_scope(full_files, previous, head):
    if previous and previous != head:
        try:
            comparison = github(f"compare/{previous}...{head}?per_page=1")
        except RuntimeError:
            comparison = {}  # A force-push may have removed the old commit.
        changed = comparison.get("files", [])
        if (comparison.get("status") == "ahead"
                and comparison["merge_base_commit"]["sha"] == previous and len(changed) < 300):
            # Use full PR hunks for affected files so inline positions are always
            # relative to the PR, including after a rename or a partial revert.
            names = {f["filename"] for f in changed}
            names.update(f["previous_filename"] for f in changed if "previous_filename" in f)
            return [f for f in full_files if f["filename"] in names], previous
    return full_files, None


def prepare(number, force):
    endpoint = f"pulls/{number}"
    pr = github(endpoint)
    if pr["state"] != "open" or pr["draft"] or pr["base"]["ref"] != os.environ["DEFAULT_BRANCH"]:
        return None
    base, head = pr["base"]["sha"], pr["head"]["sha"]
    previous = None if force else baseline(github(endpoint + "/reviews?per_page=100", pages=True), base)
    if previous == head:
        return None

    files = github(endpoint + "/files?per_page=100", pages=True)
    selected, since = select_scope(files, previous, head)
    # The files endpoint supports at most 3,000 files per PR.
    omitted = max(pr["changed_files"] - len(files), 0)
    patches = []
    used = 0
    for file in selected:
        patch = file.get("patch", "")
        size = len(patch.encode())
        if size + used > PATCH_BYTES or len(changed_lines(patch)) != file["changes"]:
            omitted += 1
            continue
        # GitHub omits patches for binary changes. A pure rename still has useful metadata.
        if not patch and file["status"] != "renamed":
            omitted += 1
            continue
        patches.append({key: file[key] for key in ("filename", "previous_filename", "status", "patch")
                        if key in file})
        used += size

    fresh = github(endpoint)
    if not same_revision(fresh, base, head):
        raise RuntimeError("PR changed while collecting its diff. Request /review again.")
    return {"number": number, "base": base, "head": head, "since": since, "omitted": omitted,
            "title": pr["title"], "description": pr["body"] or "", "files": patches}


def same_revision(pr, base, head):
    return (pr["state"] == "open" and not pr["draft"] and pr["base"]["sha"] == base
            and pr["base"]["ref"] == os.environ["DEFAULT_BRANCH"] and pr["head"]["sha"] == head)


def guidance(files):
    paths = [ROOT / "CLAUDE.md"]
    scopes = {file[k].split("/", 1)[0] for file in files for k in ("filename", "previous_filename")
              if k in file}
    for sdk in sorted(scopes & SDK_DIRS):
        guide = ROOT / sdk / "CLAUDE.md"
        if guide.is_file():
            paths.append(guide)
    return "\n\n".join(f"# {p.relative_to(ROOT)}\n{p.read_text()}" for p in paths)


def plain(text):
    # Display model text literally, including markup, images and user mentions.
    return re.sub(r"([\\`*_{}\[\]()#+!|~.>-])", r"\\\1", html.escape(text)).replace("@", "@\u200b")


def review_payload(context, findings):
    paths = {f["filename"]: changed_lines(f.get("patch", "")) for f in context["files"]}
    head, since, omitted = context["head"], context["since"], context["omitted"]
    marker = (f"<!-- zerobus-ai-review:v1 {context['base']} {head} -->" if not omitted
              else "<!-- zerobus-ai-review:partial -->")
    scope = f"files changed since `{since[:12]}`" if since else "the full pull request"
    body = [marker, f"**Zerobus AI review** of {scope} at `{head[:12]}`."]
    if omitted:
        body.append(f"Partial coverage: {omitted} file(s) exceeded the input limit or lacked a complete patch.")
    body.append(f"{len(findings)} finding(s) in the reviewed changes.")
    comments = []
    for item in findings:
        path, side, line = item["path"], item["side"], item["line"]
        message = f"**{item['severity']}** — {plain(item['body'])}"
        if (side, line) in paths[path]:
            comments.append({"path": path, "side": side, "line": line, "body": message})
        else:
            body.append(f"{plain(path)} (line {line}) — {message}")
    return {"commit_id": head, "event": "COMMENT", "body": "\n\n".join(body), "comments": comments}


def publish(context, findings):
    endpoint = f"pulls/{context['number']}"
    if not same_revision(github(endpoint), context["base"], context["head"]):
        raise RuntimeError("PR changed before publication. Request /review again.")
    github(endpoint + "/reviews", payload=review_payload(context, findings))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("command", choices=("prepare", "publish"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    snapshot = args.directory / "context.json"
    if args.command == "prepare":
        context = prepare(int(os.environ["PR_NUMBER"]), os.environ["FULL_REVIEW"] == "true")
        if context is not None:
            snapshot.write_text(json.dumps(context))
        with open(os.environ["GITHUB_OUTPUT"], "a") as outputs:
            print("review=" + str(context is not None).lower(), file=outputs)
    else:
        publish(json.loads(snapshot.read_text()), json.loads((args.directory / "findings.json").read_text()))
