# Setting up automated PR reviews

[AI PR Review](../workflows/ai-review.yml) posts advisory reviews as
`github-actions[bot]` using the job's built-in GitHub token. It needs no
personal account or separate GitHub App. A Databricks service principal
queries models in the team's AI Gateway workspace. The job exchanges
a GitHub OIDC identity for a short-lived workspace token. Both model clients
use that token. Do not configure a personal model key or client secret.

## Configure the identities

1. Restrict the GitHub environment `ai-review` to the `main` branch. Only
   trusted workflows on that branch should be able to use this identity.
2. Assign a dedicated service principal to the team's workspace and grant
   it permission to query only the two approved model endpoints. Check that
   the runner can reach the workspace and that usage goes to the team budget.
3. Add a [GitHub Actions federation policy](https://docs.databricks.com/aws/en/dev-tools/auth/provider-github)
   to that principal. Use issuer `https://token.actions.githubusercontent.com`,
   the Databricks account ID as the audience, and the exact subject for this
   repository's environment. With GitHub's name-based subject, the value is
   `repo:databricks/zerobus-sdk:environment:ai-review`. If the repository uses
   immutable IDs, use its corresponding ID-based subject.
4. Publish the reviewed engine archive to an immutable path readable by the
   workflow's package registry identity. Pin its SHA-256 digest. The archive
   must provide `engine.py` with the `prepare`, `review` and `publish` entry
   points used by [the launcher](run_review.py).

In **Settings → Environments → ai-review**, configure the following settings.

| Kind | Name | Value |
| --- | --- | --- |
| Secret | `AI_REVIEW_BUNDLE_PATH` | Archive path relative to the registry's Artifactory root |
| Secret | `AI_REVIEW_BUNDLE_SHA256` | Lowercase SHA-256 hex digest of the archive |
| Secret | `GATEWAY_BASE_URL` | HTTPS workspace URL followed by `/ai-gateway` |
| Variable | `DATABRICKS_ACCOUNT_ID` | Audience from the federation policy |
| Variable | `DATABRICKS_CLIENT_ID` | Service principal's application UUID |
| Variable | `AI_REVIEW_CLAUDE_MODEL` | Claude model ID on the gateway's Anthropic route |
| Variable | `AI_REVIEW_CODEX_MODEL` | Codex model ID on the gateway's OpenAI Responses route |

## Verify and enable

1. Leave the **repository** variable `AI_REVIEW_ENABLED` unset. After the
   workflow lands on `main`, use **Actions → AI PR Review → Run workflow** on
   `main`. Enter an open, non-draft test PR targeting `main` and select
   `full_review`. Keep `dry_run` checked. This uses model budget but leaves
   the PR untouched. Check that the **Report dry run** step succeeded and
   that the gateway attributes usage to the service principal.
2. Stop the previous reviewer for this repository and let outstanding reviews
   finish. Run the workflow again with `dry_run` unchecked on the test PR.
   Verify that the review author is `github-actions[bot]` and the review is
   a comment. Only the bot's own reviews count as previous rounds.
3. Set `AI_REVIEW_ENABLED=true` in **Settings → Secrets and variables →
   Actions → Variables**. Test [the commands](../../CONTRIBUTING.md#automated-review)
   and a follow-up on the test PR.

To stop automatic and comment-triggered reviews, clear `AI_REVIEW_ENABLED`
and cancel pending and running jobs. Manual runs remain available. Disable
the workflow to stop manual runs too.

Run the offline tests from the repository root with
`python3 -B -m unittest discover -s .github/ai-review -v`.
