# Pull request review

A GitHub `pull_request.opened` webhook starts a run. The `pr-reviewer` agent reads the pull
request through GitHub's hosted MCP server and rates the risk. When the diff leaves out
context, it reads whole files at the pull request's head commit. The server runs in
read-only mode and offers only two tools, `pull_request_read` and `get_file_contents`. The
agent can ask the reviewers a question. If it rates the risk high, a reviewer approves the
merge in the inbox.

## Files

1. `github-mcp.yaml`. The `RemoteMCPServer` for GitHub's hosted server, with the token
   from a Secret. The `/readonly` URL turns off every tool that writes, and the
   `X-MCP-Tools` header limits the server to `pull_request_read` and `get_file_contents`.
   If the header names a tool the server doesn't know, the server rejects every request.
   So if GitHub renames one of these tools, the review fails until you update the header.
2. `agent.yaml`. The `Harness` and the `Agent`, bound to those two tools.
3. `workflow.yaml`. The `EventSource` for the webhook, the `Workflow` and the
   `WorkflowTrigger`.
4. `ci.yaml`. A replacement for `workflow.yaml` that also waits for GitHub Actions to pass
   on the pull request's head commit before the run completes. Its `EventSource` keys
   `check_suite` events on `<repo>@<head sha>`. Its trigger also starts a fresh review on
   `pull_request.synchronize`, so each push gets a review, and keys its runs on the pull
   request with `policy: replace`, so a push during a review cancels it and reviews the
   new head. The objects have the same names as in `workflow.yaml`, so apply one file or
   the other.

## Fill in

- A GitHub fine-grained token with two read-only permissions on the repositories you
  review: Pull requests, for the pull request and its diff, and Contents, for whole files.
  The token can write whatever its permissions allow, so grant only these two. Store it
  with the `Bearer ` prefix:

  ```sh
  kubectl -n kagent create secret generic github-mcp \
    --from-literal=authorization="Bearer $GITHUB_TOKEN"
  ```

- The webhook secret:

  ```sh
  kubectl -n kagent create secret generic github-hook \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret github-hook kworkflow.dev/event-sources=github
  ```

- In `agent.yaml`, the Harness's `workerPoolRef` and `snapshotPolicy.location`.
- In `workflow.yaml`, the `reviewers` users, who must exist in the inbox tokens or sign in
  through OIDC.

## Try it

Point a repository webhook at `POST /hooks/kagent/github` on the kagent-workflows server
Service, with content type `application/json` and the secret above. If GitHub can't reach
the server, `test/e2e/send-github-pr.sh` replays a real pull request as a signed delivery.

With `ci.yaml`, the webhook also needs the "Check suites" event. The `ci` step waits up to
two hours for a successful GitHub Actions suite on the head commit. If the suite passes
while the review is still running, the run keeps it, and the step ends as soon as it
starts. Without a webhook, `test/e2e/send-github-check-suite.sh <owner/repo> <sha>
<server-url>` replays the commit's latest GitHub Actions suite. Upgrade the worker before
you apply `ci.yaml`, because an older worker fails a `waitEvent` step.
