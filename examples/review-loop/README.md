# Review loop

A GitHub issue labelled `kworkflow` starts a run. The `coder` agent fixes the issue and
pushes a commit, the repository's CI workflow checks the commit, and the `reviewer` agent
reviews it. A maintainer approves the merge in the inbox. A CI run that fails or times out,
a review that asks for changes or a rejection sends the run back to `coder`, which continues
the same kagent conversation and gets the feedback in its data. After five rounds, after a
CI run that ends any other way, or when the reviewer twice gives no verdict, a maintainer
decides whether to take the issue over. The README's
[issue to pull request](../../README.md#software-factory) use case adds a planner and a plan
approval before `implement`.

```mermaid
flowchart LR
  implement --> ci
  ci -- failure or timed_out --> implement
  ci -- success, skipped or neutral --> review
  ci -- any other conclusion --> stuck
  review -- changes --> implement
  review -- approve --> approve
  review -- no verdict --> review
  review -- no verdict again --> stuck
  approve -- rejected --> implement
  approve -- a message --> review
  approve -- approved --> done([end])
  implement -- 6th visit, skipped --> stuck
  stuck --> done
```

A maintainer can also start a run without the trigger, through the inbox, as
[starting a run](../../docs/runtime.md#starting-a-run) describes. The body carries the input
the trigger would map, such as `{"input": {"issue": 6, "repo": "o/r", "title": "Issue 6"}}`.

In Slack, a maintainer writes `@kworkflow fix issue 6 in o/r` in the channel that shows this
Workflow's runs. `allowedStarters.requests` declares that phrase. `conversation.place: channel` gives
the run a channel of its own, with its checklist, questions and answers, and the thread of the
message links there and says how the run ended. A run that the trigger starts shows in a thread. The
phrase gives no title, so the Workflow does without one. See [ask for a run](../../docs/slack.md#ask-for-a-run).

When `coder` pauses with a question, `askFirst` sends it to `reviewer` first, in the conversation in
which it reviewed the last commit. So `coder` can ask what a finding means without a maintainer. The
answer changes neither the review nor its verdict, and the run's Slack thread says "In *Write the fix*,
I checked what I did in *Review the fix*." A maintainer gets the question in the first round, before
any review, and when `reviewer` gives no answer in five minutes. The `maintainers` also decide each tool of
`coder` that needs an approval. [When the agent asks a
question](../../docs/runtime.md#when-the-agent-asks-a-question) has the rest.

While a run is open, a maintainer can read which stage it is in, what is done and what is left, how
its approvals ended and the open tasks assigned to them with `GET /v1/runs/kagent/<id>`, as
[where a run is](../../docs/runtime.md#where-a-run-is) describes. `<id>` is the run's ID
without `run/kagent/`. `conversation.title` names the issue in that answer and in the first
line of the run's Slack thread. `conversation.checklist` is the list of stages under it, and each
stage's `description` is its row there and in lines such as "I'm on to the next step: *Write the fix*." The `report` of
`implement`, `ci` and `review` is a message in the thread when the stage ends, such as the reviewer's findings or
the address of a failed CI run. `approve` has none, because a reason
typed in the inbox is private. A maintainer who writes in the thread while `coder` or `reviewer` works
sees there what the agent said back, because the thread shows the `report` on that reply.
`conversation.detail: full` also posts, as the agents work, what they write between tool calls and a line for each
tool call: its name, whether it failed and one line of its command, file, search or URL. kworkflow hides tokens, keys and
passwords of known shapes there, and can't hide a secret that looks like any other word, so use it only where
everyone in the thread may read what the agents run. Leave it out, or write `short`, for a thread with a count of tool
calls and nothing more.
The reports never show JSON, also when a reply is broken JSON (`TestReviewLoopReportsShowNoJSON`).
`conversation.result` ends the thread with what the maintainer can do next, buttons for the pull
request and the branch, and the reviewer's last words. It does so for a run that failed or was
stopped too. Everyone in the channel reads these texts, so the agents must keep secrets out of them.

A maintainer can also send the run a message, such as a hint for the
coder, with `POST /v1/runs/kagent/<id>/messages`. `conversation.allowedSenders` lets the
run's verified initiator, through `starter`, and the `maintainers` send. While the coder works, it
gets the message as [another turn](../../docs/runtime.md#a-message-while-an-agent-works) when it
finishes, and `ci` waits for the commit that this turn's reply names. When that reply names none,
`ci` waits for the coder's first commit, and the approval names that one. While the run waits
for CI, a message ends the wait and the coder gets it at once, because
[`messagesTo`](../../docs/stages.md#send-messages-to-one-agent) lists `implement`. The run then waits for CI
on the commit that the coder names, which is the same one when it only answered a question. Such a visit
doesn't count as one of the five rounds.

This example trusts the `sha` in the coder's reply. A coder that pushes a commit for a message and answers in
prose leaves the old `sha` there, so CI's result and the review can be of an older commit than the branch has.
In a workflow for a real repository, take the commit from GitHub's events. A `workflow_run` event has it in
`workflow_run.head_sha`.

A maintainer who can't wait until the coder finishes ends its turn with
`POST /v1/runs/kagent/<id>/interrupt` and the message's number, as in `{"message": 1}`. The coder
then reads the message at once and
[goes on with its task](../../docs/runtime.md#interrupt-an-agent).

A reply in the run's Slack thread is such a message too. `conversation.agent` names the
`coordinator`, which answers it in the thread, from where the run is, each stage's `report` and
what the thread shows, such as the title of the merge approval. So it can say whether CI passed and
what the reviewer asked for. It answers while `coder` works, and it can't change the run, as
[an agent that answers in the thread](../../docs/slack.md#an-agent-that-answers) describes. Maintainers can
[talk to each other](../../docs/slack.md#talk-to-each-other-in-a-runs-thread) there: a reply that mentions a
person and not the bot isn't for the run.

At the merge approval, a maintainer can ask the reviewer about the change with a message, such as a
reply in the Slack thread. `coordinator` doesn't answer that one. `messagesTo` lists `review`, which
worked last, so the message closes the approval and goes to the reviewer, which continues its conversation. The approval opens again as a
new task, with what the reviewer said in its body. When the maintainer asks for a
change, the reviewer's verdict is `changes` and the run goes back to `coder`. Questions don't
use up the visits that a rejection needs.

[Stages](../../docs/stages.md) explains each part of this workflow.
`TestReviewLoopThroughTheBinaries` in `test/e2e` applies `workflow.yaml` unchanged and runs
it through the worker and server binaries with signed GitHub deliveries.

## Files

`workflow.yaml` holds the `EventSource` for the webhook, the `Workflow` and the
`WorkflowTrigger`. The `EventSource` is the one in [`pr-review/ci.yaml`](../pr-review/)
plus a `workflowRun` key, which keys `workflow_run` events on `<repo>@<head sha>`. Applying
it keeps `pr-review` working. Applying `pr-review/ci.yaml` after it removes the key, and
the `ci` stage then waits until its timeout.

The example has no agents. Coding agents differ in their runtime and in how they push to
GitHub, so bring your own and name them `coder` and `reviewer`, or change `agentRef` in
the workflow. `coordinator` needs only a model. Without an Agent of that name, the thread gets
fixed answers. `coder` and `reviewer` must do
the following:

- `coder` pushes a commit to the branch `kw/issue-<number>`, opens or updates the pull
  request, and replies with JSON such as `{"sha": "<full 40-character commit SHA>"}`. It
  must reply with a new commit on each visit, because the `ci` stage never takes a
  workflow run event that an earlier visit took. [GitHub access](../../docs/github-access.md)
  covers its credentials.
- `reviewer` reads the commit and replies with JSON such as
  `{"verdict": "approve", "findings": []}` or
  `{"verdict": "changes", "findings": ["<what to change>"]}`, plus an `answer` string when
  a maintainer sent it messages. It answers `coder`'s questions in the JSON that the question asks for, with
  its usual tools, so give it only tools that read. When its last
  reply is without one of those verdicts, the run asks it once more, and then goes to `stuck`. That
  holds after an approval too, so "X is broken" in answer to a message takes the approval back. The `pr-reviewer` agent in
  [`pr-review`](../pr-review/) can read a commit but replies with a different shape, so
  change its system prompt.

## Fill in

- Replace `YOUR-CI-WORKFLOW` in the `ci` stage's filter with the `name` of the GitHub
  Actions workflow that checks the branch. GitHub sends a `workflow_run`
  event for each workflow file, and the stage waits for that one.
- Make that workflow run once per commit. The `ci` stage takes the first completed run on
  the commit, so if the workflow runs on both `push` and `pull_request`, or someone re-runs
  a failed run, a failure that came first sends the run back to `coder` even when a later
  run passes. [Waits in loops](../../docs/stages.md#waits-in-loops) explains why.
- The webhook secret:

  ```sh
  kubectl -n kagent create secret generic github-hook \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret github-hook kworkflow.dev/event-sources=github
  ```

- The `maintainers` users, who must exist in the inbox tokens or sign in through OIDC.

Two runs for one issue would push to the same branch. The Workflow's
`allowedStarters.concurrencyKey` and the trigger's `concurrency` render the same key, and the trigger's
`group` is the Workflow's name, so one run is open per issue. Labelling the issue again starts
nothing, and a maintainer who asks again gets a link to the open run. [Concurrency
keys](../../docs/runtime.md#runs-that-people-and-agents-ask-for) describes the options.

## Try it

Point a repository webhook at `POST /hooks/kagent/github` on the kworkflow server
Service, with content type `application/json`, the secret above, and the "Issues" and
"Workflow runs" events. Label an issue `kworkflow`.

If GitHub can't reach the server, replay the CI workflow's latest run on the commit that
`coder` reported. Set `GITHUB_WEBHOOK_SECRET` to the secret above, and `REPO`, `SHA` and
`SERVER` to the repository, the commit and the server's URL:

```sh
run="$(gh api "repos/$REPO/actions/runs?head_sha=$SHA" \
  --jq '[.workflow_runs[] | select(.name == "YOUR-CI-WORKFLOW" and .status == "completed")] | max_by(.id)')"
body="$(gh api "repos/$REPO" | jq -c --argjson run "$run" \
  '{action: "completed", workflow_run: $run, workflow: {name: $run.name}, repository: .}')"
curl -sS -X POST "$SERVER/hooks/kagent/github" \
  -H 'Content-Type: application/json' -H 'X-GitHub-Event: workflow_run' \
  -H "X-Hub-Signature-256: sha256=$(printf '%s' "$body" | openssl dgst -sha256 -hmac "$GITHUB_WEBHOOK_SECRET" | awk '{print $NF}')" \
  --data-binary "$body"
```
