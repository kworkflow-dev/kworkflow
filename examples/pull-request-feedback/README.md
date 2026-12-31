# Pull request feedback

A GitHub issue labelled `kworkflow` starts a run. The `planner` agent reads the issue and says in the run's Slack
thread what it is about. Then it plans the fix, a maintainer approves
the plan, and the `coder` agent opens a pull request. Then the run waits for whatever happens to the pull
request: a review, a comment, a failed CI run, the merge.

```mermaid
flowchart LR
  read --> plan --> approvePlan --> implement --> opened --> feedback
  feedback -- a review, a comment or failed CI --> implement
  implement --> feedback
  feedback -- merged or closed --> done([end])
```

- **What the issue is about.** Not everyone in the channel knows the issue, so the thread's first message shows its
  title, a summary and a link, through `conversation.about`. `read` is a stage of its own because a step has its
  result only when it ends, and `plan` ends with the whole plan. It costs one more turn of `planner`. `plan` goes on
  in the same session. A summary that nobody can read shows nothing, and the run goes on. When `planner` fails or takes over 10
  minutes in `read`, the run fails there, before there is a plan. `TestWhatTheThreadSaysOfTheIssue` has the replies.
- **The plan is a document.** `plan` has a `document`, so the run counts a version each time the words of the plan
  change. Its text is the `plan` field of `planner`'s reply, or else the first reply of the visit when it is prose with
  no `{"` in it and there is no version yet, or nothing. A later reply, an answer in JSON and a reply with broken JSON
  keep the last version. The approval has no `body`, so it shows the text, and the web inbox adds "Plan, version 2" with the earlier versions behind a click. `coder` gets the same text from
  `steps.plan.document.text`. With no version `plan` runs again, three times at most, and then the thread says "I've
  tried *Plan the fix* as many times as I'm allowed", so nobody approves or codes on nothing.
  - The thread's news of the plan is the `report`. It shows all that `planner` said, answers included, and the
    approval shows only the plan.
  - Limits: a planner that writes its plan only in prose can't change it when the run goes back to `plan` or a person
    asks, and people see the old plan, so ask for the `plan` field. A question asked before the first plan and answered
    only in prose can show up as the plan. The person sees it at the approval and rejects it.
  - The [stage guide](../../docs/stages.md#keep-a-plan-as-a-document) has the rules. `TestWhatTheApproverOfAPlanReads`
    and `TestAnAnswerAtThePlanApprovalIsNotThePlan` have the replies.
- **One wait for everything.** The `pullRequest` key gives reviews, comments, CI runs and the merge one
  correlation value, the pull request's number. `feedback` returns all that came since its last visit in
  `output.events`. GitHub sends a review and each of its comments as separate events, so `collectFor` keeps the wait
  open for 30 seconds after the first. A review with ten comments is then usually one round of `coder` and not eleven.
- **GitHub keeps track.** `opened` learns the pull request's number from GitHub's event for the branch.
  `coder` reports no number and no commit. Anyone can fork a public repository and open a pull request from a branch
  named `kw/issue-3`. Without the test of `head.repo` in the filter of `opened`, the run would take that pull request
  for its own, and its author could end the run by closing it.
- **What people see in Slack.** Each message says what happened and not which step the run is on. `coder` replies with a
  `summary` of two sentences for people and the `details` for its next round, and the thread shows the summary, a reply
  in prose, or a plain sentence when neither is there (`TestWhatTheThreadSaysOfTheFix`). `opened` links to the pull
  request, which the first message then does too. While the run waits, `asks` says "Your turn: Review pull request #7 and
  merge it, or comment there if you want changes."
- **The checks first.** Until the workflows `CI` and `Lint` are each green on the newest commit, `now` says
  "Waiting for a green CI and Lint on the newest commit" in place of "Your turn". It reads `arrived`, every event
  that came for the pull request, so a comment that needs no push leaves the checks green, and a push by anyone
  starts the count again. The newest commit is the one of the push with the latest `pull_request.updated_at`, and not
  of the push that came last. Of each workflow run, `now` counts the attempt with the highest `run_attempt`, and no
  cancelled one. A later run of the same workflow for the same trigger, with a higher `run_number`, replaces a run
  unless it was cancelled. A workflow is green when it has such a run and each of them passed, or skipped all its jobs. So a
  run that fails when someone runs it again takes the green away, and a run that a newer one cancelled doesn't. The
  text decides nothing. A failed run goes to `coder` through the `filter`, and people can comment or merge while a
  check has no result, also one that never reports. `TestAWaitsTextsFollowWhatArrived` and
  `TestTheExamplesChecksAreGreen` run the cases.
- **What people write on GitHub.** `show` puts each review and comment in the run's thread, also while `coder` works, and
  each failed CI run, so that people read why `coder` starts again. The thread then says "I'm looking into it." A
  review and its comments from one author are one message with its Markdown, a comment that comes after something else was posted below is a new one, and an edited or deleted comment changes there. A comment by somebody who isn't
  on the list shows as "(I'm not acting on this)". It needs the [Slack bridge](../../docs/slack.md).
- **The end.** The run ends when the pull request is merged or closed, and `output.merged` says which. Until
  then it can wait two weeks for the next event, and then it fails with `StepTimedOut`.
- **Messages.** A maintainer's [message](../../docs/runtime.md#messages-to-a-run) goes to `planner` before the
  approval and to `coder` after it, also while the run waits.
- **Rounds.** `coder` gets at most 20 rounds. The next one fails the run with `MaxVisitsExceeded`, and the
  pull request stays as it is.

[`review-loop`](../review-loop/) is the other shape: CI and a reviewer agent run as stages of the run, before
a person sees the change. [Wait for feedback](../../docs/stages.md#wait-for-feedback) explains the wait.
`TestThePullRequestFeedbackExample` in `internal/engine` runs this Workflow with a fake agent.

## Fill in

- The `coder` and `planner` agents. `coder` pushes to `kw/issue-<number>` and opens the pull request, and
  [GitHub access](../../docs/github-access.md) covers its credentials. `planner` reads the
  repository and comments on the issue.
- In the `now` of `feedback`, the names of the GitHub Actions workflows that must pass, in place of `CI` and `Lint`.
- In the filter of `feedback`, the GitHub logins whose words `coder` follows, in place of `alice` and `bob`.
  Leave out the account that `coder` writes as. Put that account's login in `show.filter`, in place of `coder`.
- For a public repository, the same logins in the `pullRequest` key, so that comments of strangers reach no run and don't show in its thread. Each
  event with the key is a signal to the run, and
  [Temporal takes 10,000](../../docs/runtime.md#stages) for one run. Give the key an empty list for the others.
- The `maintainers` users, who must exist in the inbox tokens or sign in through OIDC.
- The webhook secret:

  ```sh
  kubectl -n kagent create secret generic github-hook \
    --from-literal=current="$(openssl rand -hex 32)"
  kubectl -n kagent annotate secret github-hook kworkflow.dev/event-sources=github-pull-requests
  ```

Point a repository webhook at `POST /hooks/kagent/github-pull-requests` on the kworkflow server Service, with
content type `application/json`, the secret above, and the events "Issues", "Issue comments", "Pull requests",
"Pull request reviews", "Pull request review comments" and "Workflow runs". GitHub lists no pull request in the
CI runs of a fork's branch, so `coder` must push to the repository itself.
