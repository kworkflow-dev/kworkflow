# Stages

This guide shows how to write a Workflow whose run can go back to an earlier step, such as
a review that sends a change back to the agent that wrote it. It works through
[`examples/review-loop`](../examples/review-loop/), which
`TestReviewLoopThroughTheBinaries` in `test/e2e` applies unchanged and runs through the
worker and server binaries with signed GitHub deliveries. [Stages in How runs behave](runtime.md#stages) is the reference for how a run
executes stages, and the [CRD reference](api-reference.md) lists every field.

## When to use stages

A Workflow sets `steps` or `stages`, never both.

- Use `steps` when the run goes forward only. Each step runs once, in order, and `if`
  skips one. Most workflows are steps.
- Use `stages` when a later result can send the run back: a review that asks for changes,
  a CI run that fails, a person who rejects a change, or a poll that hasn't seen what it
  waits for.

Don't use stages to retry a failed agent call. `retry.maxAttempts` on the step does that.
Roll out the controller and the worker before you apply a Workflow with stages, because
older ones can't run it.

## The shape

The review loop has five stages:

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
  approve -- approved --> done([end])
  implement -- 6th visit, skipped --> stuck
  stuck --> done
```

A smaller version, without the CI wait and the cap, reads:

```yaml
spec:
  humanPolicies:
    maintainers:
      users: [alice, bob]
  start: implement
  stages:
    implement:
      description: Write the fix
      agent:
        agentRef: {name: coder}
        message: 'Fix issue ${{ input.issue }}. Reply with JSON: {"sha": "<commit>"}.'
      next:
        - to: review
    review:
      description: Review the fix
      agent:
        agentRef: {name: reviewer}
        message: 'Review commit ${{ steps.implement.output.data.sha }}. Reply with JSON: {"verdict": "approve" or "changes", "findings": [...]}.'
      next:
        - when: has(steps.review.output.data.verdict) && steps.review.output.data.verdict == 'changes'
          to: implement
        - when: steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'
          to: approve
        - to: stuck
    approve:
      description: Approve the merge
      approval:
        policy: maintainers
        title: Merge ${{ steps.implement.output.data.sha }}?
      next:
        - to: end
    stuck:
      description: Decide whether to take the issue over
      approval:
        policy: maintainers
        title: The review of ${{ steps.implement.output.data.sha }} couldn't be read. Take it over?
      next:
        - to: end
```

- `start` names the first stage.
- `stages` maps each stage's name to a step without `name`. A stage can be any kind of
  step, and `if`, `timeout`, `retry` and the other step fields work as they do in `steps`.
- `next` is the list of transitions the run picks from after the stage. The run takes the
  first transition whose `when` is true. Only the last transition leaves out `when`, so
  one is always taken.
- `to` names the next stage, or `end`, which ends the run and renders `output`.

A stage reads `steps.<stage>` of itself and of every stage with a path to it. In the
example, `implement` can read `review` and `approve`, because both lead back to it. A
stage that hasn't run yet reads as `pending`, with an empty `output`. Each stage keeps
only the result of its latest visit.

## Describe each stage

A run's Slack thread lists what is done, what the run does now and what is left. Give each
stage a `description`, so the thread says it in words that a reader knows:

```yaml
pushed:
  description: Wait for the coder's new commit
  waitEvent:
    sourceRef: {name: github}
    correlation: {key: commit, value: "${{ input.repo + '@' + steps.implement.output.data.sha }}"}
  next: [{to: review}]
```

The thread then says "Now: *Wait for the coder's new commit*." Without the description it says
"Waiting for *pushed*."

- Write a short instruction, such as "Write the fix". The same text is a row of the checklist, and
  also stands in "I couldn't finish *Write the fix*".
- Say in a wait's description that it waits, and for what. The thread doesn't add "Waiting for".
- Keep the description of a stage where an agent works to 38 characters, because
  [Slack's status line](slack.md#the-status-line) cuts a longer one.
- It is one line of at most 80 characters. The CRD refuses anything else.
- It is plain text, so leave out Markdown such as `*` and `_`. The compiler refuses a `${{ }}`
  expression in it, because people may read it before the stage runs, when an expression would
  have nothing to read. Put what differs between runs in [`conversation.title`](runtime.md#a-runs-title).

A step in `steps`, or inside a `parallel` or a `forEach`, takes a `description` too. While a
`parallel` or a `forEach` runs, the thread shows its own description. It shows the description of a
step inside one when that step fails the run. The description of a `workflow` step shows in the
calling run's thread. The called run's thread shows the descriptions in its own Workflow.

## Choose the checklist

The first message of a run's Slack thread [lists the run's stages](slack.md#the-first-message).
Set `conversation.checklist` to choose which stages it lists, and in what order:

```yaml
conversation:
  checklist: [plan, approve_plan, implement, ci, review]
```

- List the stages in the order a run without trouble takes them. When the run goes back to a
  stage, the stages that ran since are to do again, in any order of the list.
- Leave out a stage that most runs never need, such as one that asks a person what to do next, or
  one that is a detail, such as a check for a newer commit. While the run is on it, the message
  still says so in its second line, and its questions and failures are still posted.
- Each name is a top-level step or a stage. The compiler refuses any other name, such as one inside
  a `parallel`. A checklist has 1 to 50 names, each once.

Without a checklist, the message lists every stage. A graph has no order of its own, so the engine
puts each stage after the stages that lead to it, leaving out the transitions that loop back. It can still put
a side stage before the end of the main path (test `TestStageOrder`). Steps in `steps` are in the
order you wrote them.

A description is part of the compiled definition. Changing one changes the Workflow's digest, and
an open run keeps the text it started with.

## Report what came out

The checklist says that the review is done. To say what the reviewer found, give the stage a
`report`:

```yaml
review:
  description: Review the fix
  agent: {agentRef: {name: reviewer}, message: "Review the fix. Reply with JSON: {\"verdict\": \"approve\" or \"changes\", \"findings\": [\"<what to change, in a full sentence>\"]}."}
  report: >-
    ${{ steps.review.output.data.findings.size() > 0 ?
    steps.review.output.data.findings.join(' ') :
    steps.review.output.data.verdict == 'approve' ? 'Nothing to change.' :
    "The reviewer asked for changes and didn't say which." }}
  next: [{to: end}]
```

- A report is a template over `input`, `run` and `steps`, the stage's own output included. It reads
  `event` where the stage's other templates may.
- Put the result first. The checklist shows about the first 60 characters. When the step ends, a message
  in the thread shows the report with
  [what comes next](slack.md#what-the-bridge-posts). A step that `conversation.checklist` leaves out
  gets no such message.
- A report can be Markdown, and keeps its line breaks. One of up to 500 characters shows in full. A longer
  one is cut to 350 characters or fewer, at the end of a paragraph, a sentence, a line or a word, and where
  it can not inside code. An address too long to keep whole shows as code, because a link that lost its end
  leads somewhere else. Test: `TestALongReportEndsWell`.
- Ask the agent for a short field to report, such as `summary`, rather than its whole reply.
- Write it for a poor reply too. An agent can ask for changes and list none, or send nothing. Then
  say that, as above, or show its whole reply. A field that is missing makes the report fail, and the
  thread shows none.
- A report of `output.text` has the agent's reply to a
  [message](runtime.md#a-message-while-an-agent-works) too, in a paragraph after the first reply. When
  the two are over 500 characters, the cut can leave the second out (test
  `TestTheReportAfterAMessage`).
- When a person writes while the agent works, the thread also shows the report on the agent's reply to
  them alone, right after it. A report that reads only a `data` key shows nothing for a reply in prose, so
  fall back to the text, as in `${{ steps.plan.output.data.?summary.orValue(steps.plan.output.text) }}`.
  Without a `report`, the person sees no reply (test `TestTheReportOnAReplyToAMessage`).
- For a step that needs a look, put the page's address at the end, such as "The tests failed:
  https://github.com/acme/shop/actions/runs/1".
- To say nothing in some runs, let the expression give an empty string, as in
  `${{ steps.ci.status == 'timed_out' ? 'The tests never finished.' : '' }}`.
- A reason that someone types when they reject in the inbox is private. A report that reads
  `steps.<name>.output.reason` shows it to the whole channel.
- Everyone in the run's Slack channel reads it, and Temporal stores it, so never report a secret.
  [Who sees it](runtime.md#reports-and-a-runs-result) has the details.

A top-level step in `steps` takes a `report` too. A step inside a `parallel` or a `forEach` can't
have one, and the outer step's report can read what they did.

## Say what a run leaves

`conversation.result` is what the last message in the run's Slack thread adds to how the run ended:

```yaml
conversation:
  result:
    text: >-
      ${{ steps.approve.status == 'succeeded' ? 'The fix is approved. Merge its pull request to finish.' :
      'The work so far is on its branch. Label the issue again for a new try.' }}
    links:
      - text: View the branch
        url: https://github.com/${{ input.repo }}/tree/kw/issue-${{ input.issue }}
    quote: review
```

- `text` says what there is now and what the person can do next. Slack already says whether the run
  succeeded and why it failed, so don't repeat that.
- Write it for each way the run can end. It is evaluated for a failed, rejected or cancelled run too.
  A stage that the run never reached reads as `pending` with an empty `output`, and a failed agent
  has an empty `output` too. An agent that was stopped has one unless it had replied and was
  [answering a message](runtime.md#a-message-while-an-agent-works). So read a field with `.?`, as in
  `steps.implement.output.?data.?sha.hasValue()`.
- `links` are up to five buttons. A link whose `url` comes out empty gets no button. When a page may
  not exist, test for it, as in
  `${{ has(input.pr) ? 'https://github.com/acme/shop/pull/' + string(input.pr) : '' }}`. Build the address from the input or an event, because an agent can reply with any
  address.
- `quote` names a stage with a `report`. The thread shows a report once, so the last message has the
  quote only when no earlier message showed it. Put an agent's words there and not in `text`, because the
  quote names the step they came from, and the text reads as the Workflow's own.

[`review-loop`](../examples/review-loop/) uses both.

## Visits and loop caps

`steps.<stage>.visits` counts a stage's visits. In the stage's own `if`, templates and
`next`, it counts the current visit, so it is 1 on the first. In another stage, it is the
number of visits that have started. A step's result has `status` and `output`, and only a
stage also has `visits`. The compiler rejects any other field of the result read as
`steps.<name>.<field>`, so a misspelled `visits` fails the compile, not the run.

To end a loop that doesn't converge, put a transition on `visits` before the others, and
skip the stage's work on the visit that reaches the cap:

```yaml
implement:
  if: steps.implement.visits <= 5
  agent: {agentRef: {name: coder}, message: Fix it.}
  maxVisits: 6
  next:
    - when: steps.implement.visits > 5
      to: stuck
    - to: ci
```

The `if` skips the sixth visit, and a skipped stage still takes its `next`, so the run goes
to `stuck` after five rounds. Without the `if`, the sixth visit would push a commit that
neither CI nor the reviewer sees. A skipped visit leaves the stage's `output` empty, so
the review loop reads the last checked commit from `steps.ci` in its `output`.

Put the guard on a stage that every cycle passes through. In the review loop, a failed CI
check goes from `ci` back to `implement` without passing `review`. A guard on `review`
would miss that cycle, so a commit that keeps failing CI would loop until a `maxVisits`
fails the run. Every cycle passes through `implement`, so the guard goes there.

## maxVisits is a hard cap

`maxVisits` is the number of times a stage may run in one run, from 1 to 50 and 10 by
default. A transition into a stage that has already run `maxVisits` times fails the run
with `MaxVisitsExceeded`, and the reason names the stage. Treat it as the last limit, and
route the loop with a guard. In the example above, `maxVisits: 6` never fails a run,
because the guard sends the run to `stuck` on the sixth visit.

## Continuing a conversation

By default, each visit of an agent stage opens a new kagent session, so the agent starts
without what it did last time. With `continueFrom`, a visit sends its message as a new
turn in the session of a stage's latest successful visit:

```yaml
implement:
  agent:
    agentRef: {name: coder}
    message: Fix issue ${{ input.issue }}. If the data below has feedback, address it.
    continueFrom: implement
```

- `continueFrom` names an agent stage with a path to this one and the same `agentRef`.
  Most loops name the stage itself.
- The first visit, and any visit before the named stage has succeeded, opens a new
  session. So does a retry under `retry.maxAttempts`, and later visits continue that one.
- `steps.<stage>.output.continued` is true when the visit continued a session.
- When kagent no longer has the session, because it expired or was deleted, `onMissing`
  decides. `fresh`, the default, opens a new session. `fail` fails the step with
  `ConversationLost`. kagent reports a session that another identity opened as gone too,
  so a worker that starts calling kagent as another identity starts each loop's
  conversation over.

The [reference](runtime.md#stages) lists how kagent answers a continuation while another
turn is running.

## Ask another agent first

An agent's questions go to the people in the step's `policy`. When an earlier stage's agent can know the
answer, name that stage in `askFirst`, and a person gets the question only when the agent
gives none:

```yaml
implement:
  agent:
    agentRef: {name: coder}
    message: Fix issue ${{ input.issue }}. If the data below has feedback, address it.
    continueFrom: implement
    policy: maintainers
    askFirst: {step: review}
```

On the first visit, `review` hasn't run, so a maintainer gets the question. In later rounds the
reviewer explains its own findings. It answers in its session, and `steps.review` doesn't change. An agent
can't ask the stage that its own `continueFrom` names, because it would ask itself. `askFirst` works in
`steps`, in a `parallel` and in a `forEach` too. The
[reference](runtime.md#when-the-agent-asks-a-question) lists when a person gets the question.

## Waits in loops

A `waitEvent` stage subscribes when the stage starts, and waits for its `timeout`. Its
correlation value can read the stages before it, such as the commit that `implement`
reported:

```yaml
ci:
  timeout: 2h
  waitEvent:
    sourceRef: {name: github}
    correlation:
      key: workflowRun
      value: ${{ input.repo + '@' + steps.implement.output.data.sha }}
    filter: >-
      event.type == 'workflow_run.completed' &&
      event.data.workflow_run.name == 'YOUR-CI-WORKFLOW'
  next:
    - when: steps.ci.output.event.data.workflow_run.conclusion in ['success', 'skipped', 'neutral']
      to: review
    - when: steps.ci.output.event.data.workflow_run.conclusion in ['failure', 'timed_out']
      to: implement
    - to: stuck
```

The `github` EventSource keys `workflow_run` events on the repository and the run's head
commit:

```yaml
correlation:
  keys:
    workflowRun: ${{ event.data.repository.full_name + '@' + event.data.workflow_run.head_sha }}
```

- Wait for one named workflow. GitHub Actions creates a check suite for each workflow run,
  so a repository with a lint and a test workflow sends two `check_suite.completed`
  events for one commit, and a wait on the first takes whichever finishes first. A
  [`workflow_run`](https://docs.github.com/en/webhooks/webhook-events-and-payloads#workflow_run)
  event names its workflow in `workflow_run.name` and its commit in
  `workflow_run.head_sha`. Replace `YOUR-CI-WORKFLOW` with the `name` of the workflow file
  that checks the branch.
- Wait for `workflow_run.completed`. GitHub also sends `workflow_run.requested` and
  `workflow_run.in_progress` for the same commit, with a null `conclusion`, and without the
  `event.type` test the wait would take the first of them.
- Give each conclusion a transition. The coder can fix some conclusions and not others:

  | `conclusion` | Next stage | Why |
  | --- | --- | --- |
  | `success`, `skipped`, `neutral` | `review` | The check passed, or its jobs' conditions skipped them. |
  | `failure`, `timed_out` | `implement` | The coder can fix the code or make it faster. Its feedback names the run. |
  | `cancelled`, `action_required`, `stale`, `startup_failure`, or null | `stuck` | Something outside the code stopped the run. The `stuck` title names the conclusion. |

  The last transition leaves out `when`, so a conclusion that GitHub adds later also goes
  to `stuck`.
- A `ci` visit that waits for its whole `timeout` fails the run with `StepTimedOut`, because
  the stage leaves `onTimeout` at `fail`.
- The wait takes the oldest matching event in the mailbox. When the CI workflow runs more
  than once on one commit, a failed run that finished first sends the run back to
  `implement` even when a later run passes. This happens when the workflow runs on both
  `push` and `pull_request`, or when someone re-runs a failed run. Make the CI workflow run
  once per commit. A filter on `workflow_run.run_attempt` or `workflow_run.event` doesn't
  fix it. A filter can drop a re-run but can't make the wait prefer it, and a filter on
  `event` drops every run of a workflow that doesn't trigger on that event.
- Ask the agent for the full 40-character commit SHA. GitHub sends the full SHA in
  `head_sha`, so a short one never matches.
- A wait never takes an event that an earlier visit of the same wait took. If `implement`
  reports the same commit twice, the second `ci` visit doesn't reuse the old workflow run.
  It waits for a new one until its timeout. Ask the agent for a new commit on each visit.
- Different waits, in other stages or in another branch of a `parallel`, can each take
  the same event.
- An event that arrives between visits stays in the source's mailbox for its retention,
  and the next visit receives it.
- The inner steps of a `parallel` or `forEach` stage start each visit without results. A
  stage outside reads only the latest visit's.

## Branching on an agent's reply

An agent's JSON reply is in `steps.<stage>.output.data`. Ask for the JSON object alone. The
object can also be in a code block fenced with three backticks. Prose may come before the
block if it has no other fenced block and no `{`, and the reply must end with the block. Any
other reply with prose leaves `data` empty. An agent with an output schema in kagent replies
with JSON that matches the schema, so the reply has every key the schema requires. Ask for
an explicit verdict, and give every verdict you expect a transition of its own:

```yaml
review:
  agent:
    agentRef: {name: reviewer}
    message: 'Review it. Reply with JSON: {"verdict": "approve" or "changes", "findings": [...]}.'
  next:
    - when: has(steps.review.output.data.verdict) && steps.review.output.data.verdict == 'changes'
      to: implement
    - when: steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'
      to: approve
    - to: stuck
```

A message can make the reviewer answer "X is broken" after it approved, and `output.data` keeps the
verdict then. So the second transition reads the
[last reply](runtime.md#a-message-while-an-agent-works) alone. When the reviewer gave a message no
answer, such as a blank reply, the last reply is blank, so an approval from before the message doesn't
count either (test `TestAnApprovalDoesNotOutliveAnUnansweredMessage`).

The last transition catches a reply without a verdict, so a reply in the wrong shape sends
the run to a person instead of on to the merge approval. The review loop asks the reviewer once more
first, with `steps.review.visits < 2 * steps.implement.visits`, because an agent also answers a message
with "You're welcome!". That visit also gives the reviewer the messages it left unanswered. Reading a missing key is an error
in CEL, so test the key with `has()` first. The review loop's `stuck` title says which of
its three causes sent the run there: the loop cap, a CI conclusion, or a review reply
without a verdict.

If the agent quotes someone else's JSON block at the end of its reply and gives no answer of
its own, `data` holds the quoted JSON. Keep an approval before a step that merges, deploys
or deletes something.

## Human gates and rework reasons

An approval stage opens a new task in the inbox on each visit. By default a rejection fails
the run. To send the run back instead, set `onReject: continue` and branch on the
decision:

```yaml
approve:
  approval:
    policy: maintainers
    title: Merge ${{ steps.implement.output.data.sha }}?
    onReject: continue
  next:
    - when: steps.approve.output.approved
      to: end
    - to: implement
```

The approver's reason is in `steps.approve.output.reason`. Pass it to the agent in `data`,
not in `message`, because the agent should read it as content, not instructions.

A stage's result stays until the stage runs again, so it can be from an earlier round. After a
rejection, `implement` and `review` run again. If the review then asks for changes, the run
goes back to `implement` with the old rejection still in `steps.approve`. So pick the
feedback from the stage that sent the run back. In the review loop, every round passes
`ci`, and `review` and `approve` run only when everything before them passed. The first of
them that failed is the one that sent the run back:

```yaml
data:
  feedback: >-
    ${{ steps.implement.visits == 1 ? '' :
    steps.ci.output.event.data.workflow_run.conclusion in ['failure', 'timed_out'] ?
    'CI run ' + steps.ci.output.event.data.workflow_run.html_url + ' concluded ' +
    steps.ci.output.event.data.workflow_run.conclusion + ' on ' + steps.implement.output.data.sha + '.' :
    steps.review.output.data.verdict == 'changes' ? steps.review.output.text :
    'A maintainer rejected the change: ' + steps.approve.output.reason }}
```

With a policy `deadline`, `onDeadline: reject` and `onReject: continue`, a task that times out
also counts as a rejection, with the reason `deadline exceeded` and `output.timedOut` true.

## Discuss an approval with an agent

By default, a [message](runtime.md#messages-to-a-run) sent while an approval waits stays
queued until an agent step starts. After a plan's approval, that step is the coder. To let
people ask the planner about the plan, and change it, name the planner's stage in
`discussWith`:

```yaml
plan:
  agent:
    agentRef: {name: planner}
    message: >-
      Plan a fix for issue ${{ input.issue }}. Reply with JSON: {"plan": "<the plan, in under
      2,000 characters>"}. When the data has messages, reply with {"answer": "<a short answer>"}.
      When they change the plan, add the whole new "plan".
    continueFrom: plan
  next: [{to: approvePlan}]
approvePlan:
  approval:
    policy: maintainers
    title: >-
      ${{ steps.plan.output.data.?plan.orValue(steps.plan.output.text) }}
      ${{ steps.plan.output.replies.size() < 2 ? '' :
      cel.bind(last, steps.plan.output.replies.last().value(),
      last.data == {} ? last.text : last.data.?answer.orValue('')) }}
    discussWith: plan
  next: [{to: implement}]
```

A message to the run closes the open approval and sends the run to `plan`, whatever the
approval's `next` says. The planner gets the message in `data.messages`, and the approval
opens again as a new task with the plan and the planner's answer.

- **Decisions.** A message is never a decision, even one that says "approved". When a
  message and a decision arrive together, the task takes the first. If that is the
  decision, it stands, and the message waits for the next agent step. If it is the message,
  the inbox refuses the decision. So a decision on an old plan never counts for a new one.
  Test: `TestAMessageRacesADecision`.
- **Who.** Anyone who [may send the run a message](auth.md#who-may-send-a-run-a-message)
  can close the approval this way. A reply in the run's Slack thread does too, also when the Workflow
  names [an agent that answers](slack.md#an-agent-that-answers) there.
- **The plan stays.** What the planner says to a message adds to its result, as a reply to
  [a message while it works](runtime.md#a-message-while-an-agent-works) does. In `output.data`, only the
  keys that it sends with a value change. `output.text` keeps the plan and has the new reply under it, and
  `output.replies` lists each reply. So after `{"answer": "yes"}`, `output.data.plan` is still the plan,
  in the next title and for the coder. When something other than a message sends the run back to the
  planner, such as a rejection, its reply replaces the result. Tests:
  `TestAnAnswerAtADecisionKeepsThePlan` and `TestARejectionAfterAnAnswerReplacesThePlan`.
- **An agent that fails.** When the planner fails or says nothing, its result stays as it was, and the
  approval opens again with the same plan. The message waits for the next agent step, and the thread
  says "The agent couldn't answer your message. The next agent that starts gets it too." That needs a
  result to keep, so a planner that never succeeded still fails the run. The run also fails when kagent
  can't confirm that the failed planner's task is over. Tests: `TestAFailedAnswerAtADecisionKeepsThePlan`,
  `TestAnAnswerThatCannotKeepThePlan` and `TestAFailedAnswerEndsItsTask`.
- **Several messages.** The planner gets every message that arrived before its step starts,
  in order. A message sent while it works goes to it
  [when it finishes its turn](runtime.md#a-message-while-an-agent-works), and the approval opens
  after that. The title above then shows the plan and, after it, the planner's last answer. A
  message that comes too late for a turn, or whose turn fails, closes the approval before it opens,
  and the run goes back to the planner. So no one is asked about a plan that is about to change.
  Test: `TestAMessageSentWhileTheAgentWorksReachesItBeforeTheApprovalOpens`.
- **A message that got no answer.** A message closes at most one approval. When the planner's stage was
  skipped, or the planner gave only blank replies, the message keeps waiting, and the next approval opens
  beside it. The next agent step gets it, and the run's status lists it. A new message closes that
  approval, and the planner gets both. While waiting messages fill the
  [run's queue](runtime.md#messages-to-a-run), the run refuses a new one, and only a decision, the
  deadline or a stop ends the approval. Test: `TestAMessageClosesOneApproval`.
- **Result.** The closed approval reads as `replied`, with `output.approved` false and the
  sender in `output.responder`. `onReject` doesn't apply, and its reminders stop.
- **Visits.** After a message closes an approval, the first visit to each stage doesn't count
  toward its `maxVisits`. So an answer costs the rest of the graph no visits, even when it
  passes through other stages on its way back to the approval. When the answer sends the run
  around a loop, a stage's second visit counts. `steps.<stage>.visits` counts every visit, so
  a transition on it still ends a loop. Test: `TestADiscussionTakesNoVisits`.
- **The end of a discussion.** Messages can close approvals 10 times in one run. After that,
  an approval stays open and a message waits for the next agent step. Test:
  `TestAMessageLeavesTheApprovalOpen`.
- **Deadlines.** Each new approval has the whole `deadline`, so 10 messages can make the run
  wait for up to 10 more deadlines. Test: `TestADiscussedApprovalKeepsItsDeadline`.

The approver sees only the `title`, so show the plan and the answer there. Ask the planner for JSON, as
above, because a new `plan` then replaces the old one. A title with `output.text` shows the plan first and
then each reply, so a changed plan comes below the old one, and the title grows with each message. For a
planner that writes the whole plan as text each time, use
`${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}`. An agent can also answer only in prose, and then the `plan` key keeps its old value. The title above shows
that prose too. Give the coder `replies: ${{ steps.plan.output.replies }}` in its `data` beside the plan,
and tell it that a later reply counts over the plan. An entry's `data` is empty when the reply isn't one JSON object, and then its `text` has what the agent said.
[Slack](slack.md) shows no buttons for a title over 3,000 characters. In the review loop,
`approve` names `review`, and its title ends with the reviewer's `answer`.

## Limits

- **History events.** Temporal warns at 10,240 events in a run's history. The compiler
  rejects a graph whose stages could add more than 8,000. It counts 40 events for each
  step of a stage on each visit, up to the stage's `maxVisits`, and at least one step for
  each branch of a `parallel`. An agent step counts 40 for each attempt its
  `retry.maxAttempts` allows, because each attempt is a new child workflow in the run's
  history. When an approval sets `discussWith`, it adds 10 visits to every stage, because a
  discussion can add that many. Measured on a dev server, a stage visit costs 1 event more than the same step in
  a run of `steps`
  ([#76](https://github.com/kworkflow-dev/kworkflow/issues/76)). The review loop counts
  3,840: 46 step visits at the stages' `maxVisits`, and 50 for `discussWith`.
- **Stages and transitions.** A workflow has at most 200 stages, and a stage at most 50
  transitions in `next`. Each stage adds at least 40 events, so 200 stages at `maxVisits: 1`
  are the whole 8,000. The API server refuses more. The compiler checks these caps and the
  history budget before it walks the graph, so refusing a large graph takes time linear in
  its size.
- **forEach stages.** The compiler counts each step of a `forEach` stage 200 times per
  visit, once for each item it may run. One visit of a one-step `forEach` stage is the
  whole 8,000, so a `forEach` stage compiles only as the one stage of its workflow, with
  one step, `maxVisits: 1` and no retry on its agent step.
- **workflow stages.** A stage that [calls another Workflow](runtime.md#calling-another-workflow)
  counts 40 events a visit, as other steps do, however much the called run does. So to run a
  list of repositories on each visit, put the `forEach` in a Workflow of its own and call that.
  [`examples/refactor`](../examples/refactor/) loops over its waves this way.
- **Payload size.** A run's result holds each stage's latest output, so a loop doesn't grow
  it. A revisit of a `parallel` stage counts only that visit's outputs against the limit. One round's outputs still count against Temporal's 2 MB payload limit. Without
  external storage, a reply over 256 KiB fails its step with `OutputTooLarge`, and a run
  whose outputs pass 1.5 MiB fails with `ResultTooLarge`
  (see [Large payloads](operations.md#large-payloads)). A step that copies an
  earlier reply into its message or `data`, as the feedback above does, adds another copy
  to the history on each visit, and a message over 1.5 MiB fails with `InputTooLarge`.
  Ask agents for short replies, and put large artifacts, such as diffs or logs, somewhere
  else and pass a link.

## Mistakes the compiler rejects

A `when` on the last transition, so that some outcome has no next stage. The CRD rejects it:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it.}
  next:
    - when: steps.implement.visits < 3
      to: implement
    - when: steps.implement.visits >= 3
      to: end
# spec.stages[implement].next: Invalid value: the last transition must leave out when
```

A loop with no way to `end`:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it.}
  next: [{to: review}]
review:
  agent: {agentRef: {name: reviewer}, message: Review it.}
  next: [{to: implement}]
# stage "implement": no path from it reaches end
```

A stage that reads a stage with no path to it. `triage` runs before `review` and never
after it:

```yaml
triage:
  agent: {agentRef: {name: coder}, message: "Triage. ${{ steps.review.output.text }}"}
  next: [{to: implement}]
# stage "triage": message: "steps.review.output.text": steps.review is not an earlier step
```

`continueFrom` on another agent's stage:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it., continueFrom: review}
  next: [{to: review}]
# stage "implement": continueFrom "review" runs agent reviewer, and a conversation continues only on the agent that began it, here coder
```

`discussWith` on a stage that is no agent, or that has no path to the approval through
`next`:

```yaml
approve:
  approval: {policy: maintainers, title: "Merge?", discussWith: ci}
  next: [{to: end}]
# stage "approve": discussWith "ci" is not an agent stage with a path to this one
```

`askFirst` on a stage that is no agent, or that has no path to this one, and `askFirst` on the
conversation that the stage continues:

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it., policy: maintainers, askFirst: {step: ci}}
  next: [{to: ci}]
# stage "implement": askFirst "ci" is not an agent step that can finish before this one
```

```yaml
implement:
  agent: {agentRef: {name: coder}, message: Fix it., policy: maintainers, continueFrom: implement, askFirst: {step: implement}}
  next: [{when: steps.implement.visits < 3, to: implement}, {to: ci}]
# stage "implement": askFirst "implement" is the step whose conversation this one continues, so the agent would ask itself
```

Stages that could add too many history events, such as five stages at `maxVisits: 50`, an
agent stage at `maxVisits: 50` with `retry: {maxAttempts: 5}`, or a `forEach` stage next
to another stage:

```text
the stages may add about 10000 events to a run's history at their maxVisits, 40 per step visit or agent attempt and 200 items per forEach visit, and a run holds at most 8000; lower maxVisits or retry.maxAttempts
```

[How runs behave](runtime.md#stages) lists every check.
