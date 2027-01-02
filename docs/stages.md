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
  description: Wait for the new commit
  waitEvent:
    sourceRef: {name: github}
    correlation: {key: commit, value: "${{ input.repo + '@' + steps.implement.output.data.sha }}"}
  next: [{to: review}]
```

After a report or a decision, the thread then says "I'm on to the next step: *Wait for the new commit*." Without the description it says
"I'm waiting for *pushed*."

- Write a short instruction, such as "Write the fix". The same text is a row of the checklist, and
  also stands in "I couldn't finish *Write the fix*".
- Name no agent. The thread speaks as one teammate, so write "Review the fix" and not "Ask the reviewer agent".
  The same goes for a `title`, a `body`, a `report` and the `result`.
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

## Say what a person can do

When a run waits for people rather than for a machine, the description says what the run does and not what they can
do. Give the wait `asks`:

```yaml
feedback:
  description: Wait for the review
  waitEvent:
    sourceRef: {name: github}
    correlation: {key: pullRequest, value: "${{ input.repo + '#' + string(input.pr) }}"}
    asks: "Review pull request #${{ input.pr }}, or merge it"
```

The checklist and the message for the wait then say "✋ Your turn: *Review pull request #7, or merge it*."

- Write what to do, without "please" and without a full stop. The thread adds "Your turn: ".
- It is a template over what `correlation.value` reads, so it can name the pull request that an earlier stage found.
  The engine evaluates it each time the run comes to the wait. It can also read
  [`arrived`](#say-what-the-run-waits-for-now).
- It shows as plain text on one line of up to 120 characters. A link or Markdown in it stays text, so put a link in
  a `report` or in [`conversation.about`](runtime.md#what-a-run-is-about).
- When it is empty or fails to evaluate, the thread shows the description and the run goes on.
- The thread says it each time that the run comes back to the wait. When the wait times out and the run goes on, the
  thread says that nothing came in time.
- Only a top-level step or a stage can have it. The compiler refuses it inside a `parallel` or a `forEach`.
- Everyone who can read the channel or the run sees it.

Tests: `TestAWaitSaysWhatAPersonCanDo`, `TestAWaitThatAsksAPerson`, `TestAWaitThatAsksAgain`, `TestAWaitThatAskedInVain`,
`TestCompileAsks`.

## Say what the run waits for now

A wait for a review often waits for a machine first, such as the checks of the newest commit. "Your turn" is wrong
until they pass, and the description can't say which check is still open. Give the wait `now`:

```yaml
feedback:
  description: Wait for feedback or the merge
  waitEvent:
    sourceRef: {name: github}
    correlation: {key: pullRequest, value: "${{ input.repo + '#' + string(input.pr) }}"}
    now: >-
      ${{ cel.bind(green, arrived.map(e, e.type == 'workflow_run.completed' &&
      e.data.workflow_run.conclusion == 'success', e.data.workflow_run.name),
      cel.bind(open, ['CI', 'Lint'].filter(check, !(check in green)),
      open.size() == 0 ? '' : 'Waiting for a green ' + open.join(' and '))) }}
    asks: "Review pull request #${{ input.pr }}, or merge it"
```

The checklist and the line above it then say "Waiting for a green CI and Lint", then "Waiting for a green Lint", and
once `now` is empty "✋ Your turn: *Review pull request #7, or merge it*."

- While `now` has a text, the thread shows it in place of the description and of `asks`. Give it an empty text once
  people can act.
- `arrived` is a list of every event that has come for the wait's key value, oldest first. It has the events that the
  `filter` refused and those that an earlier visit returned, so a comment that sends the run to an agent and back
  doesn't use up a green result. Only `now` and `asks` read it.
- The run evaluates a text that reads `arrived` when the wait begins, and again when events come. A text that reads
  only `input` or `steps` changes at each visit, as `asks` does.
- When `asks` gets its text while the run waits, the thread posts "✋ Your turn: …" once. A change of `now` changes
  the first message and posts nothing.
- A text never ends the wait and never keeps an event from it. The `filter` and `next` decide where the run goes, and
  the `filter` reads one event, not `arrived`.
- The run knows only what events told it. Write a text that stays true when an event never comes: "Waiting for a
  green CI" and not "CI is running". People can comment or merge whatever the text says, so say in `asks` or in the
  description what they can do, and don't make the text a gate.
- Order the events by what they hold and not by when they came. A late result of an old commit comes after the
  push of a new one, and GitHub can deliver two pushes in the other order.
  [`pull-request-feedback`](../examples/pull-request-feedback/) takes the push with the latest
  `pull_request.updated_at` as the newest commit, and counts only that commit's runs. Two pushes that GitHub dated
  in the same second fall back to the order they came in.
- Count a result that a later one replaces only once. When someone runs a GitHub workflow again, the run keeps its
  `id` and gets a higher `run_attempt`. A new run of the same workflow for the same trigger, such as a second
  `pull_request` event on the commit, has a higher `run_number`. The example counts no cancelled run, only the last
  attempt of a run, and no run that such a new one replaced. A check is green when it has such a run and none of
  them failed (`TestTheExamplesChecksAreGreen`).
- Send the key the events that the text needs, such as every finished run and not only the failed ones. Each
  event that reaches the run is in its history, and GitHub's `workflow_run` is about 22 KB.
- `arrived` has what the run's subscription got. It starts again when a visit's `correlation.value` differs from
  the one before, and it is empty until the mailbox has the new subscription
  (`TestAWaitsTextsReadOnlyTheirOwnKeysEvents`).
- Take from `arrived` only the fields that the text needs, with `arrived.map(e, <test>, <field>)`. A list of whole
  events costs with their size, so `arrived.filter(...)` alone fails past about 400 events of 20 KB. The example's
  `now` reads 3,000 such events, which is more than a run's history holds, as long as the newest commit has no more
  than about 110 finished runs (`TestTheExamplesNowReadsMoreEventsThanARunHolds` runs it with 100).
- It shows as `asks` does, on one line of plain text of up to 120 characters, and only a top-level step or a stage
  can have it.
- When `now` fails to evaluate, the thread shows the description and no "Your turn", because the run can't tell
  whether people can act. It stays so until an event comes and `now` evaluates. People can still comment or merge,
  and the run goes on. The worker logs `a report or a part of the result is left out` with a `field` that ends in
  `waitEvent.now`, and the run's span gets the event `a text failed to evaluate and is left out` with that field, once when it begins to fail
  (`TestAWaitsTextThatFailsIsInTheRunsTrace`).

Tests: `TestAWaitsTextsFollowWhatArrived`, `TestAMergeEndsAWaitWhoseChecksNeverReport`,
`TestAWaitsTextThatFailsLosesNoEvent`, `TestTheExamplesChecksAreGreen`, `TestAWaitThatSaysWhatItWaitsFor`, `TestAWaitThatBeginsToAsk`, `TestCompileNow`.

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
  still says so above the list, and its questions and failures are still posted.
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
- Write it for people, in one or two sentences. When the step ends, a message in the thread shows the report with
  [what comes next](slack.md#what-the-bridge-posts), often without the step's name. The checklist doesn't show it. A step that `conversation.checklist` leaves out
  gets no such message.
- A report can be Markdown, and keeps its line breaks. One of up to 500 characters shows in full. A longer
  one is cut to 350 characters or fewer, at the end of a paragraph, a sentence, a line or a word, and where
  it can not inside code. The report of a visit that answers a message may have 3,000 characters. An address too long to keep whole shows as code, because a link that lost its end
  leads somewhere else. Test: `TestALongReportEndsWell`.
- Ask the agent for a short field to report, such as `summary`, rather than its whole reply. Say in the prompt that it
  is for people who don't know the code, and ask for the details in another field.
- Write it for a poor reply too. An agent can ask for changes and list none, or send nothing. Then
  say that, as above, or show its whole reply. A field that is missing makes the report fail, and the
  thread shows none, unless the reply answers a message, as below.
- A report of `output.text` has the agent's reply to a
  [message](runtime.md#a-message-while-an-agent-works) too, in a paragraph after the first reply. When
  the two are over 500 characters, the cut can leave the second out (test
  `TestTheReportAfterAMessage`).
- When a person writes while the agent works, the thread also shows the report on the agent's reply to
  them alone, right after it. Without a `report`, the person sees no reply (test `TestTheReportOnAReplyToAMessage`).
- When a message [sends the run back](#send-messages-to-one-agent), the visit's report is on the agent's first reply in
  it alone, though the step's `output` has the replies from before too. So `output.replies` has one entry there. A
  second message during that visit gets a report of its own. When the agent fails or sends a blank reply, the
  report reads an empty `output.text` and an empty `output.data`, so say something for that, as above (test
  `TestTheReportOfAVisitThatAMessageCaused`).
- When the report on a reply to a person's message fails or comes out empty, the thread and `GET /v1/runs/{namespace}/{id}`
  show the prose in the agent's own reply. So a typo in a report, or a report that gives an empty text, shows the
  agent's words to everyone who may read the run. To keep them out, set `conversation.checklist` and leave the step out
  of it. Without a checklist, every step counts as listed (test `TestTheAPIShowsNoReplyOfAnUnlistedStep`).
- From such a reply, the engine drops the model's thoughts up to the last `</think>` or from an open `<think>`, each
  `<tool_call>`, and each fence in `json`, `jsonc` or `json5` or with JSON and no language. If the rest looks like JSON,
  it shows nothing. Other output for a program, such as XML or a tool call in another form, can still show (test
  `TestOnlyProseStandsInForAReport`).
- The person can still get no answer. A report with a constant default, such as `.orValue('No summary.')`, shows the
  default or nothing, and a step without a `report` shows nothing. After any other visit, prose doesn't stand in. So
  fall back to the text, as in `${{ steps.plan.output.data.?summary.orValue(steps.plan.output.text) }}`.
- For a step that needs a look, put the page's address at the end, such as "The tests failed:
  https://github.com/acme/shop/actions/runs/1".
- To say nothing in some runs, let the expression give an empty string, as in
  `${{ steps.ci.status == 'timed_out' ? 'The tests never finished.' : '' }}`. A reply in prose to a message still
  shows, as above.
- A reason that someone types when they reject in the inbox is private. A report that reads
  `steps.<name>.output.reason` shows it to the whole channel.
- Everyone in the run's Slack channel reads it, and Temporal stores it, so never report a secret.
  [Who sees it](runtime.md#reports-and-a-runs-result) has the details.

A top-level step in `steps` takes a `report` too. A step inside a `parallel` or a `forEach` can't
have one, and the outer step's report can read what they did.

## Keep a plan as a document

A text that people read and approve, such as a plan, is a `document` of the agent stage that makes it. The run
counts a version each time it changes:

```yaml
plan:
  agent: {agentRef: {name: planner}, message: "Plan the fix. Reply with JSON: {\"summary\": \"<two sentences>\", \"plan\": \"<the whole plan>\"}."}
  report: ${{ steps.plan.output.data.?summary.orValue('I have a plan.') }}
  document:
    name: Plan
    text: ${{ steps.plan.output.data.?plan.orValue('') }}
  next: [{to: approve}]
```

- The run evaluates `text` after each visit of the stage that succeeds, over the variables that a `report` reads.
  It is a new version when it differs from the last version, even when only an indent or a line break does. Spaces at
  the ends of lines, more than one blank line in a row, and white space around the whole text don't count, and the
  version leaves them out. An empty text or one that fails keeps the last version, and the run
  goes on. The worker logs `a report, a document's text or a part of the result is left out` with a `field` that
  ends in `document.text`. Test: `TestADocumentCountsAVersionWhenItsTextChanges`.
- A document's `text` can read its own document as it was before this visit, text and version. The example
  uses the version to take a plan in prose only while there is none, and a text can append to itself. What comes after the cut is lost, while the version goes on.
- Ask for the plan in a field of JSON. A planner that answers in prose, with a `text` of `steps.plan.output.text`,
  makes a version with every answer.
- Read the text people approved as `steps.plan.document.text`, and its number as `steps.plan.document.version`.
  Both are empty and 0 before the first version. Don't read `output.data` for it, because that can differ from the
  version in its spaces and in the cut at 64 KiB, and `output.text` also holds answers. For the same reason, leave the
  approval's `body` out and let it show the document.
- The `name` is one line of 1 to 40 characters, and unique in the Workflow. Only a top-level agent step or an agent
  stage has a document, and a Workflow has at most 8. A stage in `conversation.messagesTo` that has one needs a
  `report`, because that is how people read what the agent answers.
- An approval has the document of the stage that gets its messages. With no `body`, the approval shows the text, or
  "There's no Plan yet." before the first version. With a `body`, a line follows it, such as "Plan, version 2". Test: `TestAnApprovalShowsTheDocumentItDiscusses`.
  A message to the run closes the approval's task. The agent answers it, and the approval then opens again with the
  same task ID if it shows a document and its title, body and document are as they were, and with a new ID if any of them
  changed or it shows no document
  ([how a run behaves](runtime.md#a-message-at-an-approval)). Tests: `TestAMessageAtAnApprovalOpensItAgainForTheSameText`, `TestAReplyThatChangesOnlyTheTitleOpensANewTask`.
- The inbox names the document at the approval, as `document` with its `step`, `name` and `version`, and the web page shows "Plan, version 3"
  with the earlier versions behind a click. `GET /v1/runs/{namespace}/{id}` lists a run's documents without their texts, and
  `GET /v1/runs/{namespace}/{id}/documents` has the texts that the run keeps, for whoever may read the run, which is more than the approval's assignees. When the texts would pass 1 MiB as JSON, it leaves out the oldest. Test:
  `TestRunDocumentsAreForWhoeverMayReadTheRun`.
- A version keeps up to 64 KiB. A longer text ends with a line that says it was cut, and a version counts as new
  when anything after the cut differs. The run keeps in memory the text of the last 20 versions of a document, and of
  1 MiB in all, and an expression can read only these. Older versions keep their number and lose their text there, but
  the run's history in Temporal still holds every version. Tests: `TestADocumentKeepsItsLatestVersionsWithinTheLimits`,
  `TestALongDocumentEndsWhereTheRunCutsIt`.
- Approvals show the text and Temporal stores it, so never put a secret in it.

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
number of visits that have started. It leaves out the visits that
[a message caused](#send-messages-to-one-agent). A step's result has `status` and `output`, and only a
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
- `output.event` is the oldest matching event. When the CI workflow runs more
  than once on one commit, a failed run that finished first sends the run back to
  `implement` even when a later run passes. This happens when the workflow runs on both
  `push` and `pull_request`, or when someone re-runs a failed run. Make the CI workflow run
  once per commit. A filter on `workflow_run.run_attempt` or `workflow_run.event` doesn't
  fix it. A filter can drop a re-run but can't make the wait prefer it. `output.events.last()` is the newest
  result only when both had arrived. A filter on
  `event` drops every run of a workflow that doesn't trigger on that event.
- Ask the agent for the full 40-character commit SHA. GitHub sends the full SHA in
  `head_sha`, so a short one never matches.
- A wait never takes an event that an earlier visit of the same wait took. If `implement`
  reports the same commit twice, the second `ci` visit doesn't reuse the old workflow run.
  It waits for a new one until its timeout. Ask the agent for a new commit on each visit.
- Different waits, in other stages or in another branch of a `parallel`, can each take
  the same event.
- An event that arrives between visits is there at the next visit, with all the others that
  came. See [Wait for feedback](#wait-for-feedback).
- The inner steps of a `parallel` or `forEach` stage start each visit without results. A
  stage outside reads only the latest visit's.

## Wait for feedback

After a coder opened a pull request, a run can wait for whatever happens to it: reviews, comments, a
failed CI run and the merge. One `waitEvent` stage does this when all of them have one correlation key,
such as the pull request's number:

```yaml
implement:
  agent:
    agentRef: {name: coder}
    message: Carry out the plan. If the data has feedback, address each item.
    data:
      feedback: "${{ steps.feedback.output.events.map(e, e.data) }}"
    continueFrom: implement
  maxVisits: 20
  next: [{to: feedback}]
feedback:
  timeout: 336h
  waitEvent:
    sourceRef: {name: github}
    correlation: {key: pullRequest, value: "${{ input.repo + '#' + string(input.pr) }}"}
    filter: event.type == 'pull_request.closed' || event.data.sender.login in ['alice', 'bob']
    collectFor: 30s
  maxVisits: 20
  next:
    - when: steps.feedback.output.events.exists(e, e.type == 'pull_request.closed')
      to: end
    - to: implement
```

- `output.events` has every matching event that arrived since the last visit, in order, so the coder gets
  all that came while it worked. The list is empty before the first visit and after a
  message, so `implement` needs no test for that.
- Test the whole list for the event that ends the loop, as above. A comment can come before the merge, and
  then `output.event` is the comment. The same goes for any wait that a run comes back to: what a visit
  returned doesn't come again, so a stage that reads only `output.event` misses the others.
- GitHub sends a review and each of its line comments as separate events. `collectFor` keeps the wait open for
  30 seconds after the first, so that they come in one round.
- A long burst comes [in parts](runtime.md#waiting-for-events), and the merge is in the last one. Each part is a visit, so give both stages
  enough `maxVisits`.
- Keep the coder's own account out of the filter, or its answers start the next round.
- With `show`, the run's thread says [what people wrote](runtime.md#waiting-for-events), also while the coder works, and
  whether the coder gets it. Show a failed CI run too, so that people read why the run went back.
- With `asks`, the thread says [what people can do](#say-what-a-person-can-do) while the run waits.
- With `now`, it says [which checks have no green run yet](#say-what-the-run-waits-for-now), and asks for the
  review only after them.
- GitHub's payloads are large. Give the agent the fields it needs, as
  [`pull-request-feedback`](../examples/pull-request-feedback/) does. That example also finds the pull
  request's number without asking the coder.

## Branching on an agent's reply

An agent's JSON reply is in `steps.<stage>.output.data`. Ask for the JSON object alone. The
object can also be in a code block fenced with three backticks. Prose may come before the
block, or before an object that starts on a line of its own, if that prose has no other fenced block
and no `{`. The reply must end with the block or the object. An object without a fence is a quote, and no data, when the
last line of prose before it starts with `>`, `[` or a list marker, or ends with an open HTML tag. Any other
reply with prose leaves `data` empty. `data` never has the prose. `output.text` does, so show that where a
person should read why an agent couldn't do its task. An agent with an output schema in kagent replies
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
with "You're welcome!". After a message at the merge approval, the run goes back there instead, and the body
shows what the reviewer said. The other visit also gives the reviewer the messages it left unanswered. Reading a missing key is an error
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
    ${{ steps.ci.status in ['pending', 'replied'] || steps.stuck.status == 'replied' ? '' :
    steps.ci.output.event.data.workflow_run.conclusion in ['failure', 'timed_out'] ?
    'CI run ' + steps.ci.output.event.data.workflow_run.html_url + ' concluded ' +
    steps.ci.output.event.data.workflow_run.conclusion + ' on ' + steps.implement.output.data.sha + '.' :
    steps.review.output.data.?verdict.orValue('') == 'changes' ? steps.review.output.text :
    steps.approve.status == 'rejected' ? 'A maintainer rejected the change: ' + steps.approve.output.reason : '' }}
```

`ci` reads `pending` until the coder's first round is over, and `replied` when a
[message](#send-messages-to-one-agent) came during the wait. Don't tell the first round by
`steps.implement.visits == 1`, because `visits` leaves out the visits that a message caused. Test:
`TestAChangeAtTheFirstApprovalReachesTheCoder`.

With a policy `deadline`, `onDeadline: reject` and `onReject: continue`, a task that times out
also counts as a rejection, with the reason `deadline exceeded` and `output.timedOut` true.

## Send messages to one agent

By default, the next agent step to start takes the [messages](runtime.md#messages-to-a-run) that people
send, whoever it is. A message sent while an approval waits then goes to the step after it, and a reviewer
can take a message that was for the coder. To say which agents take them, list their stages in
`conversation.messagesTo`:

```yaml
conversation:
  messagesTo: [plan, implement]
start: plan
stages:
  plan:
    agent:
      agentRef: {name: planner}
      message: >-
        Plan a fix for issue ${{ input.issue }}. Reply with JSON: {"summary": "<what changes and why, in at most
        two short sentences>", "plan": "<the whole plan>"}. When the data has messages, reply with
        {"answer": "<a short answer>"}. When they change the plan, add the whole new "summary" and "plan".
      continueFrom: plan
    next: [{to: approvePlan}]
  approvePlan:
    approval:
      policy: maintainers
      title: Go ahead with this plan for issue ${{ input.issue }}?
      body: |-
        ${{ steps.plan.output.replies.size() < 2 ? '' :
        cel.bind(last, steps.plan.output.replies.last().value(),
        last.data == {} ? last.text : last.data.?answer.orValue('')) }}

        ${{ steps.plan.output.data.?summary.or(steps.plan.output.data.?plan).orValue(steps.plan.output.text) }}
    next: [{to: implement}]
  implement:
    agent:
      agentRef: {name: coder}
      message: >-
        Carry out the plan. ${{ steps.plan.output.text }}
        Reply with JSON: {"sha": "<the full SHA of your latest commit>"}.
      continueFrom: implement
    next: [{to: review}]
  # review isn't listed. It goes to implement, or to an approval before end
```

Only the listed stages take messages. The one that started last is the receiver, here the planner until
the coder starts. What a message does depends on the stage that runs:

| The run is in | What happens |
|---|---|
| The receiver | Its agent gets the message [when it finishes its turn](runtime.md#a-message-while-an-agent-works) |
| An approval or a `waitEvent` stage | The stage ends at once, and the receiver gets the message |
| Any other stage, such as reviewers in a `parallel` | The stage finishes and doesn't see the message. The receiver gets it before the next stage starts |
| The last stage before `end` | The receiver gets the message before the run ends |

`next` doesn't decide where the message goes. After the receiver's visit, its own `next` picks the way on.
[`examples/review-panel`](../examples/review-panel/) is a whole review with two reviewers. Tests:
`TestAMessageGoesToTheReceiverBeforeTheNextStage`, `TestAMessageGoesToTheReceiverBeforeTheEnd`.

- **Decisions and events.** A message is never a decision, even one that says "approved". When a message
  and a decision arrive together, the task takes the first. If that is the decision, it stands, and the
  receiver gets the message before the next stage that isn't listed. If it is the message, the inbox refuses
  the decision. So a decision on an old plan never counts for a new one. A message that comes together with an
  event, or before the stage after the wait starts, ends the wait. The `waitEvent`
  stage's next visit then returns the event, as it does with an event that comes while the receiver works. When the stage after
  the wait is a listed one, its agent gets both. A `waitEvent` step inside a `parallel` keeps the events that it
  took, so give the event that ends a loop a stage of its own.
  Tests: `TestAMessageRacesADecision`, `TestAMessageAndItsEventInOneTask`, `TestAMessageGivesTheEventsBack`, `TestAMessageEndsAWaitOnTheDevServer`.
- **The way back.** The stage that the message ended, or kept from starting, reads `replied`. That holds
  during the receiver's visit and in its `next`, and then the stage has the status and the output again that it
  had before the message. So an old `replied` can't be taken for a new one. Use it to go past the stages that
  have nothing new to do, because the agent only answered a question. Compare the commit that the agent's last
  reply names with the one that the checks saw. Here the coder goes on to `ci`, `review` and `approve`:

  ```yaml
  next:
    - when: >-
        steps.approve.status == 'replied' && steps.implement.output.replies.last().?data.?sha.orValue('') ==
        steps.review.output.data.?sha.orValue('no review')
      to: approve
    - when: >-
        steps.review.status == 'replied' && steps.implement.output.replies.last().?data.?sha.orValue('') ==
        steps.ci.output.event.data.workflow_run.head_sha
      to: review
    - to: ci
  ```

  Without the two, a `waitEvent` stage would wait again for an event that it already took, until its
  `timeout`. Ask the coder to name its latest commit in each reply, and the reviewer to name the one it read.
  Read the last reply and not `output.data`, which still has the old commit when the agent answers in prose.
  Test: `TestAQuestionGoesPastWhatSawTheCommit`.

  An approval that reads `replied` has `output.approved` false and the sender in `output.responder`. Any other
  stage has an empty output, so test the status before you read `steps.ci.output.event`. Tests:
  `TestRepliedLastsForOneVisit`, `TestAStageKeptFromStartingKeepsItsResult`.

  When an `if` skipped stages before the message came, each of them has the output of its visit before that
  again, so the agent can read it. The steps inside a skipped `parallel` don't. Tests:
  `TestAnAnswerAfterASkipKeepsTheResult`, `TestAMessageAtStuckInTheReviewLoop`.
- **The result stays.** What the agent says to a message that sent the run back adds to its result, as a
  reply to [a message while it works](runtime.md#a-message-while-an-agent-works) does. In `output.data`, only
  the keys that it sends change. `output.text` keeps the earlier text and has the new reply under it, and
  `output.replies` lists each reply. So after `{"answer": "yes"}`, `output.data.plan` is still the plan, and a
  coder's `output.data.sha` is still its commit. When something else sends the run back, such as a rejection,
  the agent's reply replaces the result, unless the agent still owes an answer to such a message. When a
  message puts back the output of a stage that an `if` had skipped, that stage reads `succeeded` again, so a
  `next` that asks for `skipped` takes the other way. Tests:
  `TestAMessageKeepsTheCodersResult`, `TestAnAnswerAtADecisionKeepsThePlan`,
  `TestARejectionAfterAnAnswerReplacesThePlan`, `TestARejectionAfterAFailedAnswerKeepsThePlan`.
- **An agent that fails.** When the agent fails on such a visit or says nothing, its result stays as it was,
  except for an empty reply at the end of `output.replies`. So `replies.last()` names no commit, because the
  agent may have pushed one before it failed. Its `next` picks the way on. The message waits for the next listed
  stage to start. At an approval, the thread says "I couldn't answer your message yet." and
  [asks for it again](slack.md#an-agent-that-answers). Tests: `TestAMessageKeepsTheCodersResult`,
  `TestAFailedAnswerAtADecisionKeepsThePlan`, `TestAnAnswerAfterASkipKeepsTheResult`.
  When a decision or another agent caused the visit, a failure ends the run as usual, also when the agent still
  owes an answer. Test: `TestAFailedRoundAfterAFailedAnswerEndsTheRun`.
- **Who.** Anyone who [may send the run a message](auth.md#who-may-send-a-run-a-message) can do this. A
  reply in the run's Slack thread does too, also when the Workflow names
  [an agent that answers](slack.md#an-agent-that-answers) there.
- **Before a listed stage has started.** There is no receiver yet, so a message ends nothing and waits for the
  first listed stage to start. Test: `TestAnUnlistedAgentLeavesTheMessages`.
- **Several messages.** The receiver gets every message that arrived before its step starts, in order. A
  message that comes too late for a turn, or whose turn fails, goes to the receiver before the next stage
  starts. So no one is asked about a plan that is about to change. Test:
  `TestAMessageSentWhileTheAgentWorksReachesItBeforeTheApprovalOpens`.
- **A message that got no answer.** A message sends the run back at most once. When the receiver's agent
  failed or gave only blank replies, the message waits, and the run's status lists it. The next
  listed stage to start gets it, and a new message takes it along. While waiting messages fill the
  [run's queue](runtime.md#messages-to-a-run), the run refuses a new one. Test:
  `TestAMessageClosesOneApproval`.
- **Visits.** A message uses up no visits. After it sends the run back, one visit to each stage is free,
  up to the stage that the run came from. A stage's first visit in the run always counts, so `visits` is at
  least 1 once it starts. Free visits count neither toward `maxVisits` nor in
  `steps.<stage>.visits`, so `visits` counts the rounds that the agents and decisions caused. When the
  reviewer then asks for changes, the coder's next visit counts. Tests: `TestMessagesUseUpNoVisits`,
  `TestARoundAfterAMessageCounts`, `TestTheFirstVisitCounts`.
- **The approval after the answer.** The run passes the stages between the agent and the approval again, and the
  approval asks again. [A message at an approval](runtime.md#a-message-at-an-approval) says when it keeps its task ID.
- **The receiver's `if`.** The visit that a message causes runs whatever the stage's `if` says, because the
  person was told that the agent gets the message. Test: `TestAnIfDoesNotSkipAnAnswer`.
- **The limit.** Before each stage, the run looks at its history. Past 25,600 events or 25 MiB, half of what
  Temporal allows, messages don't send it back any more. Approvals and waits stay open, a message waits until a
  listed stage starts, and the thread says so. The worker logs that at WARN, and the run's status says
  `historyFull`. A return takes about 32 events. Test: `TestAMessageLeavesTheApprovalOpen`.
- **Deadlines.** Each new approval has the whole `deadline`, and each new wait the stage's whole `timeout`, so
  messages can make a run wait longer. Test: `TestADiscussedApprovalKeepsItsDeadline`.

The approver sees only the approval's `title` and `body`. Make the title one short question. Put the answer and
a summary of the plan in the body, and the whole plan where people can open it, such as in a comment on the
issue. Build the link from the run's input, because an agent can repeat an address that somebody put in the issue. [`pull-request-feedback`](../examples/pull-request-feedback/) does this. The body is
Markdown. [Slack](slack.md#the-slack-bridge) shows all of one up to 1,000 characters. Of a longer one it shows up
to 700 and says that the inbox has the rest, so put a link before a text that can be long. Ask the planner for JSON, as
above, because a new `summary` or `plan` then replaces the old one. A body with `output.text` shows the plan first and
then each reply, so a changed plan comes below the old one, and the body grows with each message. For a
planner that writes the whole plan as text each time, use
`${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}`. An agent can also answer
only in prose, and then the `plan` key keeps its old value. The body above shows that prose too.
Give the coder `replies: ${{ steps.plan.output.replies }}` in its `data` beside the plan, and tell it that a
later reply counts over the plan. An entry's `data` is empty when the reply isn't one JSON object, and then
its `text` has what the agent said.
[Slack](slack.md) shows no buttons for a title over 3,000 characters. In the review loop,
`messagesTo` lists `review`, and the body of `approve` is the reviewer's answer.

## Limits

- **History events.** Temporal warns at 10,240 events in a run's history. The compiler
  rejects a graph whose stages could add more than 8,000. It counts 40 events for each
  step of a stage on each visit, up to the stage's `maxVisits`, and at least one step for
  each branch of a `parallel`. An agent step counts 40 for each attempt its
  `retry.maxAttempts` allows, because each attempt is a new child workflow in the run's
  history. Visits that messages cause aren't in the count, because the
  [run looks at its history](#send-messages-to-one-agent) before it goes back for one.
  Measured on a dev server, a stage visit costs 1 event more than the same step in a run of `steps`
  ([#76](https://github.com/kworkflow-dev/kworkflow/issues/76)). The review loop counts
  1,840, for 46 step visits at the stages' `maxVisits`.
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
- **Payload size.** Without external storage, a reply over 256 KiB fails its step with
  `OutputTooLarge`, and every visit's outputs stay in the history. A step that
  no longer fits in 45 MiB of history fails the run with `RunTooLarge`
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

`messagesTo` with a stage that is no agent. An empty list and a Workflow with `steps` fail too:

```yaml
conversation:
  messagesTo: [implement, ci]
# conversation.messagesTo: "ci" is not an agent stage; name a stage that sets agent, and not a step inside a parallel or forEach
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
