# Schema reference

All four kinds are namespaced and use `apiVersion: kworkflow.dev/v1alpha1`. "Template"
means text with `${{ }}` holes, and "condition" means bare CEL. SKILL.md explains both.
The tables list every CRD field, and a test fails when one is missing.

## Workflow

| Field | Type | Rules | Meaning |
|---|---|---|---|
| `spec.humanPolicies` | map of policy name to policy | Optional | Who may answer the workflow's human tasks. Steps name a policy. |
| `spec.humanPolicies.<name>.users` | list of strings | `users` or `groups` is required | Users who may respond, as the inbox names them. That is a static token's user, or an OIDC username with its prefix. With the default `email` claim that is the address, such as `alice@example.com`. With another claim it starts with the issuer and `#` unless the chart sets `server.oidc.usernamePrefix` |
| `spec.humanPolicies.<name>.groups` | list of strings | `users` or `groups` is required | Groups whose members may respond, as the inbox names them. An OIDC group starts with `server.oidc.groupsPrefix`, which is `oidc:` by default, so the issuer's `sre` group is `oidc:sre`. An OIDC group starting with `system:` never matches, because the inbox refuses a token that names one |
| `spec.humanPolicies.<name>.separationOfDuties` | `none` or `excludeInitiator` | Default `none` | `excludeInitiator` stops the run's initiator from responding. The inbox matches a GitHub or Kubernetes initiator by each responder's account in that system, for GitHub the numeric user IDs, or the logins in any case when one side has no ID, and refuses a responder with no account there. It matches the initiator of a run started through the inbox by inbox user name, and by the accounts that the run recorded for them, such as their Slack accounts and GitHub ID, so a person under another name is still the initiator. A run whose initiator the inbox can't map fails the step with `InitiatorUnmapped` when its task would open. That covers a run from a `genericHMAC` or `alertmanager` webhook, a shared token, NATS or Kafka, and one from a system the inbox knows no accounts in. A schedule's run has no initiator and excludes nobody |
| `spec.humanPolicies.<name>.deadline` | Go duration | Optional | How long a task waits. On an approval step the task's deadline is the smaller of this and the step's `timeout`. On an agent step it is the smallest of this, the session idle budget, and the step's remaining `timeout` less up to five minutes. The agent uses those minutes to act on an unanswered tool approval's "no". The budget is the chart's `kagent.sessionIdleBudget`, default `144h`, kept under kagent's `sessions.idleTtl`. An agent step whose policy deadline is longer than the budget does not compile. A response counts if the inbox receives it before the deadline, even when the worker handles it later. A later response gets a 409 that says the deadline passed. A response sent in the last few milliseconds can be refused if the timer closes the task while the response is on its way. |
| `spec.humanPolicies.<name>.onDeadline` | `reject` or `fail` | Default `reject` | `reject` treats a missed deadline as a "no" for tool approvals and for approvals with `onReject: continue`. An approval without it fails as `HumanDeadlineExceeded`, with status `timed_out`. `fail` fails the step. A missed agent question always fails the step. |
| `spec.humanPolicies.<name>.remind` | object | Optional | Starts a notifier agent on an interval while the task is open. The agent gets where the task is, its age, the reminder's number, the assignees and the inbox link, never the task's questions or tool arguments. |
| `spec.humanPolicies.<name>.remind.every` | Go duration | Required, at least `1m`, shorter than `deadline` when it is set | Time between reminders. No reminder starts after the task is decided or its deadline passes, and a task starts at most 200. |
| `spec.humanPolicies.<name>.remind.agentRef` | object | Required | The notifier agent |
| `spec.humanPolicies.<name>.remind.agentRef.name` | DNS name | Required | An `Agent` in the workflow's namespace. It decides who to message and how to escalate. Someone it contacts can respond only if `users` or `groups` lists them. |
| `spec.inputs` | list of objects | Optional, 1 to 50, each `name` once | What a run takes as `input`. With it, a run gets exactly these, and the compiler refuses an `input.x` or `input['x']` that isn't here, or an expression that asks with `has(input.x)`, `input.?x` or `'x' in input`. Every phrase, trigger and calling step has to fit. Without it, a run takes any input. |
| `spec.inputs[].name` | string | Required, at most 63 characters, `^[a-zA-Z][a-zA-Z0-9_]*$` | Expressions read it as `input.<name>` |
| `spec.inputs[].type` | `string`, `number`, `boolean`, `list` or `object` | Default `string` | A value of another type is refused and never converted. Nothing checks what is inside a list or an object. |
| `spec.inputs[].default` | any value of the `type` | Optional. `null` is the same as no default | The value for a run that gets none or `null`. An input without a default is required. |
| `spec.inputs[].description` | string | Optional, at most 500 characters | What the input is for. It isn't in the definition, so a change leaves `status.latestRevision` alone. |
| `spec.steps` | list of steps | Exactly one of `steps` or `stages`, at least one | Run in order. Step names are unique across the workflow, steps inside a `parallel` or `forEach` included. |
| `spec.steps[].name` | string | Required, `^[a-zA-Z][a-zA-Z0-9_]*$` | Read by later steps as `steps.<name>` |
| `spec.steps[].description` | string | Optional, one line of 1 to 80 characters, no `${{ }}` | What the step does, such as `Write the fix`. A run's Slack thread shows it wherever it would show the step's name, and `runStatus` returns it in `descriptions`. A run keeps the text it started with. |
| `spec.steps[].report` | template | Optional, top-level steps only | What came out of the step, such as `${{ steps.review.output.data.summary }}`. Reads what the step's other templates read and its own output. Evaluated when the step ends, unless it was skipped or its failure ends the run. It can be Markdown and keeps its line breaks. The engine cuts one of over 500 characters to its first paragraphs or sentences, 350 characters at most, or 3,000 for a visit that answers a message. One that fails to evaluate is left out, and the run goes on. When people send messages while the step's agent works, it is also evaluated on each of the agent's replies to them alone, and the thread posts that when it depends on the reply, whether or not `conversation.checklist` has the step. The run's Slack thread shows it when the step ends, if `conversation.checklist` has the step. Everyone who may read the run sees it, and Temporal stores it, so leave out secrets. |
| `spec.steps[].document` | object | Optional, an agent step only, 8 in a Workflow | The text that the step makes for people, such as a plan. The run counts a version when `text` changes. |
| `spec.steps[].document.name` | string | Required, one line of 1 to 40 characters, unique in the Workflow | What the text is, such as `Plan`. |
| `spec.steps[].document.text` | template | Required | The document's text, such as `${{ steps.plan.output.data.?plan.orValue('') }}`. It reads what the step's `report` reads, and is evaluated after each visit that succeeds. A new version counts when the text differs from the last version, even when only an indent or a line break does. Spaces at the ends of lines, extra blank lines and white space around the whole text don't count. An empty text, or one that fails, keeps the last version. A version keeps 64 KiB, and a run keeps the text of a document's last 20 versions and of 1 MiB in all. Read it as `steps.<name>.document.text` and its number as `steps.<name>.document.version`, which are `''` and `0` before the first. An approval that discusses the step shows it. |
| `spec.steps[].if` | condition | Optional | The step is skipped when it is false. A skipped step has status `skipped` and output `{}`. |
| `spec.steps[].timeout` | Go duration | Default `144h` (six days) | Bounds each attempt of the step, human waits included. On an approval step it also caps the decision deadline. On an agent step it also bounds the send of the first message, and a send it ends fails the step with `StepTimedOut`. After a failed send, the step takes up to 5 more minutes to find the agent's task and cancel it. |
| `spec.steps[].retry` | object | Optional, agent steps only, not on `parallel` or `forEach` | Retry policy. Ignored on approval and `waitEvent` steps. The compiler refuses it on a `workflow` step. |
| `spec.steps[].retry.maxAttempts` | integer | At least 1, default 1 | Attempts in total. Each attempt opens a new kagent session, after a wait that grows from about 10 seconds to 5 minutes. In a stage, each attempt of an agent step counts against the history budget, as `spec.stages.<name>.maxVisits` says. |
| `spec.steps[].agent` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach` | Runs one task on a kagent agent |
| `spec.steps[].agent.agentRef` | object | Required | The agent |
| `spec.steps[].agent.agentRef.name` | DNS name | Required | An `Agent` in the workflow's namespace |
| `spec.steps[].agent.message` | template | Required | The prompt. Keep untrusted content out of it. The compiler rejects a blank message, and a message that renders blank fails the step. |
| `spec.steps[].agent.data` | map of string to template | Optional, without the key `messages` | Sent after the message as a fenced JSON block labelled as content, not instructions. When the worker sends a kagent token, an agent on a `kagent` Harness gets it in a second text part. Any other agent gets it in the message's text part. Put untrusted content here. A value that is one whole `${{ }}` keeps its type. When people sent the run messages since the last agent step started, the engine adds `messages`, a list of `{from, via, at, text}` oldest first. |
| `spec.steps[].agent.policy` | policy name | Optional in the CRD. The compiler requires it when the agent may pause. | Answers the agent's questions and tool approvals |
| `spec.steps[].agent.continueFrom` | stage name | Optional, only on a stage's own `agent` | Names an agent stage with a path to this one and the same `agentRef`. The step sends its message as a new turn in the session of that stage's latest successful visit, so the agent sees the earlier turns. When there is none, and on a retry, the step opens a new session. `output.continued` says whether the visit continued. |
| `spec.steps[].agent.onMissing` | `fresh` or `fail` | Default `fresh`, only with `continueFrom` | What the step does when the session is gone or belongs to another identity: `fresh` opens a new session, and `fail` fails the step with `ConversationLost` |
| `spec.steps[].agent.askFirst` | object | Optional, only with `policy` | Sends the agent's questions to the agent of an earlier step before a person. A tool approval always goes to a person. |
| `spec.steps[].agent.askFirst.step` | step name | Required | An agent step that can have finished before this one: an earlier step of the list, a stage with a path to this one, an earlier step of the same branch or item, or a step of an earlier `parallel`. The question goes to the session of its latest success, and its output stays as it was. It can't be the step that `continueFrom` names. |
| `spec.steps[].agent.askFirst.timeout` | Go duration | Default `5m`, positive | How long the question waits for that agent before a person gets it. At most half of the time the step has left. |
| `spec.steps[].approval` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach` | Waits for a person's decision, with no agent |
| `spec.steps[].approval.policy` | policy name | Required | Who may decide |
| `spec.steps[].approval.title` | template | Required | What the approver decides, as one short question. Shows as typed |
| `spec.steps[].approval.body` | template | Optional | Markdown under the title, such as the summary of a plan with a link to the whole. The inbox shows all of it. A Slack thread shows at most 700 characters of one over 1,000 |
| `spec.steps[].approval.onReject` | `fail` or `continue` | Default `fail` | `continue` records status `rejected` and runs the remaining steps |
| `spec.steps[].waitEvent` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach` | Pauses the run until a correlated event arrives. The step's `timeout` bounds the wait. |
| `spec.steps[].waitEvent.sourceRef` | object | Required | The source the event comes from |
| `spec.steps[].waitEvent.sourceRef.name` | DNS name | Required | An `EventSource` in the workflow's namespace with `spec.correlation` |
| `spec.steps[].waitEvent.correlation` | object | Required | Which of the source's keys to wait on |
| `spec.steps[].waitEvent.correlation.key` | string | Required, a key of the source's `correlation.keys` | The key name |
| `spec.steps[].waitEvent.correlation.value` | template over `input`, `run` and earlier `steps` | Required, cannot read `event`, at most 8 KiB | The key value to wait for. A value that reads no `steps` subscribes when the run starts, so an event that arrives during earlier steps is kept. |
| `spec.steps[].waitEvent.filter` | condition | Optional | Tested against each correlated event, read as `event`. `input`, `run` and earlier `steps` are in scope too. The step ends with every event that passes once there is one, and `collectFor` keeps it open for more. |
| `spec.steps[].waitEvent.collectFor` | Go duration | Default `0s`, at most `10m` | How long the wait goes on after its first matching event, to return what comes close behind it too. Never past the step's `timeout`. A message that ends the wait ends it at once. |
| `spec.steps[].waitEvent.asks` | template | Optional, only on a top-level step or a stage | What a person can do while the run waits, such as `Review pull request #7, or merge it`. The run's Slack thread says "Your turn: " and this text in place of the description. Reads what `correlation.value` reads, and `arrived`. Up to 120 characters, one line of plain text. Empty or failing to evaluate, it shows the description, and the run goes on. |
| `spec.steps[].waitEvent.now` | template | Optional, only on a top-level step or a stage | What the run waits for now, such as `Waiting for a green CI`. While it has a text, the run's Slack thread shows it in place of the description and of `asks`. Reads what `asks` reads. `arrived` is every event that came for the wait's key value, oldest first, and the run evaluates a text that reads it again when events come. Up to 120 characters, one line of plain text. Empty, it shows `asks` or the description. Failing to evaluate, it shows the description and no `asks`, and the run goes on. |
| `spec.steps[].waitEvent.show` | object | Optional | Shows events in the run's chat thread, also those that `filter` refuses and those that come while another step runs. Every field reads what `filter` reads. |
| `spec.steps[].waitEvent.show.filter` | condition | Optional | Which events show. Unset shows all, so leave out bots and the agent's own account here |
| `spec.steps[].waitEvent.show.author` | template | Required | Who caused the event, up to 40 characters. Have it come out empty, as with `${{ '' }}`, for an event that no person wrote. A plain `""` is refused |
| `spec.steps[].waitEvent.show.text` | template | Required | What they said. With an `author`, Markdown shown as a quote, up to about 2,000 characters, fewer for many short lines (500 when it joins another comment of its author in a post). Without one, or when the wait refuses the event, up to 250 characters on one line of plain text. An empty one doesn't show |
| `spec.steps[].waitEvent.show.link` | template | Optional | The http or https address of this one comment. A later event with the same link replaces the text |
| `spec.steps[].waitEvent.show.group` | template | Optional | Events with the same group make one post: events nobody wrote always, and those of one author within a minute of the post's first. Empty is a post of its own |
| `spec.steps[].waitEvent.onTimeout` | `fail` or `continue` | Default `fail` | `fail` fails the step with `StepTimedOut`. `continue` records status `timed_out` with output `{events: []}` and runs the remaining steps. |
| `spec.steps[].workflow` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach`. Not in a workflow an agent wrote. | Runs another workflow and waits for it. The step's `timeout` bounds the run. Output `run`, the run's ID, or `''` when none started. A run that succeeded adds `resultDropped`, and `result`, the workflow's `output`, unless it was too large. One that failed adds `failure.type`. |
| `spec.steps[].workflow.workflowRef` | object | Required | The workflow to run |
| `spec.steps[].workflow.workflowRef.name` | DNS name, not a template | Required, not this workflow | A `Workflow` in the workflow's namespace that lists this one in `allowedStarters.workflows`. The compiler doesn't look it up. The run reads it when it starts, and fails with `CallRefused` when it may not run, or with `WorkflowUnavailable` after an hour when it can't be read or doesn't compile. |
| `spec.steps[].workflow.input` | map of string to template | Optional | Becomes the called run's `input`. When the called workflow declares `inputs`, these have to fit, or the caller gets `CallsBlocked` and the call fails with `CallRefused`. At most 1.5 MiB, and about 50 KiB each for 200 calls in a new run. |
| `spec.steps[].workflow.onFailure` | `fail` or `continue` | Default `fail` | `fail` fails the step with `CalledRunFailed` when the run fails, times out, is cancelled or is refused. `continue` records status `failed` or `timed_out`, with the reason in `output.failure.type`, and the run goes on. |
| `spec.steps[].parallel` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach` | Runs its branches at the same time. Output `{}`. Later steps read each inner step by its own name. A skipped `parallel` records every inner step as `skipped`. |
| `spec.steps[].parallel.branches` | list | Required, 2 to 50 | The branches. A branch has no name. |
| `spec.steps[].parallel.branches[].steps` | list of inner steps | Required, at least one | Run in order. An inner step has the fields of a step, but only `agent`, `approval`, `waitEvent` or `workflow`. It reads the steps before the `parallel` and the earlier steps of its own branch, never another branch. |
| `spec.steps[].parallel.onFailure` | `fail` or `continue` | Default `fail` | `fail` cancels the other branches when an inner step fails, and fails the step. `continue` lets them finish, and the failed step reads `failed`. When the `parallel` reaches its `timeout`, `fail` fails it with `StepTimedOut`. With `continue` it reads `timed_out`, the run goes on, finished inner steps keep their results, the running ones read `timed_out`, and the rest `skipped`. |
| `spec.steps[].forEach` | object | Exactly one of `agent`, `approval`, `waitEvent`, `workflow`, `parallel` or `forEach` | Runs its steps once per element of a list. Output `{items: [...]}` in list order, each `{item, index, status, steps}`, with `status` `succeeded`, `failed`, `timed_out` or `skipped`. Later steps read `steps.<forEach>.output.items`, never the inner step names. |
| `spec.steps[].forEach.items` | template returning a list | Required, at most 200 elements | Evaluated once when the step starts. More than 200 elements fails the step with `TooManyItems`. An empty list succeeds with no items. |
| `spec.steps[].forEach.concurrency` | integer | 1 to 50, default 5 | How many items run at once |
| `spec.steps[].forEach.steps` | list of inner steps | Required, at least one | Run in order for each item. An inner step reads `item`, `index`, the steps before the `forEach` and the earlier steps of its own item. An `approval` title or body must read `item`, `index` or an earlier inner step, so the approver can tell the items apart. |
| `spec.steps[].forEach.onFailure` | `fail` or `continue` | Default `fail` | `fail` cancels the running items, starts no more and fails the step. `continue` runs every item, and the step succeeds. When the `forEach` reaches its `timeout`, `fail` fails it with `StepTimedOut`. With `continue` it reads `timed_out` and the run goes on. Finished items keep their results, the running ones read `timed_out`, and those that never started read `skipped`. |
| `spec.start` | stage name | Optional in the CRD. Required with `stages`, not allowed with `steps`. | The first stage |
| `spec.stages` | map of stage name to stage | Exactly one of `steps` or `stages`, 1 to 200 stages | The workflow's steps as a graph. The run starts at `start`, runs one stage at a time, and after each takes the stage's `next` until it reaches `end`. A stage has every field of a step but `name`, which is its key here, plus `next` and `maxVisits`. Stage names match `^[a-zA-Z][a-zA-Z0-9_]*$`, are unique with every step name, and can't be `end`. A stage's expressions read `steps.<name>` of itself and of each stage with a path to it, never another. Every stage must be reachable from `start`, and `end` from every stage. The run keeps each stage's latest result. A stage that hasn't run reads as `pending` with an empty `output`. The inner steps of a `parallel` or `forEach` stage start each visit without results, so after a visit one that didn't run reads as `skipped`. Each visit opens a new agent session or human task. A wait never takes an event an earlier visit of it took, and different waits can each take one event. |
| `spec.stages.<name>.next` | list of transitions | Required, 1 to 50 | Where the run goes after the stage. The first transition whose `when` is true is taken. The last has no `when`, so one always is. |
| `spec.stages.<name>.next[].when` | condition | Optional in the CRD, and never empty. Set on every transition but the last, and left out on the last. | Reads what the stage's own expressions read, the stage's own output included |
| `spec.stages.<name>.next[].to` | stage name or `end` | Required | The next stage. `end` ends the run. |
| `spec.stages.<name>.report` | template | Optional | What came out of the stage, as `spec.steps[].report`. A post about a step back quotes the report of the stage that the run came from, unless the thread has it already. |
| `spec.stages.<name>.document` | object | Optional, an agent stage only | As `spec.steps[].document`. A stage in `conversation.messagesTo` that has one needs a `report`. |
| `spec.stages.<name>.document.name` | string | Required, one line of 1 to 40 characters, unique in the Workflow | As `spec.steps[].document.name`. |
| `spec.stages.<name>.document.text` | template | Required | As `spec.steps[].document.text`. |
| `spec.stages.<name>.maxVisits` | integer | 1 to 50, default 10 | How many times the stage may run in one run. A transition into a stage that has run `maxVisits` times fails the run with `MaxVisitsExceeded`. To leave a loop sooner, put a transition on `steps.<stage>.visits` first, such as `{when: "steps.implement.visits >= 5", to: stuck}`. In the stage's own `if`, templates and `next`, `visits` counts the current visit, so it is 1 on the first. Another stage reads the number of visits that have started. A guard on a stage's exit caps a loop only when every cycle back into the stage passes through that stage, so put the cap on a stage that every loop passes through. The compiler rejects a graph whose stages could add more than 8,000 history events. It counts 40 per step visit, 40 more for each extra attempt that an agent step's `retry.maxAttempts` allows, 50 more visits of a listed stage with `conversation.messagesTo`, and 200 items per visit of a `forEach` stage, so a `forEach` stage compiles only alone, with one step, `maxVisits: 1` and no retry on its agent step. |
| `spec.output` | map of string to template | Optional | The run's result. Can read every step. |
| `spec.conversation` | object | Optional | What a run is about, and who may send it messages with `POST /v1/runs/{namespace}/{id}/messages`. The agent of a running agent step receives them when its turn ends, in the `data` of another turn in its session. Otherwise the next agent step to start, in any stage or step, receives them in its `data`. Approval and `waitEvent` steps don't take them. A message is at most 4 KiB as JSON, and a run accepts 200 in its life. |
| `spec.conversation.place` | `thread`, `whenNeeded`, `none` or `channel` | Optional, default `thread` | When the run gets a Slack thread. `thread`: when it starts. `whenNeeded`: when it first waits for a person or fails, and never if it ends well before that. In a run that someone asked for in Slack, it is their thread, at once. `none`: never, so its tasks show only in the inbox, and `spec.conversation.agent` answers only messages sent through the inbox API. `channel`: a run that someone asked for in a Slack thread shows in a channel of its own, which the bridge opens from that thread, and stays in the thread when the bridge can't open one within 5 minutes. A run that nobody asked for in a chat gets a thread as with `thread`. The compiler refuses `none` with `allowedStarters.requests`, and `channel` without them. |
| `spec.conversation.detail` | `short` or `full` | Optional, default `short` | How much of an agent's work the run's Slack thread shows. `short`: the first message counts the agent's tool calls. `full`: the thread also gets a message for each stretch of the agent's work, with its words between tool calls, and for each call its name, whether it failed and one line of one input (`command`, `file_path`, `pattern`, `query`, `path` or `url`, 150 characters at most). Never results, reasoning, other inputs or the agent's last words, which are the step's answer. Everyone in the thread reads the commands, so use `full` only where they may. kworkflow hides secrets of known shapes in the words, the tool names and the inputs (tokens, keys, private keys, passwords in URLs, the whole value of `Authorization` and `Cookie` headers, `password=` and `--token` arguments, `curl -u user:password`), and can't hide one that looks like any other word, and may not hide one that the agent spreads over two texts. It shows the work of at most five agents of a step, and at most one new message a minute for each of them. |
| `spec.conversation.title` | template | Optional | What a run is about, such as `'issue #${{ input.issue }}: ${{ input.title }}'`. The run's Slack thread opens with it, and without it with the Workflow's name. Can read `input`, `run` and `event`, but no steps, and not `event` when `allowedStarters` is set. It is evaluated once when the run starts. The engine drops invisible format characters, folds the title to one line and cuts it to 200 characters. When it fails to evaluate, the run goes on without a title. Everyone who may read the run sees it. |
| `spec.conversation.about` | Markdown template | Optional | One or two sentences on what the run is about, such as a summary of its issue, with a link. The first message of the run's Slack thread quotes it under the title. Reads what `spec.output` reads. It is evaluated each time a top-level step it reads has succeeded, or at the start when it reads none. A step that hasn't run is `pending` with an empty `output`, so check its `status` first. When it fails to evaluate or is empty, the thread shows what it had before, and the run goes on. Over 500 characters, it is cut to 350 or fewer. Everyone who may read the run and everyone in its Slack channel sees it. |
| `spec.conversation.checklist` | list of step or stage names | Optional, 1 to 50, each once | The rows of the checklist in the first message of the run's Slack thread, in order. Each is a top-level step or a stage, or the compiler refuses it. Without it, the message lists every step in order, or every stage after the stages that lead to it. A stage left out has no row, and its questions and failures are still posted. |
| `spec.conversation.messagesTo` | list of stage names | Optional, 1 to 50, each once, only with `stages` | The only agent stages that take messages to the run. The one that started last gets each message. An open approval or `waitEvent` stage ends for it with status `replied`, any other stage finishes first, and no other stage starts and the run doesn't end before the agent had it. The visits it causes on the way back don't count toward `maxVisits` or in `visits`. Once the run's history is half full, messages wait until a listed stage starts. Without it, the next agent step to start takes the messages. The compiler refuses a name that isn't an agent stage. |
| `spec.conversation.agent` | object | Optional | The agent that answers replies in the run's Slack thread. |
| `spec.conversation.agent.name` | DNS name | Required | An Agent in the Workflow's namespace. It gets each reply with where the run is: the title, `about`, what each step does, did and waits for, the steps' reports and the run's result. It also gets what the thread shows, such as the title of each approval, and nothing else of what a step produced. The reply goes to the run too. With `spec.conversation.messagesTo`, a reply at an open approval or wait ends that stage and goes to the listed agent, and this agent doesn't answer it. Everyone who may send the run a message may talk to the agent, so name one without tools. Without it, or when it doesn't answer within a minute, the thread gets a fixed answer. |
| `spec.conversation.result` | object | Optional. Set, it needs at least one field. | What the last message of the run's Slack thread adds to how the run ended. Evaluated when the last step ended, also for a run that failed or was cancelled, and not for one that was terminated or timed out as a whole. |
| `spec.conversation.result.text` | template | Optional | What there is now and what the person can do next. Reads what `spec.output` reads. A step that never ran is `pending` with an empty `output`. The engine drops invisible format characters, folds it to one line and cuts it to 500 characters. |
| `spec.conversation.result.links` | list | Optional, 1 to 5 | Buttons that open a page |
| `spec.conversation.result.links[].text` | string | Required, one line of 1 to 40 characters, no `${{ }}` | What the button says. Slack adds the host it opens. |
| `spec.conversation.result.links[].url` | template | Required | The address. The button is left out when it is empty, isn't `http` or `https`, has a user name or a host with other characters than letters, digits, dots and hyphens, has a space, a `*` or another character that an address must escape, or is over 1,000 characters. |
| `spec.conversation.result.quote` | step or stage name | Optional | Quotes the latest report of a top-level step or a stage, unless the thread has shown it already. The compiler refuses one without a `report`. |
| `spec.conversation.allowedSenders` | object | Optional. Set, it needs at least one field, or the compiler refuses it. | A person may send when any field names them. When it is unset, the run's initiator and the users and groups of every policy a step uses may. |
| `spec.conversation.allowedSenders.starter` | boolean | Optional | Lets the run's initiator send when a system verified them, such as a GitHub delivery, a Kubernetes token or the inbox. The sender's account in that system must equal the initiator's name, ignoring case only for GitHub. In the inbox, the account is the sender's inbox user name. An initiator named only in the event's body never matches, nor does anyone a bridge sends for, unless the run started through the inbox. |
| `spec.conversation.allowedSenders.policies` | list of policy names | Optional, each a key of `humanPolicies` | Lets each policy's users and groups send |
| `spec.conversation.allowedSenders.users` | list of strings | Optional | Users who may send, as the inbox names them |
| `spec.conversation.allowedSenders.groups` | list of strings | Optional | Groups whose members may send, as the inbox names them |
| `spec.allowedStarters` | object | Optional. Set, it needs at least one field, or the compiler refuses it. | Who may start a run through the inbox with `POST /v1/runs/{namespace}/{workflow}` and `{"input": {...}, "id": "..."}`. A person may start one when `policies`, `users` or `groups` names them, an agent when `agents` does, and another workflow may call this one when `workflows` names it. When it is unset, nobody may. The person becomes `run.initiator`, with `run.initiatorSystem` `inbox`. The body is one JSON object with `input` and optionally `id`, `version` and `thread`, at most 1 MiB. `input` becomes the run's `input`, at most 64 KiB in the JSON encoding Temporal stores, where each `<`, `>` and `&` counts 6 bytes, and nothing checks it against what the workflow reads, so a caller sends every key the expressions read. Such a run has no event, so the compiler refuses the field on a workflow whose expressions read `event` outside the `filter` and `show` of a `waitEvent`. A run started this way joins a concurrency lane only with `concurrencyKey`. The inbox refuses a Workflow that direct-mode authoring applied. |
| `spec.allowedStarters.policies` | list of policy names | Optional, each a key of `humanPolicies` | Lets each policy's users and groups start a run |
| `spec.allowedStarters.users` | list of strings | Optional | Users who may start a run, as the inbox names them |
| `spec.allowedStarters.groups` | list of strings | Optional | Groups whose members may start a run, as the inbox names them |
| `spec.allowedStarters.agents` | list of strings | Optional | Agents in the Workflow's namespace that may start a run with the direct-mode authoring server's `startRun` tool. Only this field matches an agent. The agent becomes `run.initiator`, with `run.initiatorSystem` `agent`. `startRun` refuses a workflow whose task policy sets `excludeInitiator` |
| `spec.allowedStarters.requests` | list of objects | Optional, 1 to 10. Needs `policies`, `users` or `groups` | The phrases by which those people ask for a run in Slack, in the channel that shows this Workflow's runs. A message that is the phrase and nothing more starts a run at once. One that says more, asks "can you", or has a question mark, a strikethrough, quotes or parentheses around its words, or a link in place of a number, gets a card to confirm. No model reads them. They aren't in the definition, so a change leaves `status.latestRevision` alone |
| `spec.allowedStarters.requests[].text` | string | Required, 1 to 200 characters. Starts with a word, and not "please", "can", "could" or "you" | The phrase, such as `fix issue <issue:number> in <repo>`. Each value becomes a key of `input`. `<name>` takes one word as a string, `<name:number>` a whole number with or without `#`, or a link that ends in one, and `<name:text>` the rest of the message, so it goes last. Names match `^[a-zA-Z][a-zA-Z0-9_]*$` |
| `spec.allowedStarters.requests[].input` | map of string to string | Optional | The input that `text` doesn't give, such as `repo: acme/shop`. Fixed texts, without `${{ }}`. A key can't repeat a value of `text` |
| `spec.allowedStarters.requests[].threadInput` | string | Optional, at most 63 characters, `^[a-zA-Z][a-zA-Z0-9_]*$` | The key of `input` that gets what the Slack thread of the message said, as `{omitted, missing, messages: [{author, kind, at, text, ...}]}`. The compiler refuses a key that a value of `text` or the fixed `input` also sets. A workflow with `inputs` has to declare it with `type: object`, and a `default` lets runs start without it. In one without `inputs`, read it with `input.?talk.orValue({})`. What people wrote there is data, so put it in an agent step's `data`. Everyone who can read the run can read it. The run starts only when the bridge can read the thread |
| `spec.allowedStarters.requests[].button` | string | Optional, one line of 1 to 75 characters. Only for a phrase without values | The text of a button under the bot's newest reply in a Slack conversation where no run has started. A press starts the run as the person who pressed, with the phrase's `input` and `threadInput`, by the same checks as the phrase. At most three buttons show under a reply |
| `spec.allowedStarters.concurrencyKey` | template over `input`, at most 1024 characters | Optional | While a run with an equal key is open, a person or an agent who starts another gets that run, with `alreadyOpen`, and nothing starts. The group is the Workflow's name, so a trigger shares the keys only when it has the Workflow's name or sets `concurrency.group` to it, and both have the same `kworkflow.dev/authored-by` label or none. An event of such a trigger with `policy: replace` cancels an asked-for run. A key that is empty or fails gets 400. A `workflow` step's call has no key. It isn't in the definition |
| `spec.allowedStarters.workflows` | list of DNS names | Optional | Workflows in the same namespace that may call this one with a `workflow` step. Only this field matches a workflow. Naming one trusts everyone who can edit, start or steer it, and the same for each workflow that calls it. The called run keeps the calling run's `run.initiator`. A workflow whose task policy sets `excludeInitiator` refuses a call from a run that names no verified person. |

The controller writes the status. `status.latestRevision` is the digest of the compiled
definition, and the `Compiled` condition says whether it compiles. `CallsBlocked` is `True`,
with reason `NotCallable`, while a `workflow` step names a Workflow that doesn't exist or doesn't
list this one. Its message names the steps. It is a warning. Runs still start.

## WorkflowTrigger

| Field | Type | Rules | Meaning |
|---|---|---|---|
| `spec.workflowRef` | object | Required | The workflow to start |
| `spec.workflowRef.name` | DNS name | Required | A `Workflow` in the trigger's namespace |
| `spec.sources` | list | Required, 1 to 50 | What starts runs. A trigger can mix event sources and schedules. Two schedules can't share an `at`, or a `cron` and `timeZone`. |
| `spec.sources[].eventSourceRef` | object | Exactly one of `eventSourceRef` or `schedule` | An event source |
| `spec.sources[].eventSourceRef.name` | DNS name | Required | An `EventSource` in the trigger's namespace |
| `spec.sources[].schedule` | object | Exactly one of `eventSourceRef` or `schedule` | A cron, or one time, that Temporal fires |
| `spec.sources[].schedule.cron` | string | Exactly one of `cron` or `at`, 5 fields | Minute, hour, day of month, month, day of week (0 to 6) |
| `spec.sources[].schedule.at` | RFC 3339 time with an offset | Exactly one of `cron` or `at` | Fires once, such as `2026-11-19T15:00:00-08:00` |
| `spec.sources[].schedule.overlap` | `skip` or `allow` | Default `skip` | `skip` drops a tick while the previous run is running |
| `spec.sources[].schedule.timeZone` | IANA zone name | Default UTC | The zone of `cron`, such as `America/New_York`. `at` carries its own offset. |
| `spec.filter` | condition over `event` | Optional | Events that fail it start no run. Ticks skip it. |
| `spec.input` | map of string to template over `event` | Optional. Has to fit the Workflow's `inputs` when it declares them | The run's `input`. A value that is one whole `${{ }}` keeps its type. |
| `spec.concurrency` | object | Optional, not with a `schedule` source | Keeps the runs of events that share a key from overlapping. Without it, every event starts its own run. |
| `spec.concurrency.key` | template over `event`, at most 1024 characters | Required | Events with equal keys share one lane and run one at a time. An event whose key fails or is empty starts no run, like a failed `input`. Build it from fields the sender can't choose for someone else. |
| `spec.concurrency.group` | lowercase DNS label | Default the trigger's name, or a label derived from it when the name has a dot or is over 63 characters | The key space. Triggers in one namespace that name the same group share keys, and must render identical key strings for one object. A trigger with the `kworkflow.dev/authored-by` label shares keys only with objects of the same author |
| `spec.concurrency.policy` | `queue`, `skip` or `replace` | Default `queue` | What an event does while a run with its key is running. `queue` starts it when that run ends and keeps only the newest waiting event. `skip` drops it. `replace` cancels the running run and starts it once that run has closed. |
| `spec.suspend` | boolean | Default false | Stops the trigger from starting runs, and pauses its schedules |

The status holds the `Compiled` condition, a `Scheduled` condition for schedule sources,
and `status.schedules`, the IDs of the Temporal Schedules the controller holds. A trigger
with `at` sources also has a `Fired` condition. It is `True` once each has fired, and
`False` with reason `Waiting` before then or `Missed` for one that passed without firing.
Moving an `at` later sets `Fired` back to `Waiting` until the new time. Reordering or
deleting sources doesn't change it for the others. After an edit whose schedules the
controller couldn't read from Temporal, `Fired` is `Unknown` with reason `NotChecked`.
While the controller can't read the trigger's Workflow, `Compiled` is `Unknown`. Its reason
is `WorkflowReadRefused` when the API server refuses the read, as for a denied `get`, and
`WorkflowReadFailed` for an error that can pass, such as a server error or a timeout. Its
message is the first error with that reason since the trigger last changed. The schedules
keep their last definition, and `suspend: true` still pauses them. Other edits, such as
setting `suspend` back to `false`, wait for a read that succeeds, and until then `Scheduled`
is `Unknown` with reason `NotApplied`.
`SeparationOfDutiesUnenforced` is `True`, with reason `InitiatorUnmapped`, when the
Workflow has a policy with `separationOfDuties: excludeInitiator` and one of the trigger's
sources gives runs an initiator the inbox can't map. Its message names the policies and the
sources. Those sources are `genericHMAC` and `alertmanager` webhooks, a `direct` source with
`secretRef`, NATS and Kafka, and a `github` webhook or a `direct` source without
`secretRef` when the inbox knows no accounts there. It knows them for `github` when the
chart's `server.oidc.accountClaims` has a `github` or `githubID` entry, or when a `Person`
record that isn't suspended lists a `github` account. For `kubernetes`, only a `kubernetes` entry counts. The trigger still starts runs from those sources, and each fails with
`InitiatorUnmapped` at the first task under such a policy. The controller knows only the
OIDC claims and the records, so with static tokens alone it reports GitHub and Kubernetes sources even when
the tokens name accounts. The condition is absent otherwise.

The authoring servers, in both modes, refuse a `kworkflow.dev/` annotation in what an agent
sends. The direct-mode server writes three of its own. On the Workflow,
`kworkflow.dev/approval-gated` is the mark. It says an agent applied this content, so a
trigger runs it only at a version a person approved for that trigger. On the trigger,
`kworkflow.dev/approval` is the ID of the approval the last apply opened, and `kworkflow.dev/approved-workflow` is the pin, the one
version of a marked Workflow that the trigger may run, as `<uid>/<generation>`, empty until
an approval fills it. A Workflow deleted and created again gets a new UID. While a trigger
is live on a marked Workflow and its pin is missing, empty or names any other version, the
trigger starts no run, its schedules pause, and `Compiled` is `False` with a message that
says so. A Workflow without the mark, which the authoring server never wrote, runs under any
live trigger at any version, except a trigger with a `kworkflow.dev/authored-by` label. A
live trigger with that label runs only a Workflow whose label has the same value.

## EventSource

Set exactly one of `webhook`, `direct`, `nats` or `kafka`. Secrets must be in the source's
namespace, and that namespace must be one the server reads.

A `secretRef` or `credentialsRef` Secret must list the source by name in its
`kworkflow.dev/event-sources` annotation, such as `kworkflow.dev/event-sources:
orders,payments`. Commas, spaces or new lines separate the names. A name matches exactly,
case included, and there is no wildcard. The server can read Secrets the source's author
can't, so it won't use a Secret whose owner hasn't shared it. A `webhook` or `direct` source
whose Secret doesn't list it answers every delivery 503. With the chart's credentials policy
on, which is the default, only someone who may `get` the Secret may create or change a
source that names it.

The server writes the status of `nats` and `kafka` sources. The `Ready` condition is `True`
with reason `Consuming` once the server consumes the source. It is `False` with reason
`SecretNotShared` when the Secret's annotation doesn't list the source, and `StartFailed`
with the error for any other failure, such as a wrong URL, a refused login or a missing
topic or stream. A source edited into a `webhook` or `direct` source loses `Ready`.

| Field | Type | Rules | Meaning |
|---|---|---|---|
| `spec.webhook` | object | One of four | A sender's own HTTP deliveries to `POST /hooks/<namespace>/<name>` |
| `spec.webhook.profile` | `github`, `genericHMAC` or `alertmanager` | Required | How the sender authenticates and how its deliveries become events. `github` signs the body. `genericHMAC` signs as Standard Webhooks specifies, over the delivery ID, a timestamp and the body. `alertmanager` sends a bearer token, checked as on a `direct` source. |
| `spec.webhook.secretRef` | object | Optional for `alertmanager`, and the `github` and `genericHMAC` profiles need it | The signing keys, or for `alertmanager` the shared bearer tokens. Leave it out of an `alertmanager` source to accept Kubernetes identities only. |
| `spec.webhook.secretRef.name` | string | Required | A Secret in the source's namespace. Its `kworkflow.dev/event-sources` annotation must list this source. |
| `spec.webhook.secretRef.keys` | list of strings | Required, at least one | Keys of that Secret. A delivery signed with any of them, or with any of them as its token, is accepted, so list two while rotating. |
| `spec.webhook.maxBodyBytes` | integer | At most 26214400 (25 MiB), default 1 MiB | Larger bodies get 413. Raise it only with external storage, because Temporal refuses an event's start over 2 MiB, and the sender gets 503 |
| `spec.direct` | object | One of four | CloudEvents with a bearer token to `POST /v1/events/<namespace>/<name>`. A Kubernetes ServiceAccount token is always accepted from an identity allowed to `create` `eventsources/events` on the source. |
| `spec.direct.secretRef` | object | Optional | Shared tokens, accepted besides Kubernetes tokens. Leave it out to accept Kubernetes identities only. |
| `spec.direct.secretRef.name` | string | Required | A Secret in the source's namespace. Its `kworkflow.dev/event-sources` annotation must list this source. |
| `spec.direct.secretRef.keys` | list of strings | Required, at least one | Keys of that Secret. Each value is an accepted bearer token. |
| `spec.nats` | object | One of four | A JetStream stream the server consumes |
| `spec.nats.url` | string | Required, `nats://`, `tls://`, `ws://` or `wss://` | Such as `nats://nats.nats.svc:4222` |
| `spec.nats.stream` | string | Required, `^[A-Za-z0-9_-]+$` | The stream. Core NATS subjects are not supported. |
| `spec.nats.consumer` | string | Required, `^[A-Za-z0-9_-]+$` | The durable consumer, which the server creates or updates |
| `spec.nats.filterSubject` | string | Optional | Limits the consumer to matching subjects |
| `spec.nats.credentialsRef` | object | Optional | A Secret with a `creds` key, or `username` and `password` keys. Its `kworkflow.dev/event-sources` annotation must list this source. |
| `spec.nats.credentialsRef.name` | DNS name | Required | The Secret's name |
| `spec.nats.maxDeliver` | integer | At least 1, default 5 | Failed deliveries before a message is dead-lettered. A malformed message is dead-lettered at once. When the server can't reach Temporal or Kubernetes, it redelivers the message for an hour and at least `maxDeliver` times. With a `deadLetterSubject`, it dead-letters such a message sooner if its next delivery would come after the message is half the stream's `MaxAge` old. It reads `MaxAge` from the stream's info. When the login may not read it, the server dead-letters the message on delivery `maxDeliver`. |
| `spec.nats.deadLetterSubject` | string | Optional | Receives malformed and undeliverable messages with a `Kw-Error` header. A stream must capture this subject, or every dead-letter publish fails and the message is redelivered until the publish succeeds or the stream deletes the message, as its `MaxAge` does. Without the field, those messages are dropped. |
| `spec.kafka` | object | One of four | A Kafka topic the server consumes as a consumer group |
| `spec.kafka.brokers` | list of strings | Required, at least one | Bootstrap brokers as `host:port`, such as `kafka.kafka.svc:9092` |
| `spec.kafka.topic` | string | Required, `^[A-Za-z0-9._-]+$` | The topic |
| `spec.kafka.group` | string | Required | The consumer group. A new group starts at the earliest offset. |
| `spec.kafka.credentialsRef` | object | Optional | A Secret with `username` and `password` keys for SASL. Its `kworkflow.dev/event-sources` annotation must list this source. |
| `spec.kafka.credentialsRef.name` | DNS name | Required | The Secret's name |
| `spec.kafka.saslMechanism` | `SCRAM-SHA-512`, `SCRAM-SHA-256` or `PLAIN` | Default `SCRAM-SHA-512` | How the credentials are sent |
| `spec.kafka.tls` | boolean | Default false | Connect over TLS, verified against the system roots |
| `spec.kafka.maxDeliver` | integer | At least 1, default 5 | Failed attempts before a message is dead-lettered. When the server can't reach Temporal or Kubernetes, it retries the message for an hour first, and later messages on its partition wait |
| `spec.kafka.deadLetterTopic` | string | Optional, `^[A-Za-z0-9._-]+$`, not `topic` | Receives malformed and undeliverable messages with a `kw-error` header. Without the field, those messages are dropped. |
| `spec.correlation` | object | Optional, any source kind | Routes events to runs waiting in a `waitEvent` step |
| `spec.correlation.keys` | map of key name to template over `event` | Required, 1 to 64 keys, names match `^[a-zA-Z][a-zA-Z0-9_]*$` | Each event gets one value per key. A list result gives one value per element, at most 10. An expression that fails, or an empty result, gives that event no value for the key. A key whose expression does not compile is skipped, and a Workflow that waits on it is `Compiled=False`. |
| `spec.correlation.retention` | Go duration | Default and maximum `24h`, and `0s` means the default | How long an event is kept for a run that has not subscribed yet. A change applies to events that arrive after it. |

## Person

The record of one person, in the release namespace. An administrator writes it, and no
Workflow refers to one. A person needs no record to sign in or to be named in a policy.
A person who signs in with an ID token, or acts in Slack, from an account that the record lists has
its `user`, `groups` and GitHub ID. Any other sign-in, and a static token, get nothing from a record
but a refusal. `metadata.name` is `spec.user` when that is a valid object name, and `u-` plus the first 32 hex digits of the user's SHA-256 otherwise.

| Field | Type | Rules | Meaning |
|---|---|---|---|
| `spec.user` | string | Required, 1 to 1,024 characters, can't change, no white space at its start or end, not starting with `system:`, `kworkflow:` or `machine:` | The person's name, as `humanPolicies`, `allowedStarters` and `allowedSenders` use it. The server matches it exactly, with no case folding |
| `spec.groups` | list of strings | Optional, at most 32, each unique, none starting with `system:`, `kworkflow:` or `machine:` | The person's groups, when they come in by an account that the record lists. A sign-in also keeps the token's groups |
| `spec.accounts` | list | Optional, at most 16, each `system` and `id` pair once | The person's accounts in other systems. When two Persons list the same account, both get the `Conflict` condition and the account stands for neither. List one `github` account. With two, the server refuses the person in Slack and at a listed sign-in |
| `spec.accounts[].system` | `slack`, `github` or `oidc` | Required | The system |
| `spec.accounts[].id` | string | Required, 1 to 512 characters | For `slack` the team and user as `T0123/U0456`. The team ID starts with `T` or `E` and the member ID with `U` or `W`, both in capitals and digits. For `github` the numeric user ID, as a string of 1 to 19 digits. The API server refuses a login. For `oidc` the person's sign-in, as the issuer, `#` and the ID token's `sub` claim, such as `https://id.example.com#a1b2c3`, with the issuer exactly as `server.oidc.issuer` has it. Whoever signs in with it is this person |
| `spec.suspended` | boolean | Default `false` | `true` refuses the person at every sign-in, with a static token, and when a bridge acts for them |
| `spec.scim` | object | Optional | What an identity provider's push owns about the person. An administrator may add it, with `source` and `externalID`, to a record that has none. The block can't be taken out of a record. Delete the record to undo it. The chart's `people.scim.tokensSecret` turns the push on |
| `spec.scim.source` | string | Required, a lower-case name of at most 63 characters, not `system`, `kworkflow`, `machine`, `oidc` or `kubeadm`, can't change | The provider, as the token that pushes for it names it |
| `spec.scim.externalID` | string | Required, 1 to 256 characters, can't change | The provider's ID of the person |
| `spec.scim.inactive` | `Disabled` or `Removed` | Optional | Refuses the person wherever `suspended` does. A push can't lift `suspended`, and `suspended` can't lift `inactive`. Write `inactive`, never `off`, which YAML 1.1 reads as a boolean |
| `spec.scim.email` | string | Optional, at most 320 characters | What the provider said. With `people.connect.byEmail`, the Slack bridge adds a Slack account to the one pushed record whose address equals the address that Slack confirmed for that account, when the record is on and lists no Slack account |
| `spec.scim.userName` | string | Optional, at most 256 characters | What the provider said. Nothing reads it yet |
| `spec.scim.displayName` | string | Optional, at most 256 characters | What the provider said. Nothing reads it yet |
| `spec.scim.givenName` | string | Optional, at most 256 characters | What the provider said. Nothing reads it yet |
| `spec.scim.familyName` | string | Optional, at most 256 characters | What the provider said. Nothing reads it yet |

## Group

A group of people, in the release namespace. It has either `spec.users` or `spec.scim`, and can't change from one to the other.

A hand-made Group lists people by name, and `metadata.name` is the group's name, such as `release-approvers`. Every Person in good order
whose `spec.user` it lists has that group, with or without a `scim` block. A suspended, inactive or broken Person, and a name that no Person has, get nothing. On the web it reaches only a person whose Person lists their `oidc` sign-in.
A pushed Group is written by an identity provider's push. A member has the group `<source>:<displayName>`, such as `pocket-id:Site Team`,
beside the groups of the record, and a policy names that. An entry of `spec.groups` that equals it is a grant of its own. Its `metadata.name` is `g-` and the first 32 hex digits of the SHA-256 of
`source`, a NUL byte and `externalID`, as [auth](../../../docs/auth.md#groups-of-people) shows. A pushed Group with another name counts for nothing.

| Field | Type | Rules | Meaning |
|---|---|---|---|
| `spec.users` | list of strings | At most 10,000, each unique, `[]` for none. No white space at either end. Not with `scim` | The `spec.user` of the people in a hand-made group |
| `spec.scim` | object | Optional, and then `users` is absent. Can't be added or taken out later | What an identity provider pushed about a group |
| `spec.scim.source` | string | Required with `scim`, a lower-case name of at most 63 characters, not `system`, `kworkflow`, `machine`, `oidc` or `kubeadm`, can't change | The provider. Only a Person with the same `scim.source` is a member |
| `spec.scim.externalID` | string | Required with `scim`, 1 to 256 characters, can't change | The provider's ID of the group |
| `spec.scim.displayName` | string | Required with `scim`, 1 to 256 characters, no control characters, no white space at either end | The group's name at the provider. Two Groups with one source and `displayName` stand for nobody |
| `spec.scim.members` | list of strings | Optional, at most 10,000, each unique | The UIDs of the Persons in the group. A UID that no Person has, or that a person of another source or a record made again has, counts for nobody |

## More examples

These validate in the skill's own tests.

A GitHub pull request review with a question policy:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: github
  namespace: team-a
spec:
  webhook:
    profile: github
    secretRef:
      name: github-hook
      keys: [current]
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: pr-review
  namespace: team-a
spec:
  humanPolicies:
    reviewers:
      users: [alice, bob]
      separationOfDuties: excludeInitiator
      deadline: 48h
  steps:
    - name: analyze
      timeout: 72h
      agent:
        agentRef:
          name: reviewer
        message: >-
          Review pull request ${{ input.pr }}. Reply with only a JSON object with the keys
          "risk" (low or high) and "summary".
        data:
          title: ${{ input.title }}
        policy: reviewers
  output:
    summary: "${{ has(steps.analyze.output.data.summary) ? steps.analyze.output.data.summary : steps.analyze.output.text }}"
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-review
  namespace: team-a
spec:
  workflowRef:
    name: pr-review
  sources:
    - eventSourceRef:
        name: github
  filter: event.type == 'pull_request.opened'
  input:
    pr: ${{ event.data.number }}
    title: ${{ event.data.pull_request.title }}
```

An approval with no agent, from a JetStream stream, with a dead-letter subject:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: orders
  namespace: shop
spec:
  nats:
    url: nats://nats.nats.svc:4222
    stream: ORDERS
    consumer: kworkflow
    filterSubject: orders.large
    deadLetterSubject: orders.dead
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: order-approval
  namespace: shop
spec:
  humanPolicies:
    finance:
      groups: [finance]
      deadline: 24h
      onDeadline: fail
  steps:
    - name: approve
      approval:
        policy: finance
        title: Approve order ${{ input.order }} for ${{ input.amount }}?
  output:
    approvedBy: ${{ steps.approve.output.responder }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: order-approval
  namespace: shop
spec:
  workflowRef:
    name: order-approval
  sources:
    - eventSourceRef:
        name: orders
  filter: has(event.data.order) && has(event.data.amount)
  input:
    order: ${{ event.data.order }}
    amount: ${{ event.data.amount }}
```

A tool that changes the cluster, approved call by call. The `Agent` binds its write tool
with `requireApproval: true`, so each call pauses for the `oncall` policy. The deadline is
below the step timeout, so an unanswered call becomes a "no" and the agent finishes
without it.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: alert-remediation
  namespace: team-a
spec:
  humanPolicies:
    oncall:
      groups: [sre]
      deadline: 1h
  steps:
    - name: remediate
      timeout: 2h
      agent:
        agentRef:
          name: sre
        message: >-
          Alert ${{ input.alertname }} is firing for ${{ input.workload }}. Find the cause.
          If a rollout restart is the right fix, restart it. Otherwise change nothing.
          End with a short report.
        data:
          summary: ${{ input.summary }}
        policy: oncall
  output:
    report: ${{ steps.remediate.output.text }}
```
