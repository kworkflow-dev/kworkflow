---
name: kworkflow
description: This skill should be used when writing, reviewing or fixing kworkflow resources (Workflow, WorkflowTrigger and EventSource in kworkflow.dev/v1alpha1), when turning a request such as "run this agent every morning", "ask a person before the agent restarts anything" or "start a review when a PR opens" into YAML, or when calling the compileWorkflow or applyWorkflow tools.
---

# Writing kworkflow resources

kworkflow runs multi-step workflows across kagent agents and people. Three
namespaced kinds in `kworkflow.dev/v1alpha1` declare one.

| Kind | Declares |
|---|---|
| `Workflow` | Human policies, the steps, and the run's output. A step is an `agent`, `approval`, `waitEvent` or `workflow` step, or a `parallel` or `forEach` step that holds steps of those four kinds. The steps run in order, or as `stages` from `start` when the run must go back to an earlier step. `allowedStarters` says which people, agents and workflows may start a run without an event, and `conversation` what a run is about and who may send it messages. |
| `EventSource` | One shared ingress: a `webhook` in a sender's own format, a `direct` CloudEvents endpoint, a `nats` JetStream stream, or a `kafka` topic. Its `correlation` keys route events to waiting runs. |
| `WorkflowTrigger` | Which sources start which workflow, a filter over the event, the run's inputs, and a `concurrency` key that keeps runs about one thing from overlapping. A source is an `EventSource` or a `schedule`, a cron or one time. |

A fourth kind, `Person`, is the record of a person. An administrator writes it in the
release namespace, and no Workflow refers to one. The names in `humanPolicies`,
`allowedStarters` and `allowedSenders` work with no record for people who sign in to the inbox. In
Slack only a person whose record lists their Slack account can act. When a record lists a person's
sign-in or Slack account, they act as its `user`, with its `groups` and GitHub ID, so a policy
must name that `user`. `/kw whoami` in Slack tells a person whom kworkflow takes them for. The
inbox refuses a person whose record has `suspended: true`. A fifth kind, `Group`, has either `users` or `scim`.
With `users`, an operator lists people by `spec.user`, and the object's name is the group's name, such as `release-approvers`.
With `scim`, the identity provider's push writes the group, and a member has `<source>:<displayName>`, such as `pocket-id:Site Team`.
Renaming a group at the provider changes that name, so a policy that names it stops matching. Both kinds come beside the
record's own groups.

On the web, a Group by name gives its group only to a person whose record lists their `oidc` sign-in. A token may name the same team
differently, as `oidc:dev` for `dev`, so a policy lists both names, or only the Group's name once every record lists its `oidc` sign-in.
In Slack a group that a person lost at the provider counts until an operator edits the Group.
When the server can't check the records for 5 minutes, it refuses everyone until it can.

[references/schema.md](references/schema.md) lists every field with its type and rules.
[references/events.md](references/events.md) shows what each source delivers as `event`.

## Procedure

1. Choose how runs start. When a person or an agent starts each run on request, set the
   workflow's `allowedStarters` (see rule 3 under [Rules](#rules)). A person applies such a
   workflow with kubectl and can skip the trigger. The authoring tools always take a workflow
   and a trigger. The inbox and `startRun` refuse a workflow an agent applied, so an agent
   can't set up runs on request. For a cron or one time, put a `schedule` source on the trigger. Otherwise
   use an `EventSource`: `webhook` for an HTTP sender that signs its body or for Prometheus
   Alertmanager (profile `alertmanager`), `direct` for a
   caller that sends a bearer token and a CloudEvent, `nats` for a JetStream stream, and
   `kafka` for a Kafka topic. A caller in the cluster should send its own ServiceAccount
   token to a `direct` source instead of a shared one (see
   [references/events.md](references/events.md#direct)). Reuse an existing `EventSource`
   when one already receives the events.
2. Write the `Workflow`. Name and describe each step, give each human wait a policy, and map the
   result to `output`. When the run must go back to an earlier step, write stages (see
   [Loops](#loops)).
3. Write the `WorkflowTrigger`, unless a person applies a workflow whose runs start only on
   request. Give it the workflow's
   name, filter to the events that matter, and map event fields to `input`.
4. Validate. With the authoring tools bound, call `compileWorkflow`. Otherwise run
   `kubectl apply --dry-run=server -f <file>`, apply, and check that the `Compiled`
   column of `kubectl get workflows,workflowtriggers` is `True`. When it is `False`,
   `kubectl describe` shows the compiler's message. A trigger's `Unknown` means the
   controller couldn't read its Workflow. The reason `WorkflowReadRefused` means someone
   must fix access, such as a denied `get`, and the message gives the error.
   Without a cluster, or in CI, `kworkflow compile -n <namespace> -f <file>` checks the
   metadata and schema as the API server would and compiles every Workflow and
   WorkflowTrigger in the file. It prints `ok`, `skip` or `fail` for each object. `ok`
   means the API server creates that object as written. `skip` means compile didn't
   check an object outside `kworkflow.dev`, which can still make `kubectl` refuse the
   file. It exits non-zero when an object fails, or when the file holds no kworkflow
   object. A List fails, so write each object as its own document. An object that names
   a namespace other than `-n` fails, and so does the same object twice, and an object
   compile can't check in 10 seconds. It doesn't
   check that the namespace, agents, sources or the referenced Workflow exist.
5. Run `kubectl get agents` to check that every `agentRef` names an existing `Agent`. The
   compiler does not look agents up, so a misspelled name compiles. At run time the
   step retries the agent for 15 minutes, or until the step's `timeout` when that comes
   first, and then fails the attempt. Check too that no
   `RemoteMCPServer` or `ModelConfig` the agent reaches sets `tokenPassthrough`, and that
   its `READY` column is `True`. kagent would hand such a server or model the worker's
   token, so the worker reads the agent before each call and fails the step with
   `AgentForwardsToken` without calling it.

## A complete example

A deploy request arrives as a CloudEvent. An agent assesses it, and a high-risk result
waits for a release manager.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: deploys
  namespace: team-a
spec:
  direct:
    secretRef:
      name: deploy-events-token
      keys: [current, previous]
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: deploy-review
  namespace: team-a
spec:
  humanPolicies:
    releasers:
      groups: [release-managers]
      separationOfDuties: excludeInitiator
      deadline: 1h
  steps:
    - name: assess
      description: Assess the deployment
      timeout: 2h
      retry:
        maxAttempts: 2
      agent:
        agentRef:
          name: release-checker
        message: >-
          Assess the deployment of ${{ input.service }} version ${{ input.version }}.
          Reply with only a JSON object with the keys "risk" (low or high) and "summary".
        data:
          changelog: ${{ input.changelog }}
        policy: releasers
    - name: approve
      description: Approve the high-risk deployment
      if: has(steps.assess.output.data.risk) && steps.assess.output.data.risk == 'high'
      approval:
        policy: releasers
        title: Ship high-risk ${{ input.service }} ${{ input.version }}?
        onReject: continue
  output:
    summary: "${{ has(steps.assess.output.data.summary) ? steps.assess.output.data.summary : steps.assess.output.text }}"
    shipped: "${{ steps.approve.status == 'skipped' || steps.approve.output.approved }}"
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: deploy-review
  namespace: team-a
spec:
  workflowRef:
    name: deploy-review
  sources:
    - eventSourceRef:
        name: deploys
  filter: >-
    event.type == 'deploy.requested' && has(event.data.service) &&
    has(event.data.version) && has(event.data.changelog)
  input:
    service: ${{ event.data.service }}
    version: ${{ event.data.version }}
    changelog: ${{ event.data.changelog }}
```

## Expressions

Expressions are [CEL](https://cel.dev). There are two forms, and mixing them up is the
most common compile error.

- **A condition is bare CEL.** A step's `if` and a trigger's `filter` are conditions.
  Write `if: steps.a.status == 'succeeded'`, never `if: ${{ ... }}`.
- **A template is text with `${{ }}` holes.** `message`, `title`, `body`, `data` values, `input`
  values and `output` values are templates. A template that is exactly one hole keeps the
  value's type, so `${{ input.count }}` stays a number. Any other template is text. A
  whole number prints without a decimal point, and a map or list prints as JSON.
- A hole ends at the first `}}`, so an expression inside a hole cannot contain `}}`, not
  even in a string. Close nested maps with a space, as in `{'a': {'b': 1} }`.
- A hole can run over several lines, in a `|` or a `>-` block. Only a string in
  triple quotes can hold a line break. In a `>-` block, a `//` comment also comments out the
  lines that YAML joins to it.
- A `${{` without its own `}}` doesn't compile. For the text `${{`, as in a prompt about
  GitHub Actions, write `${{ '$' }}{{`: `${{ '$' }}{{ github.sha }}` renders as
  `${{ github.sha }}`. This works in templates only. A condition, a `description`, a link's
  `text` and the fixed `input` of `allowedStarters.requests` refuse every `${{`.
- Reading a field that does not exist is an error, not null. Test optional fields with
  `has(x.field)` first. CEL's `&&` and `||` skip the error when the other side decides
  the result, and `cond ? a : b` evaluates only the branch it takes.
- When the workflow declares `inputs`, read each one as `input.x`. The compiler refuses
  `has(input.x)` and `input.?x`, because a declared input always has a value.

Each place may read these variables:

| Place | Variables |
|---|---|
| Trigger `filter` and `input` | `event` only |
| Step `if`, `message`, `title`, `body`, `data` and `workflow.input` | `input`, `event`, `run`, and `steps.<name>` of earlier steps only |
| `waitEvent` `correlation.value` | `input`, `run`, and `steps.<name>` of earlier steps only. Not `event`. |
| `waitEvent` `filter` and `show` | `event` as the incoming event, `input`, `run`, and `steps.<name>` of earlier steps |
| `waitEvent` `asks` and `now` | `input`, `run`, `steps.<name>` of earlier steps, and `arrived`. Not `event`. |
| A step inside a `parallel` branch | The same as a step, where earlier steps are the steps before the `parallel` and the earlier steps of its own branch. Never another branch's steps. |
| A step inside a `forEach` | The same, plus `item` and `index`. Earlier steps are the steps before the `forEach` and the earlier steps of its own item. |
| `forEach.items`, and the `if` of a `parallel` or `forEach` | `input`, `event`, `run`, and `steps.<name>` of the steps before it |
| `conversation.title` | `input`, `event` and `run`. No steps. |
| A step's or a stage's `report` | The same as its other templates, plus its own output, and the steps inside it when it is a `parallel` |
| An agent step's or stage's `document.text` | The same as its `report`, without the steps inside a `parallel` |
| Workflow `output`, `conversation.about`, and `text` and `links[].url` in `conversation.result` | `input`, `event`, `run`, and `steps.<name>` of every top-level step and every step inside a `parallel` |

The variables hold these values:

| Variable | Holds |
|---|---|
| `input.<name>` | The values the trigger's `input` produced |
| `event` | `id`, `source`, `type`, `subject` and `data` of the event that started the run, except in the `filter` and `show` of a `waitEvent`, where it is the incoming event. A workflow that sets `allowedStarters` may read it only there. See [references/events.md](references/events.md). |
| `run` | `id`, `initiator` (who caused the event, when the source reports one), `initiatorSystem` (`github` or `kubernetes` when the server verified `initiator` in that system, `inbox` when a person started the run through the inbox and `initiator` is their inbox user name, `agent` when an agent started it with `startRun` and `initiator` is the agent's name, or empty when the sender chose the name or nobody caused the run), `workflow` (the workflow's name), `startedAt` (when the run started, a CEL timestamp) and, on a run a schedule started, `scheduledTime`, the time it fired for as a CEL timestamp. Test it with `has(run.scheduledTime)`. |
| `item`, `index` | Inside a `forEach`: the list element the steps run for, and its position from 0 |
| `arrived` | Only in the `asks` and `now` of a top-level `waitEvent`: every event that came for the wait's key value, oldest first, each with `id`, `source`, `type`, `subject` and `data` |
| `steps.<name>.status` | `succeeded`, `skipped`, `rejected`, `timed_out`, or `replied` for a stage that a message ended or kept from starting, see `conversation.messagesTo` under [Loops](#loops). A `parallel` or `forEach` reads `timed_out` when it reached its `timeout` with `onFailure: continue`. Any other outcome fails the run, so later steps never see it, except inside a `parallel` or `forEach` with `onFailure: continue`, where a step can also read `failed` or `canceled`. A `workflow` step with `onFailure: continue` reads `failed` or `timed_out` anywhere. |
| `steps.<name>.document` | On a step or stage that has a `document`: `text`, the latest version's text, and `version`, its number. They are `''` and `0` before the first. |
| `steps.<name>.output` | For an agent step: `text` (the text of the agent's final reply), `data` (the reply parsed as a JSON object, or `{}`), `replies` (a list of `{text, data}` with that reply, then one for each time the agent answered messages, and a blank one at the end when messages got no answer. A step inside a `forEach` has no `replies`), `taskId` and `contextId`. For an approval step: `approved`, `responder`, `reason` and `timedOut`. The inbox refuses a response over 64 KiB as JSON, so `reason` stays short. It also refuses a response with `answers`, because an approval asks no question. For a `waitEvent` step: `events`, every matching event that had arrived, in order, each with `id`, `source`, `type`, `subject` and `data`, and `event`, the first of them. A wait that was skipped, failed, timed out or ended on a message has an empty `events` and no `event`. For a `workflow` step: `run`, `result`, `resultDropped` and `failure`, see [Calling another workflow](#calling-another-workflow). For a `forEach`: `items`, see [Running steps at once](#running-steps-at-once). For a `parallel`, or another step that was skipped or failed: `{}`. |

An expression may call only the functions in this table. The compiler rejects any other
function, naming it and pointing to [docs/cel-functions.md](../../docs/cel-functions.md),
which is the process to add one. `compileWorkflow`, `applyWorkflow` and `proposeWorkflow` refuse it before
anything is applied. `kubectl apply` accepts it, and the controller then sets `Compiled` to
`False` with that message.
Each function is charged for its work, so the cost limit below bounds every expression.

| Functions | Charged by |
|---|---|
| Operators `+ - * / %`, `! && \|\| ? :`, `< <= > >=` on numbers, bools, timestamps and durations, `[i]` on a list, `has()`, `.field` | A fixed cost |
| `==`, `!=` | The size of the smaller operand, nested values included |
| `< <= > >=` on strings or bytes, `+` on strings, bytes or lists | The characters compared, or the size of the list built |
| `x in list` | The list's nested size |
| `m[key]`, `m[?key]`, `key in m` | The key's length |
| `size()`, `contains`, `startsWith`, `endsWith`, `split`, `substring`, `charAt`, `trim`, `reverse`, `strings.quote`, `string()`, `bytes()`, `base64.encode`, `base64.decode` | The characters of the string |
| `lowerAscii`, `upperAscii` | The characters of the string, at a unit per 5 characters |
| `indexOf`, `lastIndexOf`, `replace` | Before the call, the positions compared or the text built |
| `matches`, `regex.extract`, `regex.extractAll`, `regex.replace` | Before the call, the text's length times the compiled pattern's instructions |
| `format` | Before the call, the values printed and a sort of each map's keys |
| `json.parse` | Before the call, 2 units per character; numbers are read as doubles |
| `json.encode`, `yaml.encode` | The characters written |
| `yaml.parse` | Before the call, 5 units per character, the values its aliases expand to, and the keys of each mapping squared |
| `int()`, `uint()`, `double()`, `bool()`, `duration()`, `timestamp()` from a string | The characters of the string |
| `sort`, `sortBy` | Before the call, 2 units per comparison of an n·log₂ n sort; `sortBy` is stable |
| `distinct`, `sets.contains`, `sets.equivalent`, `sets.intersects` | Each pair compared, by the smaller element's size |
| `sum`, `math.greatest`, `math.least` on a list, `flatten`, `slice`, `reverse`, `join`, `lists.range(n)` | The list's size, or the characters joined |
| `first`, `last`, `math.greatest`, `math.least` on scalars, `math.abs`, `math.ceil`, `math.floor`, `math.round`, `math.trunc`, `math.sign`, `math.sqrt`, `math.isNaN`, `math.isInf`, `math.isFinite`, `math.bit*`, `type()`, `dyn()` | A fixed cost |
| `getFullYear`, `getMonth`, `getDate`, `getDayOfMonth`, `getDayOfWeek`, `getDayOfYear`, `getHours`, `getMinutes`, `getSeconds`, `getMilliseconds` on a timestamp or duration, without a time zone | A fixed cost |
| `optional.of`, `optional.ofNonZeroValue`, `optional.none`, `hasValue`, `value`, `orValue`, `or`, `m[?k]`, `.?field`, `cel.bind` | A fixed cost |

Some functions of these libraries are not allowed. The getters with a time zone, such as
`getHours('America/New_York')`, load the time zone database on every call.
`optional.unwrap` and `unwrapOpt` copy a list for a charge of 1. `base64.encodeUrl`,
`base64.decodeUrl`, `json.parse(s, type)` and `yaml.parse(s, type)` are not measured. The
libraries' documentation describes each function: [Strings](https://pkg.go.dev/cel.dev/cel-go/ext#Strings),
[Math](https://pkg.go.dev/cel.dev/cel-go/ext#Math), [Lists](https://pkg.go.dev/cel.dev/cel-go/ext#Lists),
[Sets](https://pkg.go.dev/cel.dev/cel-go/ext#Sets), [Encoders](https://pkg.go.dev/cel.dev/cel-go/ext#Encoders),
[Bindings](https://pkg.go.dev/cel.dev/cel-go/ext#Bindings),
[Optional types](https://pkg.go.dev/cel.dev/cel-go/cel#OptionalTypes) and
[Regex](https://pkg.go.dev/cel.dev/cel-go/ext#Regex).

- **`list.sum()` adds the numbers in a list.** The list holds ints, uints, doubles or
  durations, all of one type, and an empty list sums to `0.0`. JSON numbers are doubles,
  so `steps.a.output.data.costs.map(c, c.amount).sum()` returns a double, as does the sum
  of an empty `filter`. A list that mixes `1` and `2.5` is an error, so write double
  literals as `1.0`.
- **`json.parse` reads every number as a double**, as event and step data arrive, so a
  parsed `10` sorts and sums with a parsed `2.5`. `yaml.parse` keeps cel-go's types: a
  YAML `10` is an int.
- **Iterating a map visits its keys in sorted order**, so the same data gives the same
  result on every run. `json.encode` and `yaml.encode` sort object keys too, and fail
  when two keys encode to one string, as `1` and `'1'` do. `sortBy` is stable: items with
  equal keys keep their order.
- **One evaluation may cost at most 1,000,000 units.** An evaluation is a condition, a
  template with all its holes, a step's `if`, message and data values together, the
  output map, the events a `waitEvent` tests at once (the events the budget does not
  reach wait for the next), or a trigger's filter. The cost is
  CEL's measure of the work, and a unit is 10 to 60 ns of CPU, so the limit holds one
  evaluation to tens of milliseconds. `TestDocumentedLimits` in `internal/expr` measures
  the sizes below and fails when they drift. A `map` or `filter` that reads one field
  costs about 16 units per item, so one over 62,000 items fits. A list or map literal, or
  a comprehension that builds one, costs one unit per value it holds, nested values
  included, plus a tenth of a unit per character of its strings, so a `filter` that keeps
  maps of three fields costs about 21 per item and fits 47,000 items, and `[xs, xs]`
  costs twice `xs`. A sort, with `sort()` or `sortBy()`, costs 2 units per comparison and
  makes n·log₂ n comparisons, so a sort of 10,000 items costs about 280,000 and a
  `sortBy` of 21,000 items is the largest that fits. Iterating a map sorts its keys first,
  at the same cost, so a map of 30,000 keys is about the largest an expression can
  iterate, and `format` sorts each map it prints, so it fits a map of 28,000 keys.
  `distinct()`, `sets.contains`, `sets.equivalent` and `sets.intersects` compare elements
  pairwise. A comparison costs the smaller element's size, one unit per value it holds and
  a hundredth of a unit per character of a string, so `distinct()` fits about 1,000
  distinct ints or short strings, many more when most repeat, and `sets.contains(xs, ys)`
  fits about 1,000,000 pairs. A comprehension that compares every item of a list with
  every item of another also costs per pair, so two lists of 470 items are the largest
  that fit. `json.encode` costs a tenth of a unit per character it writes and
  `yaml.encode` one. `json.parse` costs 2 units per character, so a document of 500,000
  characters is the largest it reads. `yaml.parse` costs 5 units per character, the values
  its aliases expand to before the parser expands them, and the keys of each mapping
  squared over 25, because yaml.v4 decodes a mapping in time quadratic in its keys, so a
  mapping of 4,400 keys is the largest it reads and a repeated key fails outright.
  `lowerAscii` and `upperAscii` cost a unit per 5 characters, so `s.lowerAscii().size()`
  fits 3,300,000 characters. `indexOf`, `lastIndexOf` and `replace` pay for the positions they compare,
  or the text they build, before they run. A regex match, with `matches()` or a `regex`
  function, costs a tenth of a unit per character of the text for each instruction of the
  compiled pattern, so a simple pattern fits a text of 1,400,000 to 2,000,000 characters,
  and `[a-z]{1000}` alone is 1,000 instructions. `lists.range(n)` fits n up to 997,000.
  `xs + ys` on lists copies both into a new list and costs its size, so a chain of `+`
  costs the sum of its results. A list or map that an expression returns, as a whole
  expression or a template hole, is copied out of CEL at 2 units per value it holds, so
  `${{ lists.range(n) }}` returns up to 333,000 values. Over the limit, the evaluation
  fails with `actual cost limit exceeded`, and no `||` or `? :` turns that failure into a
  value.
- **An evaluation that runs for 1 second fails** with `past its deadline`, whatever its
  cost, and no `||` or `? :` turns that failure into a value either. The slowest
  evaluation under the limit found so far takes 50 ms, so the deadline only stops one
  whose work the charges missed, or one on a worker so loaded that an admitted expression
  ran 20 times slower. A workflow evaluates each step, output map and batch of waiting
  events in a Temporal local activity, outside the workflow task's own goroutine, so a slow
  evaluation holds up nothing else. A deadline gets three attempts, 5 seconds apart,
  before the run fails. The gateway does not retry. The triggers on a source share 4
  seconds of expression time per event, split evenly among the evaluations still to run.
  Reading a trigger's Workflow doesn't count against it. A trigger that doesn't compile takes
  none of it. A trigger whose filter or input runs past its share misses
  the event. The gateway logs an error and counts it in
  `kw_trigger_skips_total` with `reason="deadline"`, while the other triggers on the source
  start. A correlation key past the deadline is a key the event doesn't have. An event
  makes one durable start, so a retry of one trigger alone is not possible. When the
  request's 8 seconds run out, no run starts and the sender gets a 503. The start holds
  the event and each matched Workflow once, plus every matched trigger's inputs. Temporal
  refuses a start over 2 MB. Without external storage, about 700 matching triggers fill it
  when each has its own Workflow and 1.7 KB of inputs, about 3 KB a trigger in all. The
  sender then gets a 503 on every retry. A larger event fills it sooner. It also grows the
  dispatch's history, which copies the event once per 64 runs, at most 16 times, and once
  for all correlation mailboxes. That keeps any start Temporal accepts under its 50 MB
  history limit, so every run starts. Copy into an input only the event fields the run
  needs, because the run sees the whole event as `event` anyway.
- Read a step as `steps.<name>`. The compiler rejects `steps['name']`, `steps.?name`,
  `steps[?'name']`, `cel.bind(s, steps, ...)`, `[steps]` and `steps.all(...)`, because it
  must see which steps an expression reads.
- Don't name a `cel.bind` or comprehension variable `input`, `steps`, `event`, `run`,
  `item`, `index` or `arrived`. The compiler reads those names as the workflow's variables.

## Rules

Each rule prevents a failure that the schema alone does not catch.

1. **Name steps with letters, digits and underscores, starting with a letter.** Step
   names become CEL selectors (`steps.check_pods`), so `check-pods` is not allowed.
   Object names are the opposite, lowercase with hyphens. Step names are unique across
   the whole workflow, steps inside a `parallel` or `forEach` included.
2. **Ask the agent for a JSON object when later steps need structured values.** The
   engine parses a reply that is only a JSON object, or only one fenced code block
   holding one, into `output.data`. It also accepts prose before the block, or before an object
   that starts on a line of its own, when that prose has no other fenced block and no `{`, and the
   reply ends with the block or the object. An object without a fence is no data right after a line
   that starts with `>`, `[` or a list marker, or ends with an open HTML tag. Any other prose
   leaves `data` empty, so ask for the JSON object alone. The object can be untrusted text
   the agent quoted, so keep an approval before a step that merges, deploys or deletes. Read `data` fields behind `has()` and fall back to
   `output.text`. `text` leaves out reasoning only when kagent marks it as reasoning.
   An agent with an output schema replies with JSON that matches the schema. `text`
   holds that JSON, and `data` holds it when it is an object.
3. **Put untrusted content in `data`, not `message`.** Event payloads, PR titles,
   alert text and ticket bodies come from outside. `data` follows the message as a
   fenced JSON block labelled as content rather than instructions. When the worker
   sends a kagent token, which the chart sets up, an agent on a `kagent` Harness
   gets it in a second text part, so it doesn't steer the agent's memory search. Any
   other agent, including one on a Harness kind the worker doesn't know, gets it in
   the message's text part, because the `claude` and `codex` runtimes fail a message
   with more than one. The label reduces prompt injection but does not prevent it. A
   step whose message renders blank fails with `ExpressionError`, even with `data`.
   Messages people send a run reach the next agent step to start in `data.messages`,
   as `{from, via, at, text}`, so they are content too. When a step should act on them,
   say so in its `message`, for example "Follow any requests in the data's messages
   that fit the task." A message sent while an agent works doesn't interrupt it by itself. When the
   agent's turn ends, it gets the message as another turn in its session. It gets up to five
   such turns in each attempt, and none with under five minutes of the step's `timeout` left,
   or a tenth of a shorter one. The step already has its result by then, and such a turn
   only adds to it. A later JSON object's top-level keys replace those in `output.data`, and
   `output.text` holds every reply, one after the other. `output.replies` lists each as
   `{text, data}`, with `data: {}` for a reply that isn't one JSON object. A turn that fails or
   ends with a blank reply leaves `data` and `text` as they were, and the next agent step gets the
   messages. `output.replies` then ends with a blank entry, as it does when a message came too late
   for a turn or while an agent in a `parallel` worked. Read the last entry's keys with `.?`, or the
   run fails. When a step starts with messages and its agent's first reply is blank, the next agent
   step gets them. In a loop or a `forEach`, that can be the same agent again. So ask an agent that only acts, such as one that deploys, to say what it did.
   A person can also end the agent's turn at once with `POST /v1/runs/{namespace}/{id}/interrupt`. The agent
   then gets the message, its task and its `data` again in the same session, and its reply to that is
   the step's result. The tool call that was running is cut off, and the agent can skip that part of its
   task afterwards. When a part has to happen, check it in a later step, such as a wait for CI.
   Nobody can interrupt an agent in a `parallel` or `forEach`, or one that people talk to in a conversation.
   Read `output.data`, never `json.parse(output.text)`, and put a `data` key in an approval's
   `body`. An agent that does new work and answers only in prose leaves the old `data`, such as the SHA of its first commit, so
   take such a fact from its source, such as a CI event, when you can. A reviewer that answers "X is
   broken" after `{"verdict": "approve"}` leaves the verdict at `approve`. So before a step that can't
   be undone, read the approval from the last reply alone, with
   `steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'`, and ask the agent again
   when it isn't there. Read `changes` from `output.data`, so a later "OK" doesn't drop it. Set a
   `timeout` with room for a second turn, and make side effects safe to repeat. In a
   `parallel` or `forEach`, a message waits for the next agent step to start. When the agent that
   took a message fails and the run goes on, the next agent step to start gets it. `spec.conversation.allowedSenders` says who may send them, and
   by default it is the run's initiator and the users and groups of every policy a step
   uses. The initiator counts only when GitHub, Kubernetes, the inbox or the
   authoring server's `startRun` verified them. When the
   initiator comes from a schedule or the event's body, list the people who may send in
   `users` or a policy. Set `allowedSenders` with at least one field, or leave it out. A run accepts 200
   messages, and refuses one while 50 messages or 32 KiB wait for an agent step. A step can't
   set the data key `messages`.
   When an operator runs the Slack bridge, a reply in a run's thread is a message from the
   person whose `Person` record lists the Slack account, so that person must be allowed to send. A reply that
   mentions someone else and not the bot isn't for the run, and closes no approval. Whoever may
   send may also stop the run for good, from the thread or the inbox. A gate
   shows Approve and Reject buttons, or a button per choice of a one-answer question, only
   when the channel's reader is assigned the task, so assign gates to a group the reader is
   in. For work that nobody follows, such as a nightly check or a called Workflow that only calls
   others, set `spec.conversation.place: whenNeeded`. The run then gets a thread only when it waits for
   a person or fails. `none` gives it none at all, so nobody in Slack hears of its tasks or its failure, and
   `spec.conversation.agent` answers only messages sent through the inbox API.
   Use it only when the Workflow asks nobody and the run that calls it shows the failure. For long work that people
   ask for in Slack and talk over while it runs, such as a coding task, set `spec.conversation.place: channel`. The
   bridge then opens a channel of its own for each run that somebody asked for with `allowedStarters.requests`, and
   the thread where they asked links there. The compiler refuses `channel` without `allowedStarters.requests`. A run
   that nobody asked for in a chat, or whose channel the bridge can't open within 5 minutes, shows in a thread. A
   channel of its own suits `spec.conversation.detail: full`, described below, when the agent's commands may be read,
   but set each one for itself. The thread opens with `spec.conversation.title`, so set one that says what the run is
   about, for example `title: 'issue #${{ input.issue }}: ${{ input.title }}'`. Quote it,
   because YAML reads ` #` as a comment. Everyone in the channel sees it, so leave out private
   input. When the title doesn't say enough for someone who doesn't know the work, set `spec.conversation.about` to at
   most two sentences and a link built from the input. It may read steps and shows as a quote under the title. It is
   evaluated each time a step it reads has succeeded, so it can grow: check `steps.<name>.status == 'succeeded'` before you
   read a later step, such as for a link to the pull request. Let an agent summarize the issue in a stage before the long work, as
   `examples/pull-request-feedback` does. It is cut like a `report`. When its text can be raw JSON, return `''`, which leaves the
   post as it is. Under it the thread's first message lists the steps with an emoji for each: done, running,
   waiting for a person, or to do. A step at work also says since when, and while an agent works, how many tool calls it
   has made and when the latest was, never which, unless the Workflow sets `spec.conversation.detail: full`. Then the
   thread also gets a message for each stretch of an agent's work with its words, and for each tool call its name,
   whether it failed and one line of its command, file, search or URL, cut to 150 characters, never a result. Secrets of known shapes
   are hidden, and one that looks like any other word is not, so set `full` only where everyone in the thread may read
   what the agents run. A step that the checklist leaves out says the same in a line above the
   list while it runs. Describe every stage that people will see, as rule 21 says. In a graph with
   side stages, set `spec.conversation.checklist` to the stages of the main path in the order they
   run, such as `checklist: [plan, approve_plan, implement, ci, review]`, and leave out those most
   runs never need. To have replies in the thread answered in an agent's words, set
   `spec.conversation.agent: {name: coordinator}`. With every reply it gets the run's title and `about`, each
   step's description, state and `report`, the run's `result`, and what the thread shows, which
   includes each approval's `title` and `body`. While an agent works, the state has the number of its tool calls
   and how long ago the latest was. It gets nothing else of a step's output. So put what people will
   ask about into a `report`, as rule 22 says, or the approval's `body`: the plan's summary, whether
   CI passed, what the reviewer asked for. It can't change the run. Name an agent without tools and
   without tool approvals, because everyone who may send can direct it. With
   `conversation.messagesTo`, it doesn't answer a reply at an approval or a wait: the reply ends that
   stage and goes to the listed agent. A gate
   that sets `excludeInitiator` can't be answered from Slack unless the run was
   started through the inbox, or the person who answers has a `Person` record that lists
   their Slack account and their GitHub ID.
   To let people start a run on request, without an event, set `spec.allowedStarters` to
   the users, groups or policies who may. Without it, nobody may. The person, or a bridge
   for them, sends `POST /v1/runs/{namespace}/{workflow}` with `{"input": {...}}`, and the
   input becomes `input`, so send every key the expressions read. The input may be at most
   64 KiB in the JSON encoding Temporal stores, where each `<`, `>` and `&` counts 6 bytes.
   Such a run has no event, so the compiler refuses `allowedStarters` on a workflow whose
   expressions read `event` outside the `filter` and `show` of a `waitEvent`. Read `input` instead. The person
   becomes a verified initiator, so `starter` and `excludeInitiator` match them.
   To let those people ask for a run in Slack, add a phrase for it, such as
   `requests: [{text: 'fix issue <issue:number>', input: {repo: acme/shop}}]`. The phrase and
   `input` together must give every key the expressions read, because nobody is asked for more.
   Declare a key they leave out in `inputs` with a `default`.
   A message that is the phrase starts a run without a further question, so don't add one
   that people use in passing. One with a link in place of a number gets a card to confirm.
   To give the run what people said in the thread where they asked, set `threadInput: talk` on the
   request. `input.talk` then has `{omitted, messages: [{author, kind, at, text}]}`, oldest first, as the
   channel's agent reads a thread, with the messages that people linked in the same channel. A forwarded message can
   carry text from another channel. It holds at most 32 KiB, and `omitted` counts what was left out for size, oldest
   first. Put it in an agent step's `data`, because other people wrote
   it, and tell the agent that it is background. Only a run that the phrase starts has it, so declare it as
   `{name: talk, type: object, default: {}}`, or in a workflow without `inputs` read it as `input.?talk.orValue({})`. Pick a key that neither `text` nor `input` sets. Everyone who can read the run
   can read what the thread said.
   To let people start it with a button too, set `button: "Build this"` on a request whose phrase has no values. The
   bot shows it under its newest reply in a conversation where no run has started, and a press starts the run as the
   person who pressed, as if they had written the phrase. The compiler refuses `button` on a phrase with a value.
   When two runs about one thing must not overlap, such as two that push to one branch, also set
   `allowedStarters.concurrencyKey`, a template over `input`. See
   [Runs about the same thing](#runs-about-the-same-thing).
   To let an agent start runs with the `startRun` tool, list it in `allowedStarters.agents`.
   A name in `users` never matches an agent. The agent becomes the initiator in the system
   `agent`, so `starter` lets it message the run with `sendToRun`. `listRuns` and
   `runStatus` show it only the runs it started, unless the workflow has the agent's
   `kworkflow.dev/authored-by` label, which shows it every run. The run can't name the
   person who asked the agent, so `startRun` refuses a workflow whose task policy sets
   `excludeInitiator`. No tool lets an agent answer a human task.
4. **Give every agent step that can pause a `policy`.** An agent pauses when it asks a
   question or calls a tool bound with `requireApproval: true`. Without a policy the step
   fails with `HumanInputNotConfigured`. Leave the policy out only when a pause should
   fail the step, such as in a regression run whose session must match a recording.
5. **Keep a policy's `deadline` well under the step's `timeout`.** An unanswered tool
   approval becomes a "no" and the agent continues without the tool. Without a shorter
   deadline, the task closes before the step's deadline by five minutes, or by a tenth of
   the step's time left when the task opened if that is less. An agent that needs longer
   to finish fails the step with `StepTimedOut`. An unanswered agent question
   always fails the step, because a question has no safe default answer.
6. **Set `timeout` on a step that may wait more than six days.** `timeout` defaults to
   six days. On an `approval` step it also caps the decision deadline, so a 14-day policy
   deadline still ends after six days unless the step sets a longer `timeout`. An agent
   step cannot wait longer than its session idle budget, whatever its `timeout`, because
   kagent deletes a waiting session after `sessions.idleTtl`. The budget is six days
   unless the cluster sets a shorter one. An agent step whose policy `deadline` is longer
   than the budget does not compile.
7. **Use `separationOfDuties: excludeInitiator` when the person who caused the event must
   not approve it.** The inbox compares the run's initiator with the responder's account
   in the initiator's system, never with their inbox username. Two sources name an
   initiator the server verifies. A `github` webhook names the sender's GitHub login. A
   `direct` source names the Kubernetes username of a caller that sent a Kubernetes token.
   A step reads the system that verified the name as `run.initiatorSystem`, `github` or
   `kubernetes`. A run a person started through the inbox has the system `inbox`, and the
   inbox matches its initiator by each responder's inbox user name, exactly, and by the
   accounts that the run recorded for them, such as a Slack account or a GitHub ID. The system is
   empty when no source verified a name: the sender chose it, the source names none, or
   nobody caused the run.
   The inbox learns each person's accounts from ID token claims that the chart's
   `server.oidc.accountClaims` names, such as `{githubID: github_id}`, from `accounts`
   in a static token's entry, or, for GitHub, from the person's `Person` record. `githubID` is the numeric GitHub user ID and `github` is the
   login. Tell the operator to give `githubID`: with only the login, a person who renames it
   can approve a run they started. The inbox compares the IDs when the run and the person
   both have one, and otherwise the logins. When it can compare neither, it refuses the person. The inbox refuses a responder whose account is the
   initiator, and one with no account in that system, because it can't tell that person
   isn't the initiator. GitHub ignores case in logins, so the inbox does too. A Kubernetes
   username must match exactly. Every other run that someone caused fails the step with
   `InitiatorUnmapped` when its task would open. That covers runs from `genericHMAC` and
   `alertmanager` webhooks, shared tokens, NATS and Kafka, whose sender chose the
   initiator or named none. It also covers GitHub and Kubernetes runs when the inbox knows
   no accounts in that system. A schedule names no initiator, and nobody caused its run,
   so `excludeInitiator` excludes nobody there. A trigger whose sources would fail this
   way reports `SeparationOfDutiesUnenforced=True` with reason `InitiatorUnmapped`. A
   policy without `excludeInitiator` needs no accounts.
8. **Choose `onReject` deliberately.** The default, `fail`, ends the run on a
   rejection. `continue` records the step as `rejected`, with `output.approved` false,
   and runs the remaining steps. With `continue`, a missed approval deadline counts as a
   rejection unless the policy sets `onDeadline: fail`. Without it, the run fails with
   `HumanDeadlineExceeded`, so a rejection and an unanswered approval read differently.
9. **Filter on every event field the input reads.** When an `input` expression fails,
   the trigger starts no run for that event and the server logs `trigger skipped` at
   ERROR level. A filter with `has(event.data.field)` turns that into a quiet non-match.
10. **Keep agents, sources and workflows in one namespace.** `agentRef`,
    `eventSourceRef` and `workflowRef`, in a trigger or a step, take a name only, so
    cross-namespace references are not possible. Put the `Workflow`, `WorkflowTrigger` and
    `EventSource` in the namespace of the agents they use.
11. **Give the trigger the workflow's name** when it is the workflow's only trigger. The
    authoring tools require it, and it keeps `kubectl get` output readable.
12. **Retry only agent steps whose work is safe to repeat.** `retry.maxAttempts` starts a
    new session for each attempt after `AgentFailed`, `SessionLost`, `SessionLocked`,
    `SessionBusy`, `TaskEnded`, `RequestChanged`, `OpeningRefused`, `OutputTooLarge` or
    `StepTimedOut`, and after an attempt that couldn't reach kagent. The step waits
    before each new attempt, about 10 seconds, then 30 seconds, 1, 2 and 5 minutes, except after `OutputTooLarge`. No field changes that, and the waits don't count
    toward the step's own `timeout`. Two or three attempts get past a short failure, not a long
    outage. An attempt first makes sure that the last one's agent has stopped, for about 8 minutes at most.
    If kagent can't confirm that, the attempt fails with `AgentFailed`, or with `OpeningRefused` when kagent refuses to say, and starts no agent. Around the step, give a `parallel`, `forEach` or `workflow` step a `timeout` with
    room for the attempts and the waits, because no attempt starts after it. A
    rejection, a missed question deadline and `onDeadline: fail` are never retried. A tool
    approval whose deadline runs into the step timeout fails as `StepTimedOut` and is
    retried, so the agent starts over and asks again. Rule 5 avoids that. `retry` on an
    approval or `waitEvent` step is ignored, and the compiler refuses it on a `workflow` step.
    In a stage, the history budget counts each attempt as it counts a visit.
    When kagent may have lost only the agent's last reply, the step first asks the agent, once
    and in the same session, to do the work that is left and send its reply. It does so
    without `retry` too, and the agent might repeat a side effect. Put a tool that must run only
    once behind a tool approval.
13. **Keep replies and messages small.** Step outputs stay in Temporal's history. A
13. **Keep replies and messages small.** Step outputs stay in Temporal's history. A
    rendered message, title, `data` or item list over 1.5 MiB, or just under 2 MiB with
    external storage, fails its step with `InputTooLarge`. An approval's title gets a third
    of that. Without external storage, a
    reply or request for input over 256 KiB fails it with `OutputTooLarge`. A
    `spec.output` over 1.5 MiB fails the run with `ResultTooLarge`, and a step that no
    longer fits in 45 MiB of history fails it with `RunTooLarge`, also under `onFailure:
    continue`. Ask for a summary, not a dump. Put large artifacts, such as diffs or logs,
    in storage and reply with a link. Don't copy one reply into a message more than once.
14. **Write durations as Go durations,** such as `90m`, `48h` or `144h`. There is no
    `d` unit.
15. **Edit a Workflow freely while runs are open.** Each run keeps the compiled revision
    it started with. A `workflow` step's run compiles its Workflow when that run starts, so an
    edit reaches later calls. Agents are not pinned, so an agent edit reaches the next session of
    an open run.
16. **Use `remind` to chase a task that may sit unanswered.** `remind: {every: 48h,
    agentRef: {name: notifier}}` on a policy starts that agent every 48 hours while the
    task is open, with where the task is, its age, the reminder's number, the assignees
    and the inbox link. One task starts at most 200 reminders. Escalation is the
    notifier's job, through its own tools, such as an org chart or kagent memory. A person
    the notifier contacts can respond only if the policy's `users` or `groups` lists them,
    so list everyone who may answer. Give the notifier tools that need no approval,
    because nothing answers a notifier that pauses.
    Direct mode refuses a notifier that binds a tool with `requireApproval`.
17. **Give a trigger a `concurrency` key when two runs about one thing must not
    overlap.** Without one, a push and a comment on the same pull request seconds apart
    start two runs, and both find no review posted yet. See
    [Runs about the same thing](#runs-about-the-same-thing).
18. **Share a `secretRef` or `credentialsRef` Secret with its source by name.** The
    server uses a Secret only when its `kworkflow.dev/event-sources` annotation lists
    the source, such as `kworkflow.dev/event-sources: orders`. Separate names with
    commas, spaces or new lines. Without it a `webhook` or `direct` source answers every
    delivery 503. A `nats` or `kafka` source doesn't start, and its `Ready` condition is
    `False` with reason `SecretNotShared`. Check it with `kubectl get eventsources`. A
    `webhook` or `direct` source has no such condition, so check the server's log, which
    names the annotation to add. Ask
    the Secret's owner to add the source to the annotation rather than pointing the
    source at another Secret. Under the chart's default policy, only someone who may `get`
    the Secret may create or change a source that names it.
19. **Use only agents whose MCP servers and models don't pass the caller's token
    through.** A `RemoteMCPServer` or `ModelConfig` with `tokenPassthrough: true` gets the
    bearer token of whoever calls the agent, and for a step that is the worker's token,
    which can call any agent. That covers the template's `modelConfig`, the subagents'
    servers and models, and the memory and summarizer models of the agent's `Harness`.
    The worker reads them all before each message it sends. When any of them sets
    `tokenPassthrough`, the step fails with `AgentForwardsToken` and the engine doesn't
    retry it. The agent gets no message, and a notifier like it gets no reminder. The
    check runs when the step does, so it catches a server or model changed after the
    workflow compiled. Direct mode refuses the workflow up front. The worker also waits,
    retrying, until kagent runs a revision of the agent's current spec and everything the
    spec names exists, because kagent runs its last successful revision, not its spec.
20. **Wait a moment after you apply a trigger before you send it a test event.** The
    gateway reads EventSources, triggers and Workflows from a watch cache, so a new
    EventSource or trigger, a `suspend` or a changed Workflow takes effect only once the
    cache has it. A new EventSource answers 404 until then. An event sent sooner can
    get `noMatch` or start a run of the old spec. If a test event gets
    `noMatch`, send it again. In direct mode, a trigger `applyWorkflow` wrote is the
    exception once the cache has it. The gateway then lists the triggers from the API
    server for each event, so an approval or a withdrawn one takes effect at once. A new
    trigger can still wait for the cache, even one `--auto-approve` wrote live, and so
    can a source added to a trigger. The gateway also keeps a source's Secret keys, and
    each Kubernetes token's answer, for 10 seconds. A changed key or RoleBinding takes
    effect up to 10 seconds later, so wait that long before you test it. A Kubernetes
    token the gateway hasn't checked in the last 10 seconds can get 503 while many new
    valid tokens arrive at once. Send the event again after the seconds its `Retry-After`
    header names.
21. **Describe every step and stage that people will see.** Set `description` to a short
    instruction, such as `Write the fix` or `Wait for the new commit`. A run's Slack
    thread shows it in place of the name, as a row of its checklist and in lines such as "I'm on to the next step:
    *Write the fix*." and "@alice said no to *Approve the plan*, so I've stopped." Without one, people
    read the bare name, such as "I'm waiting for *pushed*." With one, the thread doesn't add "Waiting
    for", so say in it that a `waitEvent` step waits, and for what. Use at most 38 characters on a step where an
    agent works, because Slack's status line cuts a longer one. The limit is one line of 80
    characters. Write plain text without Markdown. The compiler refuses a `${{ }}` expression,
    so put what differs between runs in `conversation.title`.
    Name no agent here, or in a `title`, `about`, `body`, `report` or `result`. The thread speaks as one
    teammate, so write `Review the fix` and not `Ask the reviewer agent`.
22. **Say what came out, and what a run leaves.** A step's output is private, so the thread shows
    only what you pick.
    - `report` on a stage or a top-level step is a template that says what came out of it, such as
      `report: ${{ steps.plan.output.data.summary }}`. It shows in a message when the step ends, often without the
      step's name, so write one or two sentences for people that make sense alone, such as "I opened
      pull request #7." with a link. It can be Markdown. One of over 500
      characters is cut to its first paragraphs or sentences, 350 characters at most. The message also says
      what comes next. A step without a report gets no message, because the checklist shows that it is done, and one that
      `conversation.checklist` leaves out gets no message for its report. Put the result
      first. Ask the agent for a short `summary` for people who don't know the code, with the details in another
      field, and report the summary. Write it for a poor reply too, such as
      changes asked for and none listed, or no summary. A report that reads a missing field is left
      out. One that reads `output.text` also has the replies to messages sent while the agent worked.
      After each of those replies, the thread shows the report on that reply alone, which is how the
      person who wrote sees an answer. It shows none for a blank reply, for a report that says the same
      of a blank reply, and for a step that `conversation.checklist` leaves out. When a message sends the
      run back to a stage, that visit's report is on the agent's first reply in it alone, so `output.replies`
      has one entry there. A blank reply, or an agent that fails, reads as an empty `output.text` and `output.data`.
      When the report on a reply to a message comes out empty or fails, the thread shows the prose
      in the reply. So a typo in a `report` shows the agent's words. To keep them out, set `conversation.checklist` and
      leave the step out of it. Without a checklist, every step counts as listed. A report with a constant default shows the default and not the answer, and without a
      `report` the person sees nothing. So give each agent step
      a `report` that also works for a reply in prose, such as
      `${{ steps.plan.output.data.?summary.orValue(steps.plan.output.text) }}`. A step inside a `parallel` or a `forEach` can't have one, so put it on the outer step.
    - Never report an approval's `output.reason`. The inbox keeps it private.
    - `conversation.result` ends the thread. `text` says what there is now and what the person can do
      next. `links` are up to five buttons, and one whose `url` comes out empty is left out, as in
      `${{ has(input.pr) ? 'https://github.com/acme/shop/pull/' + string(input.pr) : '' }}`. `quote` names
      a stage with a `report`. The last message leaves the quote out when the thread has shown that
      report already.
    - Write `text` for a run that failed or was cancelled too. It is evaluated for each of them. A stage the
      run never reached is `pending` with an empty `output`, and a failed agent's `output` is empty
      too. An agent stopped while it answered a message keeps its earlier replies. So read a field with `.?`, as in `steps.implement.output.?data.?sha.hasValue()`.
    - Put an agent's words in a `report` and `quote`, never in `text`, because only the quote names the step they
      came from. Build a `url` from the input or an event, never from an agent's reply.
    - Everyone in the channel and everyone who may read the run sees these texts, and Temporal stores
      them. Leave out secrets and private data. One that fails to evaluate is left out, and the run
      goes on.
23. **Give a plan that people approve a `document`.** Add `document: {name: Plan, text: ${{ steps.plan.output.data.?plan.orValue('') }}}`
    to the agent stage that makes it, and ask the agent for the plan in a JSON field. The run counts a version when
    `text` changes, even when only an indent or a line break does, and a `text` that is empty or fails keeps the last
    version. Spaces at the ends of lines don't count. A text of `output.text` makes a version for each answer in prose. Read what people approved as
    `steps.plan.document.text`, never from `output.data` or `output.text`, which can differ from it in whitespace and
    in the cut at 64 KiB, and which also hold answers. Leave out the `body` of the approval whose messages go to that
    stage, which is the approval after it in `conversation.messagesTo`. It then shows the text, or "There's no Plan yet."
    before the first version. With a `body`, "Plan, version 2" follows it. A message at the approval ends its task, the stage's agent answers,
    and the approval asks again: under the same task ID when it shows a document and its title, body and document are as they were, so a click on the
    old post still counts, and under a new one when any of them changed or it shows no document, so the old post can't be clicked. Keep an agent's
    reply, such as `output.text`, out of the title and body, or each answer is a new approval, and use a `title` with a plan's
    version or `output.data` only when a new one should replace the old. The web inbox shows the version beside the approval, with the earlier ones behind a click. Only a top-level agent step or stage has a
    document. Its name is one line of at most 40 characters that no other document has, and a Workflow has up to 8. A
    stage in `messagesTo` that has one needs a `report`. A document's `text` can read its own document as it was before this visit. A version
    keeps 64 KiB, and an expression can read the latest version, and the text of at most 20 versions and 1 MiB in all. Leave out secrets,
    because approvals show the text and Temporal stores it.
24. **Declare what a workflow takes in `spec.inputs`.** Then a misspelled `input.x`, and a phrase, trigger or call
    that leaves an input out, show up when you apply, not in a run:

    ```yaml
    inputs:
      - {name: repo, description: "The repository, as owner/name"}
      - {name: issue, type: number}
      - {name: labels, type: list, default: []}
    ```

    - `type` is `string`, the default, `number`, `boolean`, `list` or `object`. Nothing is converted, so map a
      number that arrives as text with `${{ int(event.data.issue) }}`. A trigger, call or phrase `input` without
      `${{ }}` is a string, so give a number there as `${{ 7 }}`. A phrase takes no expression, so use `<issue:number>`.
    - An input without a `default` is required. `null` counts as no value. Compare an optional input with its
      default, as in `size(input.labels) > 0`.
    - Declare every input once you declare one. An input that isn't there is refused, also from `POST /v1/runs`.
    - An event whose value has the wrong type starts no run of that trigger, and the gateway only logs it. So keep the
      type in the `filter` when a source sends both.
    - To add a required input to a workflow in use, declare it with a `default`, give it in every trigger and caller,
      and then remove the `default`.

## Schedules

A `schedule` source fires on a 5-field `cron`, in UTC unless `timeZone` names an IANA zone,
or once at `at`, an RFC 3339 time with an offset. Set exactly one of them. Two schedule
sources on one trigger can't share an `at`, or a `cron` and `timeZone`.
`overlap: skip`, the default, drops a tick while the previous run is still going. After a
Temporal outage, a tick fires at most one minute late. A tick later than that is skipped.

An `at` fires only if its schedule exists and the trigger isn't suspended at that time. An
`at` that has already passed when the controller creates the schedule never fires. The
trigger's `Fired` condition turns `True` once the run has started, or `False` with
reason `Missed` two minutes after `at` if it didn't. It is `Unknown` after an edit
whose schedule the controller couldn't check. The trigger and its schedule stay
until you delete the trigger.

The trigger's `filter` does not apply to ticks. The controller fixes the tick's event
when it reconciles the trigger, as
`{type: schedule.tick, source: <trigger>, data: {cron: <cron>}}`, or `data: {at: <at>}`
for a one-shot, with no `id` or `subject`. It evaluates the trigger's `input` against
that event at the same time, so an `input` that reads `event.id`, `event.subject` or any other missing field marks the
trigger `Scheduled=False` and pauses its schedules. A trigger that mixes a schedule with
an event source must use inputs that both kinds of event have. A step that needs the fire
time reads `run.scheduledTime`, such as
`${{ string(run.scheduledTime - duration('30m')) }}` for the start of a 30-minute window.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: morning-digest
  namespace: team-a
spec:
  steps:
    - name: digest
      timeout: 30m
      agent:
        agentRef:
          name: cluster-reporter
        message: Summarize what changed in the cluster since yesterday's report, in at most ten lines.
  output:
    digest: ${{ steps.digest.output.text }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: morning-digest
  namespace: team-a
spec:
  workflowRef:
    name: morning-digest
  sources:
    - schedule:
        cron: "0 7 * * 1-5"
        timeZone: Europe/London
```

The digest step has no `policy`, so the `cluster-reporter` agent must not ask questions
or call tools that need approval.

This one-shot runs once, the day after a release, and reads its window from its fire time:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: release-follow-up
  namespace: team-a
spec:
  steps:
    - name: alerts
      timeout: 30m
      agent:
        agentRef:
          name: cluster-reporter
        message: >-
          List the alerts that fired between ${{ string(run.scheduledTime - duration('24h')) }}
          and ${{ string(run.scheduledTime) }}, and say which of them the release could have caused.
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: release-follow-up
  namespace: team-a
spec:
  workflowRef:
    name: release-follow-up
  sources:
    - schedule:
        at: "2026-11-19T15:00:00-08:00"
```

## Runs about the same thing

`concurrency` on a trigger names a key, a template over `event`. Events with equal keys
share one lane, and a lane runs one run at a time. These two triggers key on the pull
request. The first reviews each push, the second answers a comment that asks for another
look. They share `group: pr`, and their keys render the same string for one pull request.
A push and a comment seconds apart then produce one run after the other, and the second
sees what the first posted:

```yaml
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
  filter: event.type == 'pull_request.opened' || event.type == 'pull_request.synchronize'
  input:
    pr: ${{ event.data.number }}
    repo: ${{ event.data.repository.full_name }}
  concurrency:
    key: ${{ event.data.repository.full_name + '#' + string(event.data.number) }}
    group: pr
    policy: queue
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-reply
  namespace: team-a
spec:
  workflowRef:
    name: pr-reply
  sources:
    - eventSourceRef:
        name: github
  filter: event.type == 'issue_comment.created' && has(event.data.issue.pull_request)
  input:
    pr: ${{ event.data.issue.number }}
    repo: ${{ event.data.repository.full_name }}
  concurrency:
    key: ${{ event.data.repository.full_name + '#' + string(event.data.issue.number) }}
    group: pr
    policy: queue
```

Triggers that share a group must render identical key strings for one object. A comment
payload carries the pull request number under `event.data.issue.number`, where a pull
request payload has `event.data.number`, so the two keys read different fields and render
the same `owner/repo#7`. The triggers must also have the same `kworkflow.dev/authored-by` label, or none.
A trigger you add with the authoring tools shares lanes only with your own triggers and workflows,
whatever `group` it names, so it can't take turns with a person's trigger. A key that also added the sender's login would put each sender's
events in a lane of their own.

Runs that people and agents start have no event, so `concurrency` on a trigger doesn't cover
them. Set `allowedStarters.concurrencyKey` on the workflow, such as
`${{ input.repo + '#' + string(input.issue) }}`. A second start with the same key then gets the
run that is open. A trigger shares these keys only when its `group` is the workflow's name, which
is the default when the two have the same name, and its `key` renders the same string. Nothing
checks that. Use `skip` or `queue` there, because an event with `replace` cancels a run that a
person asked for.

Build a key only from fields the sender can't choose for someone else, such as the
repository and number a signed GitHub webhook carries. A field a sender fills in freely,
such as a comment body, a `genericHMAC` payload field or the `subject` of an
unauthenticated `direct` event, lets that sender pick another object's key, and so skip or
cancel that object's runs.

`policy` says what an event does while a run with its key is running:

- `queue`, the default, starts the event's run when that run ends. The lane keeps one
  waiting event per key, the newest. An older waiting event is dropped, so three pushes
  during one review produce one more review, of the last push.
- `skip` drops the event.
- `replace` cancels the running run and starts the event's run once the cancelled one
  has closed. It suits a reviewer where only the newest commit matters.

Policies mix per event. The newest event's policy decides, so a `replace` event cancels a
run that a `queue` trigger started, and a `queue` event after it waits for that cancel.

`group` is the key space. It defaults to the trigger's name. A name that is not a DNS
label, because it has a dot or is over 63 characters, gets a derived group instead: the
name's label characters cut to 54, a hyphen and 8 hex digits of the name's hash, such as
`pr-review-86a8a738` for `pr.review`. Name the group when triggers must share it. Two triggers in one namespace
that name the same group share lanes, so the `pr-review` and `pr-reply` triggers above take
turns on one pull request. One event that matches both triggers sends two runs to one lane,
and the second queues or skips behind the first. Each run carries the whole event to its
lane, so the server answers 503 to an event whose runs would send one lane more than
2 MiB, such as two triggers on one group and key with a 1 MiB event. Every retry fails the
same way, so don't put many triggers on one group and key of a source with large events.
Many large events that reach one key at once can still overfill the lane's history.
Temporal then ends the lane, which loses its queued run, and the key's next run can overlap
the running one.

A key with no `${{ }}` is one lane for every event of the trigger. A key that differs for
every event, such as a comment ID, makes a lane for every event, and each lane stays open
for a day. A key whose expression fails or returns an empty value, or one longer than 1
KiB, starts no run, and the server logs `trigger skipped` at ERROR, the way a failed
`input` does. The run IDs don't change, so a redelivered event still starts no second run.
The webhook response lists a keyed run under `targets` once the event has reached its lane.
The run does not exist in Temporal until the lane starts it, and the lane may skip or
supersede it. A start Temporal refuses or leaves unanswered for five minutes holds the key
until the lane's next check, 30 seconds later or, during an outage, 15 minutes after
Temporal answers again. A check that finds no run starts the event again, for up to a day
after the lane first tried to start it. After that the lane abandons the event and logs it
at ERROR.
`concurrency` is not allowed on a trigger with a `schedule` source, which has `overlap`
instead.

## Waiting for an event

A `waitEvent` step pauses the run until an event with the right correlation key arrives.
The `EventSource` names its keys in `spec.correlation.keys`, each a template over the
event. The step names one key and the value to wait for, and an optional `filter` picks
the event that ends the step. This pull request review waits for GitHub Actions to pass
on the reviewed commit:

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
  correlation:
    keys:
      # A pull_request event has no check_suite, so the expression fails and the event has no key.
      commit: ${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: pr-review-ci
  namespace: team-a
spec:
  humanPolicies:
    reviewers:
      users: [alice, bob]
      separationOfDuties: excludeInitiator
      deadline: 48h
  steps:
    - name: approve
      approval:
        policy: reviewers
        title: Merge PR ${{ input.pr }}?
    - name: ci
      timeout: 2h
      waitEvent:
        sourceRef:
          name: github
        correlation:
          key: commit
          value: ${{ input.repo + '@' + input.headSha }}
        filter: >-
          event.type == 'check_suite.completed' &&
          event.data.check_suite.app.slug == 'github-actions' &&
          event.data.check_suite.conclusion == 'success'
        onTimeout: fail
  output:
    ciRun: ${{ steps.ci.output.event.data.check_suite.id }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-review-ci
  namespace: team-a
spec:
  workflowRef:
    name: pr-review-ci
  sources:
    - eventSourceRef:
        name: github
  # A push to the pull request starts a fresh review of the new head commit.
  filter: event.type == 'pull_request.opened' || event.type == 'pull_request.synchronize'
  input:
    pr: ${{ event.data.number }}
    repo: ${{ event.data.repository.full_name }}
    headSha: ${{ event.data.pull_request.head.sha }}
```

- **Wait for facts that stay true.** A wait accepts a matching event that arrived up to
  `retention` (at most 24 hours) before the run reached the step, or before the run
  started. "CI passed on this commit" is a good wait. For a condition that can change,
  such as a full disk, check the state in an agent step instead.
- **Build `correlation.value` from `input`.** Inside a `waitEvent` step, `event` is the
  incoming event, so the value cannot read it. In the trigger, map what the wait needs
  from the starting event into `input`, as `repo` and `headSha` above. A value that reads
  only `input` and `run` subscribes when the run starts, so the run keeps every matching
  event from then on, however long the earlier steps take. A value that reads `steps`
  subscribes when the step starts. The step then misses an event that arrived more than
  `retention` before that, and waits until its timeout.
- **Set `timeout`.** The wait counts from when the step starts. On timeout the step fails
  with `StepTimedOut`. With `onTimeout: continue` it ends as `timed_out` with an empty
  `output.events`, and later steps test `steps.ci.status == 'timed_out'`.
- **Don't build a key from a number past 9007199254740991 (2^53 - 1).** Event data rounds
  it, as JavaScript does. Two such IDs can share a key, and then an event for one can end a
  wait for the other. When the sender also gives the ID as text, use that field.
- **Make the key unique to the thing waited on.** Every run waiting on the same key value
  receives the same events. A run never matches the event that started it. Use a
  high-cardinality key, such as a commit SHA or a ticket ID, never a repository name. A
  mailbox buffers at most 100 events and 1 MB of event JSON and drops the event that
  expires soonest first, so a key that many events share loses the event before the run
  subscribes. A list-valued key gives each event at most 10 values, and the gateway drops
  the rest.
- **Read `output.events` when more than one event can come.** The step returns all matching events that
  had arrived, and a later visit of a stage doesn't get them again. So a stage that a run comes back to
  must read the whole list: `events.map(...)` for an agent's `data`, and
  `events.exists(e, e.type == 'pull_request.closed')` to end the loop. `output.event` is enough for
  a wait on one fact, such as CI on one commit. One visit returns at most 200 events and a
  share of 768 KiB, and the rest comes at the next visit. In `steps` there is none.
- **Set `collectFor` when events come in bursts.** GitHub sends a review and each of its line comments as
  separate events. Without `collectFor`, a run that already waits takes the first alone and spends a round of the
  agent on it. With `collectFor: 30s`, the wait returns all that came within 30 seconds of the first match. The
  most is `10m`.
- **Say what people can do with `asks` when the wait is for them.** `asks: "Review pull request #${{ input.pr }}, or
  merge it"` shows in the thread as "Your turn: *Review pull request #7, or merge it*." in place of the description. It is a
  template over what `correlation.value` reads, shows up to 120 characters of plain text, and needs a top-level step or a
  stage. Write no "please", no link and no full stop. Leave it out when the run waits for a machine, such as CI. The thread says it
  again each time that the run comes back to the wait.
- **Say what the run waits for with `now` when a machine comes first.** While `now` has a text, the thread shows it in
  place of the description and of `asks`, so give it an empty text once people can act. `now` and `asks` can read
  `arrived`, every event that came for the wait's key value, oldest first, also those that the `filter` refused and
  those that an earlier visit returned. The run evaluates such a text again when events come.
  `now: "${{ arrived.exists(e, e.type == 'workflow_run.completed' && e.data.workflow_run.conclusion == 'success') ? '' : 'Waiting for a green CI' }}"`
  shows "Waiting for a green CI" until CI passes, and then the wait's `asks`. Write a text that stays true when the
  event never comes. Count only the newest commit, of each GitHub workflow run only the last `run_attempt`, and no
  run that a later one of the same workflow and trigger replaced, as
  [`pull-request-feedback`](https://github.com/kworkflow-dev/kworkflow/tree/main/examples/pull-request-feedback) does.
  Take only the fields that the text needs, with `arrived.map(e, <test>, <field>)`, because a list of whole events
  costs with their size. While `now` fails to evaluate, the thread shows the description and no `asks`.
  The text decides nothing. The `filter` can't read `arrived`, and people can act whatever the text says.
- **Add `show` when people should see the events in the run's chat thread.** It shows them within seconds, also while
  an agent works, and says which ones an agent looks into and which the wait doesn't pass on. Show also what sends the run
  back without a person, such as a failed CI run, with an `author` that comes out empty and the run's address as `link`. Otherwise the
  thread says only that the run went back. No agent gets a shown event, so `show` replaces neither
  `filter` nor `data`. Leave out bots and the agent's own account in `show.filter`. Give `link` the address of the comment and
  not of the pull request, because a later event with the same link replaces the text, as an edit does. Give `group` the
  review's ID, so that a review and the comments that follow it within a minute make one post. The thread adds them to one message while nothing of the thread or of a person came below it. GitHub sends `null` for the body of a review
  without words, and an ID as a number: `string(int(event.data.review.id))`. `show` does nothing without
  the Slack bridge, or with `place: none`. `examples/pull-request-feedback` has a whole one.
- **Give two waits on one key filters that tell their events apart.** Only visits of one
  stage never take the same event twice. Every wait on a key value can test every buffered
  event, including one another wait in the run already matched. That holds for sequential
  waits, parallel branches and forEach items. For sequential waits, add
  `(!has(steps.<earlier>.output.event) || event.id != steps.<earlier>.output.event.id)` to
  the later wait's filter. The `has()` test covers an earlier wait that timed out or was
  skipped, whose output has no `event`. Without it the filter fails on every event. Parallel
  branches can't read each other's steps, and the items of one forEach step share a filter,
  so there give the waits filters that no one event passes, such as a test on `item` or
  `index`, or wait on different keys or key values.

## Running steps at once

A `parallel` step runs 2 to 50 branches at the same time, and the steps inside a branch run
in order. A `forEach` step runs its steps once per element of the list `items` returns,
with the element as `item` and its position as `index`. At most `concurrency` items run at
once, 5 unless set and 50 at most. A list of more than 200 elements fails the step with
`TooManyItems`. The steps inside either are `agent`, `approval`, `waitEvent` or `workflow`
steps, so a `parallel` or `forEach` cannot hold another.

This release review checks each pull request, asks for approval of the risky ones, and then
writes notes from every result:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: release-review
  namespace: team-a
spec:
  humanPolicies:
    reviewers:
      users: [alice, bob]
      deadline: 48h
  steps:
    - name: checks
      parallel:
        branches:
          - steps:
              - name: changelog
                agent:
                  agentRef:
                    name: docs-reviewer
                  message: Check that the changelog for release ${{ input.version }} lists every pull request.
          - steps:
              - name: licenses
                agent:
                  agentRef:
                    name: license-checker
                  message: List the new dependencies in release ${{ input.version }} and their licenses.
    - name: reviews
      timeout: 72h
      forEach:
        items: ${{ input.prs }}
        concurrency: 5
        onFailure: continue
        steps:
          - name: analyze
            agent:
              agentRef:
                name: reviewer
              message: >-
                Review pull request ${{ item.number }}. Reply with only a JSON object with the
                keys "risk" (low or high) and "summary".
              data:
                title: ${{ item.title }}
              policy: reviewers
          - name: approve
            if: has(steps.analyze.output.data.risk) && steps.analyze.output.data.risk == 'high'
            approval:
              policy: reviewers
              title: Ship high-risk pull request ${{ item.number }} in ${{ input.version }}?
    - name: notes
      agent:
        agentRef:
          name: writer
        message: Write release notes for ${{ input.version }} from the reviews in the JSON data below.
        data:
          reviews: ${{ steps.reviews.output.items }}
          licenses: ${{ steps.licenses.output.text }}
  output:
    notReady: ${{ steps.reviews.output.items.filter(i, i.status != 'succeeded').map(i, i.item.number) }}
```

- **Read a `parallel`'s inner steps by name.** After a `parallel`, `steps.licenses` is in
  scope as if it were a top-level step. A skipped `parallel` records each inner step as
  `skipped`. The `parallel` step's own output is `{}`.
- **Read a `forEach` through its `items`.** After a `forEach`, its inner step names are
  not in scope, because each ran once per item. `steps.<forEach>.output.items` is a list in
  `items` order, whatever order the items finished in. Each element is
  `{item, index, status, steps}`. `status` is `succeeded` or `failed`, or, when the
  `forEach` timed out, `timed_out` for an item it cut off and `skipped` for one that never
  started. Test for `succeeded`, because a test for `failed` misses those two.
  `steps.<name>` holds each inner step's `status` and `output` for that item.
- **Choose `onFailure`.** The default, `fail`, cancels every running branch or item,
  starts no queued item, and fails the step with the first failure. `continue` lets the
  others finish and the step succeed. A failed step reads `failed`, or `rejected` or
  `timed_out` when that is why it failed. A step cancelled from outside the run reads
  `canceled`, and a step that never ran reads `skipped`.
  Put `retry` on the agent steps inside. It is not allowed on a `parallel` or `forEach`.
- **Name the item in every approval inside a `forEach`.** The compiler rejects an
  approval whose title and body read none of `item`, `index` or an earlier step of the same item, because
  every item's approval would look the same. The inbox shows the item's index on each task
  from a `forEach`.
- **A `waitEvent` inside a `forEach` waits for its own item.** A `correlation.value` that
  reads no earlier step of the item, such as `${{ item.repo + '@' + item.headSha }}`,
  subscribes for every item when the `forEach` starts. The run then keeps an event for an
  item still queued behind `concurrency`. A value that reads an earlier step of the item
  subscribes when the item reaches the wait. Two items that wait on one key value both
  receive its events.
- **Set `timeout` on the `forEach` or `parallel`.** It bounds the whole fan-out, human
  waits included. When it expires, the step cancels everything inside. With `onFailure: fail`, the
  step fails with `StepTimedOut`. With `continue`, the step reads `timed_out` and the run goes
  on. Finished steps keep their results, the running ones read `timed_out`, and those that
  never ran read `skipped`. So a later step may see a `parallel`'s inner step with output `{}`.
  Test its status first.
- **Check before you repeat an item that reads `timed_out`.** Its agent may have finished just
  before the timeout, or done part of the work. A step or run that tries it again first looks
  for what is already there, such as an open pull request on the item's branch.
- **Keep replies short in a large `forEach`.** Every item's outputs stay in the run's
  history. Without external storage, 200 replies of 200 KB fit, and a step that no
  longer fits in 45 MiB of history fails the run with `RunTooLarge`.

## Calling another workflow

A `workflow` step runs another workflow in the same namespace, waits for it and reads its
`output`. Use it when each item needs a loop, an approval history or a conversation of its own,
which a `forEach` body can't have, or when two workflows share a sequence. This one releases a
list of services, one run each:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: release-all
  namespace: team-a
spec:
  humanPolicies:
    releasers:
      groups: [release-managers]
  allowedStarters:
    policies: [releasers]
  steps:
    - name: services
      timeout: 60h
      forEach:
        items: ${{ input.services }}
        concurrency: 5
        onFailure: continue
        steps:
          - name: release
            timeout: 50h
            workflow:
              workflowRef:
                name: release-one
              input:
                service: ${{ item }}
              onFailure: continue
  output:
    failed: ${{ steps.services.output.items.filter(i, i.steps.release.status != 'succeeded').map(i, i.item) }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: release-one
  namespace: team-a
spec:
  humanPolicies:
    releasers:
      groups: [release-managers]
      separationOfDuties: excludeInitiator
  allowedStarters:
    workflows: [release-all]
  steps:
    - name: approve
      timeout: 48h
      approval:
        policy: releasers
        title: Release ${{ input.service }}?
  output:
    approver: ${{ steps.approve.output.responder }}
```

- **List the caller on the called workflow.** `allowedStarters.workflows` names the workflows
  that may call it. Without it the call fails at run time with `CallRefused`, and no other
  field stands in for it. Listing a caller trusts everyone who can edit, start or steer that
  caller.
- **Check `CallsBlocked` after you apply both.** The caller's `Compiled` is `True` even when the
  workflow it calls is missing, doesn't list it or declares other `inputs`. `kubectl describe workflow <name>` then shows
  the condition `CallsBlocked`, and its message names the step. A call to a missing workflow
  fails after an hour, or at the step's `timeout` when that is shorter.
- **Never call from a workflow you apply with the authoring tools.** The compiler and the
  admission policy refuse the step in a workflow an agent wrote, and no workflow can call one.
  Hand such workflows to a person to apply.
- **Read the result by status.** `steps.<name>.output.result` holds the called workflow's
  `output`. It is there only when the status is `succeeded` and `output.resultDropped` is
  false, so test `has(steps.<name>.output.result)` when either can happen. `output.run` is the
  called run's ID, or `''` when none started, and `output.failure.type` says why a call failed.
  `RunTooLarge` means the run has no room for more steps or calls, so start a new run for the rest.
  Don't leave out `result`. A called workflow's `pr` is `steps.call.output.result.pr`.
  `steps.call.output.pr` compiles, and fails the run when it is read.
- **Choose `onFailure` deliberately.** The default, `fail`, fails the step when the called run
  fails, times out, is cancelled or is refused. `continue` makes each of these a result. In a
  `forEach`, set `continue` on the `forEach` and on the step.
- **Set `timeout` on both levels.** The step's `timeout` bounds the called run and defaults to
  six days. Give an outer step at least two hours more than the step it waits for.
- **Return little.** The outputs of a `forEach`'s calls share 1 MiB, about 5 KiB each for 200
  calls. A larger one is dropped, and the step still succeeds. Return links and a status.
- **Name the item in titles.** A called run's tasks show the called workflow's name, so put the
  service or repository in each approval's `title`.
- **Mind who approves.** The called run keeps the caller's `run.initiator`, so `excludeInitiator`
  excludes the person who started the first run. A called workflow with `excludeInitiator`
  refuses a call from a run that names no verified person, such as a schedule's or an agent's.
- **Don't nest deeply.** A run may have three runs above it, and a workflow can't run below
  itself. To repeat work, loop a stage that calls.
- **To repeat a wave, call a workflow that holds the `forEach`.** A `forEach` stage can't loop,
  because of the history budget. A `workflow` stage costs 40 events a visit.
  [`examples/refactor`](../../examples/refactor/) loops over waves this way.

## Loops

To go back to an earlier step, write `start` and `stages` instead of `steps`. A stage is a
step without `name`, plus `next`, a list of transitions. After the stage, the run takes the
first transition whose `when` is true, and the last transition leaves `when` out. `to: end`
ends the run. Each stage keeps only its latest result, and a stage that hasn't run reads as
`pending`. `steps.<stage>.visits` counts the stage's visits, without those that a message caused. In
the stage's own expressions it includes the current visit. A step's result has `status` and `output`, and only a stage
also has `visits`; the compiler rejects any other field of the result read as
`steps.<name>.<field>`. This review loop, from `examples/review-loop`, sends the coder's
commit back after a failed CI run, a review that asks for changes or a rejection:

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: review-loop
  namespace: team-a
spec:
  humanPolicies:
    maintainers:
      users: [alice, bob]
  conversation:
    title: 'issue #${{ input.issue }}: ${{ input.title }}'
    checklist: [implement, ci, review, approve]
    result:
      text: >-
        ${{ steps.approve.status == 'succeeded' ? 'The fix is approved. Merge its pull request to finish.' :
        'The work so far is on its branch. Label the issue again for a new try.' }}
      links:
        - text: View the branch
          url: https://github.com/${{ input.repo }}/tree/kw/issue-${{ input.issue }}
      quote: review
    # A message goes to the one of these that worked last.
    messagesTo: [implement, review]
  start: implement
  stages:
    implement:
      description: Write the fix
      # The sixth visit does no work and only routes the run to stuck.
      if: steps.implement.visits <= 5
      timeout: 2h
      agent:
        agentRef:
          name: coder
        message: >-
          Fix issue ${{ input.issue }} in ${{ input.repo }}. Push your work to the branch
          kw/issue-${{ input.issue }} and open or update its pull request. If the data
          below has feedback, address it first. Reply with JSON: {"sha": "<the full
          40-character SHA of your latest commit>"}. When the data has messages, follow them.
        # Only the stage that sent the run back here has news, so the feedback comes from
        # the first of ci, review and approve that failed in the last round.
        data:
          title: ${{ input.title }}
          feedback: >-
            ${{ steps.ci.status in ['pending', 'replied'] || steps.stuck.status == 'replied' ? '' :
            steps.ci.output.event.data.workflow_run.conclusion in ['failure', 'timed_out'] ?
            'CI run ' + steps.ci.output.event.data.workflow_run.html_url + ' concluded ' +
            steps.ci.output.event.data.workflow_run.conclusion + ' on ' + steps.implement.output.data.sha + '.' :
            steps.review.output.data.?verdict.orValue('') == 'changes' ? steps.review.output.text :
            steps.approve.status == 'rejected' ? 'A maintainer rejected the change: ' + steps.approve.output.reason : '' }}
        continueFrom: implement
      maxVisits: 6
      next:
        - when: steps.implement.visits > 5 || steps.stuck.status == 'replied'
          to: stuck
        - to: ci
    ci:
      description: Wait for the CI run
      timeout: 2h
      waitEvent:
        sourceRef:
          name: github
        correlation:
          key: workflowRun
          value: ${{ input.repo + '@' + steps.implement.output.data.sha }}
        # GitHub Actions sends one workflow_run event for each workflow file, so wait for
        # the one that checks the branch. Replace YOUR-CI-WORKFLOW with its name.
        filter: >-
          event.type == 'workflow_run.completed' &&
          event.data.workflow_run.name == 'YOUR-CI-WORKFLOW'
      # The coder can fix a failure or a timeout. A person has to look at any other conclusion.
      next:
        - when: steps.ci.output.event.data.workflow_run.conclusion in ['success', 'skipped', 'neutral']
          to: review
        - when: steps.ci.output.event.data.workflow_run.conclusion in ['failure', 'timed_out']
          to: implement
        - to: stuck
    review:
      description: Review the fix
      agent:
        agentRef:
          name: reviewer
        message: >-
          Review commit ${{ steps.implement.output.data.sha }} in ${{ input.repo }}, a fix
          for issue ${{ input.issue }}. Reply with JSON: {"verdict": "approve", "findings":
          []} when the change is ready to merge, or {"verdict": "changes", "findings":
          ["<what to change, in a full sentence>"]}. When the data has messages, a maintainer is discussing the
          change with you. Add "answer" to the JSON, a string under 2,000 characters that
          answers them all. When they ask for a change, use the verdict changes.
        continueFrom: review
      report: >-
        ${{ steps.review.output.data.findings.size() > 0 ?
        steps.review.output.data.findings.join(' ') :
        steps.review.output.data.verdict == 'approve' ? 'Nothing to change.' :
        "The reviewer asked for changes and didn't say which." }}
      next:
        - when: has(steps.review.output.data.verdict) && steps.review.output.data.verdict == 'changes'
          to: implement
        - when: steps.review.output.replies.last().?data.?verdict.orValue('') == 'approve'
          to: approve
        # A maintainer's message closed the approval, and the reviewer only answered it. The title shows the answer.
        - when: steps.approve.status == 'replied'
          to: approve
        # One more try for each round, because "You're welcome!" is no verdict either.
        - when: steps.review.visits < 2 * steps.implement.visits
          to: review
        - to: stuck
    approve:
      description: Approve the merge
      approval:
        policy: maintainers
        title: Merge the fix for issue ${{ input.issue }} at ${{ steps.implement.output.data.sha }}?
        # The reviewer's answer, when a maintainer's message sent the run back to it.
        body: >-
          ${{ cel.bind(last, steps.review.output.replies.last().value(), last.data == {} ? last.text :
          last.data.?answer.optMap(a, type(a) == string ? a : '').orValue('')) }}
        onReject: continue
      next:
        - when: steps.approve.output.approved
          to: end
        - to: implement
    stuck:
      description: Decide whether to take the issue over
      approval:
        policy: maintainers
        title: >-
          Issue ${{ input.issue }} ${{ steps.implement.visits > 5 ? "isn't ready after 5 rounds" :
          !(steps.ci.output.event.data.workflow_run.conclusion in ['success', 'skipped', 'neutral']) ?
          (steps.ci.output.event.data.workflow_run.conclusion == null ? 'has a CI run with no conclusion' :
          'has a CI run that concluded ' + steps.ci.output.event.data.workflow_run.conclusion) :
          "has a review reply that couldn't be read" }}. Take it over?
      next:
        - to: end
  output:
    sha: ${{ steps.ci.output.event.data.workflow_run.head_sha }}
    approved: ${{ steps.approve.status == 'succeeded' && steps.approve.output.approved }}
```

- **Cap the loop on a stage every cycle passes through.** A transition into a stage that
  has run `maxVisits` times, 10 unless set, fails the run. Put a transition on `visits`
  first, on a stage every loop passes through. Here a failed check returns from `ci` to
  `implement` without passing `review`, so the cap is on `implement`. `maxVisits: 6` never
  fails the run, because the guard sends the run to `stuck` on the sixth visit.
- **Skip the work on the capping visit.** `if: steps.implement.visits <= 5` skips the sixth
  visit, and the skipped visit still takes its `next` to `stuck`. So the coder pushes no
  commit that CI and the reviewer never see. A skipped visit's `output` is empty, so read
  the last checked commit from `steps.ci`, as `output.sha` does.
- **Wait for the named CI workflow.** GitHub Actions creates a check suite for each
  workflow run, so a wait on the first `check_suite` event can take a lint workflow's
  result. Wait for `workflow_run.completed` with the CI workflow's `name`, correlated on
  `workflow_run.head_sha`. GitHub also sends `requested` and `in_progress` for the commit,
  with a null conclusion, so keep the `event.type` test.
- **Give each CI conclusion a transition.** `success`, `skipped` and `neutral` go to
  `review`. `failure` and `timed_out` go back to `implement`, whose feedback names the run.
  `cancelled`, `action_required`, `stale`, `startup_failure`, a null conclusion and any
  conclusion GitHub adds later go to `stuck`, whose title names the conclusion. A `ci`
  visit that reaches its `timeout` fails the run with `StepTimedOut`.
- **Run the CI workflow once per commit.** `output.event` is the oldest matching event. If the
  workflow runs on both `push` and `pull_request`, or someone re-runs a failed run, a
  failure that finished first sends the run back to `implement` even when a later run
  passes. A filter on `run_attempt` or `event` doesn't fix it.
- **Collect all feedback on a pull request in one wait.** Give reviews, comments, CI runs and the
  merge one correlation key, the pull request's number, and send the run from the `waitEvent`
  stage to the coder and back. What comes while the coder works is there at the next visit. Keep
  the coder's own account out of the filter, and give both stages enough `maxVisits`. In a public repository,
  let the key's expression give `[]` for strangers' comments, because each event with the key is a signal
  to the run and Temporal takes 10,000. When you find the pull request by its branch's name, test that
  `event.data.pull_request.head.repo.full_name == event.data.repository.full_name`, because anyone can use the name in a fork.
  `examples/pull-request-feedback` in the repository is a whole one.
- **Ask the reviewer for an explicit verdict.** Branch on `verdict == 'changes'` and
  `verdict == 'approve'`, and send any other reply to `stuck`, so a reply in the wrong
  shape never reaches the merge approval.
- **Continue the conversation with `continueFrom`.** `continueFrom: implement` makes each
  later visit of `implement` a new turn in the session of its last visit, so the coder
  sees its earlier work. Set `continueFrom` on a stage's own agent step, to a stage with a
  path to it and the same `agentRef`. When the stage named has no successful visit yet,
  the step opens a new session. A skipped visit keeps the session for the next one. A
  retry opens a new session, and later visits continue that one.
  `steps.<stage>.output.continued` is true when the visit continued and false when it
  opened a new session. When kagent no longer has the session, the step opens a new one,
  or with `onMissing: fail` it fails with `ConversationLost`. kagent also reports a
  session another identity opened as gone, so a worker that changes the identity it calls
  kagent as starts each loop's conversation over. This was checked against kagent v1.1.0.
- **Send a rejection back with `onReject: continue`.** Without it, a rejection fails the
  run. Branch on `steps.approve.output.approved`, and pass `output.reason` to the agent in
  `data`.
- **Let an agent ask another agent before a person with `askFirst`.** Set it on an agent step that has a
  `policy`, with the `step` whose agent is likely to know: the planner for a coder, or `review` for a
  coder in a review loop. A person gets the question when that step hasn't succeeded yet, or when its
  agent gives no answer in time. An attempt asks at most three times. The answer
  begins with `The step "..." answered this, not a person:`, so don't tell the agent to match
  a choice exactly. Leave `askFirst` off a step whose questions stand for a person's decision, and use an
  `approval` step for those. Tool approvals always go to people. Name an agent whose tools
  only read, because the question can quote untrusted text.
- **Say who gets people's messages with `conversation.messagesTo`.** Without it, the next agent
  step to start takes them, whoever it is, and an approval or a wait leaves them waiting. With
  `messagesTo: [plan, implement]` only those agent stages take messages, and the one that started
  last gets each message. An open approval or `waitEvent` stage ends at once for it. Any other
  stage finishes first, and the agent gets the message before the next stage starts or the run
  ends. List the agents that can act on feedback, such as the planner and the coder, and not the
  reviewers. It needs `stages`. To make it work:
  - Make the approval's `title` one short question, and show the agent's answer and a summary of the work in its
    `body`, because the approver sees nothing else. Keep it short by asking for JSON such as
    `{"summary": ..., "plan": ..., "answer": ...}`, with `summary` in at most two short sentences for
    people and the whole `plan` for the next agent, both only when they change. Link to the whole plan when it
    has a page, with an address built from `input` and not from the reply, and before any text that can be long. Show the `answer` of the last of `output.replies` and then the summary, and fall back to the
    plan, then to a reply in prose, and last to a sentence of your own, never to raw JSON, as
    [docs/stages.md](../../docs/stages.md#send-messages-to-one-agent) does. A reply to a
    message changes only the `data` keys it sends with a value, so the plan stays. `output.text` has the plan
    and then every reply, so a body with it grows with each message, and a changed plan comes below the old
    one. For a planner that writes the whole plan as text each time, use
    `${{ steps.plan.output.replies.filter(r, r.text != '').last().value().text }}`.
    Slack shows at most 700 characters of a body over 1,000, and no buttons for a title over 3,000. An answer only in prose, or in
    broken JSON, leaves the keys as they were, so give the agent that does the approved work
    `output.replies` in its `data` too, and say that a later reply counts over the plan.
  - Give the agent stage `continueFrom` its own name, so it remembers the conversation.
  - Say in the agent's `message` what to do with the data's messages.
  - Test `steps.<stage>.status == 'replied'` before you read that stage's output. A message ended the
    stage or kept it from starting, so `steps.ci.output.event` isn't there. The status lasts only for
    the agent's visit that the message caused, `next` included. After that, the stage has the result
    again that it had before.
  - To go past CI and the review when the agent only answered a question, ask the coder and the reviewer
    for the `sha` in each reply. Put `{when: "steps.approve.status == 'replied' &&
    steps.implement.output.replies.last().?data.?sha.orValue('') ==
    steps.review.output.data.?sha.orValue('no review')", to: approve}` first in the agent's `next`.
    When a `waitEvent` stage comes before the review, add the same for `steps.review` with the commit of
    the event, to `review`. Otherwise the wait asks again for an event that it already took, and times
    out. Read the last reply and not `output.data`, which keeps the old `sha` when the agent answers in
    prose.
  - Don't raise `maxVisits` for questions. After a message, one visit to each stage on the way back is
    free, and `steps.<stage>.visits` doesn't count it. Only a stage's first visit in the run always counts. So don't use `visits` to tell whether an agent has
    worked before, or as a unique number. Use the status or the output.
  - Don't count on the agent stage's `if` to keep a message out. The visit that a message causes runs anyway.

  A message sends the run back at most once. When the agent failed or gave no answer, the message waits
  for the next listed stage to start, and the run goes on with the agent's earlier result. Its
  `replies.last()` is then empty, because the agent may have pushed before it failed. Once the run's
  history is half full, at 25,600 events or 25 MiB, messages no longer send it back. Each new approval has
  the policy's whole `deadline`.

  A closed approval has status `replied`, with `output.approved` false and the sender in
  `output.responder`. A message is never a decision, even one that says "approved".
- **Take feedback from the stage that sent the run back.** Older rounds' results stay, so
  after a rejection and then a review that asks for changes, `steps.approve` still holds
  the rejection. Test the stages in the order the loop runs them, as `feedback` does above.
- **Ask for a new commit on each visit before a wait.** A wait never takes an event that an
  earlier visit of it took, so a revisited `ci` on the same commit waits until its timeout.
- **Keep replies short.** Without external storage, the history holds every visit's outputs,
  and a step that no longer fits in 45 MiB of it fails the run with `RunTooLarge`. Copying a
  reply into a later message adds a copy to the history on every visit, and a message
  over 1.5 MiB fails with `InputTooLarge`.
- **A `forEach` stage compiles only alone.** The compiler budgets 8,000 history events. A
  `forEach` stage uses all of them, so it must be the workflow's one stage, with one step
  and `maxVisits: 1`.

[docs/stages.md](../../docs/stages.md)
explains each part.

## Mistakes the compiler rejects

Each block below fails with the error in its comment.

A `workflow` step with `retry`, which would run the called workflow's work twice:

```yaml invalid
# error: retry is not allowed on a workflow step
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: retried-call
spec:
  steps:
    - name: ship
      retry:
        maxAttempts: 2
      workflow:
        workflowRef:
          name: deploy
```

A misspelled input, in a workflow that declares what it takes:

```yaml invalid
# error: input.titel isn't declared in spec.inputs, which has only title
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: misspelled-input
spec:
  inputs:
    - name: title
  steps:
    - name: write
      agent:
        agentRef:
          name: writer
        message: Write about ${{ input.titel }}
```

An expression in a `description`, which says the same thing in every run:

```yaml invalid
# error: description: it is plain text, so it can't hold a ${{ }} expression
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: described
spec:
  steps:
    - name: fix
      description: Fix issue ${{ input.issue }}
      agent:
        agentRef:
          name: coder
        message: Fix issue ${{ input.issue }}.
```

A `${{` that nothing closes:

```yaml invalid
# error: this ${{ has no }} of its own
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: unclosed
spec:
  steps:
    - name: fix
      agent:
        agentRef:
          name: coder
        message: Replace each ${{ in the workflow files of ${{ input.repo }}.
```

A condition wrapped in a template:

```yaml invalid
# error: a condition is bare CEL, without ${{ }}
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: wrapped
spec:
  steps:
    - name: check
      if: ${{ input.ready == true }}
      agent:
        agentRef:
          name: checker
        message: Check it.
```

A step that reads a later step:

```yaml invalid
# error: steps.review is not an earlier step
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: out-of-order
spec:
  steps:
    - name: notify
      agent:
        agentRef:
          name: notifier
        message: "Post this: ${{ steps.review.output.text }}"
    - name: review
      agent:
        agentRef:
          name: reviewer
        message: Review it.
```

A trigger that reads `input`, which does not exist until the run starts:

```yaml invalid
# error: input is not available here
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: wrong-scope
spec:
  workflowRef:
    name: deploy-review
  sources:
    - eventSourceRef:
        name: deploys
  filter: input.service == 'checkout'
```

A trigger that keys a schedule, which has `overlap` instead. The API server rejects it:

```yaml invalid
# error: concurrency is not allowed on a trigger with a schedule source
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: keyed-schedule
spec:
  workflowRef:
    name: morning-digest
  sources:
    - schedule:
        cron: "0 9 * * *"
  concurrency:
    key: digest
```

A wait whose `correlation.value` reads `event`, which inside the step is the incoming event:

```yaml invalid
# error: map what the wait needs into input in the trigger
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: wait-on-event
spec:
  steps:
    - name: ci
      waitEvent:
        sourceRef:
          name: github
        correlation:
          key: commit
          value: ${{ event.data.pull_request.head.sha }}
```

A step that names a policy the workflow does not declare:

```yaml invalid
# error: unknown policy "oncall"
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: no-policy
spec:
  steps:
    - name: approve
      approval:
        policy: oncall
        title: Go ahead?
```

An agent step with a blank message, even when it has `data`:

```yaml invalid
# error: message is blank
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: blank-message
spec:
  steps:
    - name: review
      agent:
        agentRef:
          name: reviewer
        message: " "
        data:
          diff: ${{ input.diff }}
```

Fields from early design drafts, such as `engineRef`, `inputSchema`, `humanInput` and
`assignees`, do not exist:

```yaml invalid
# error: unknown field "engineRef"
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: draft-fields
spec:
  engineRef:
    name: default
  steps:
    - name: approve
      approval:
        policy: reviewers
        title: Go ahead?
```

A hyphen in a step name, which the API server rejects:

```yaml invalid
# error: should match
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: hyphen
spec:
  humanPolicies:
    reviewers:
      users: [alice]
  steps:
    - name: get-approval
      approval:
        policy: reviewers
        title: Go ahead?
```

An approval inside a `forEach` whose title is the same for every item:

```yaml invalid
# error: title and body read nothing that changes per item
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: same-title
spec:
  humanPolicies:
    reviewers:
      users: [alice]
  steps:
    - name: each
      forEach:
        items: ${{ input.prs }}
        steps:
          - name: approve
            approval:
              policy: reviewers
              title: Merge release ${{ input.version }}?
```

A step after a `forEach` that reads a step inside it, which ran once per item:

```yaml invalid
# error: steps.analyze is not an earlier step
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: inside-out
spec:
  steps:
    - name: each
      forEach:
        items: ${{ input.prs }}
        steps:
          - name: analyze
            agent:
              agentRef:
                name: reviewer
              message: Review pull request ${{ item.number }}.
    - name: summary
      agent:
        agentRef:
          name: writer
        message: "Summarize: ${{ steps.analyze.output.text }}"
```

A `forEach` inside a `parallel`. Nesting is one level, so a step inside a branch has no
`forEach` field:

```yaml invalid
# error: unknown field "forEach"
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: two-levels
spec:
  steps:
    - name: checks
      parallel:
        branches:
          - steps:
              - name: lint
                agent:
                  agentRef:
                    name: linter
                  message: Lint ${{ input.repo }}.
          - steps:
              - name: each
                forEach:
                  items: ${{ input.prs }}
                  steps:
                    - name: analyze
                      agent:
                        agentRef:
                          name: reviewer
                        message: Review pull request ${{ item.number }}.
```

A loop whose last transition has a `when`, so some outcome has no next stage. The API server
rejects it:

```yaml invalid
# error: the last transition must leave out when
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: last-when
spec:
  start: implement
  stages:
    implement:
      agent:
        agentRef:
          name: coder
        message: Fix issue ${{ input.issue }}.
      next:
        - when: steps.implement.visits < 3
          to: implement
        - when: steps.implement.visits >= 3
          to: end
```

A stage that continues another agent's conversation:

```yaml invalid
# error: a conversation continues only on the agent that began it
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: wrong-agent
spec:
  start: implement
  stages:
    implement:
      agent:
        agentRef:
          name: coder
        message: Fix issue ${{ input.issue }}.
        continueFrom: review
      next:
        - to: review
    review:
      agent:
        agentRef:
          name: reviewer
        message: Review the fix for issue ${{ input.issue }}.
      next:
        - when: steps.review.visits < 3
          to: implement
        - to: end
```

## Authoring tools

An agent bound to an authoring MCP server has these tools. A direct-mode server offers
`applyWorkflow` and `applyTool`, and the run tools `startRun` and `sendToRun`. A
GitOps-mode server offers `proposeWorkflow` and `proposeTool`. An agent never has both
modes.

| Tool | Does |
|---|---|
| `compileWorkflow(yaml)` | Compiles one `Workflow` and one `WorkflowTrigger` with the same name, and returns the digest or every compiler error. In direct mode it also returns the first schema or admission error, and refuses an agent step with no `policy` whose agent binds a tool with `requireApproval`, and a policy's `remind` agent that binds one, counting tools its `subAgent` bindings reach. It also refuses any agent step or `remind` agent whose agent reaches a `RemoteMCPServer` or `ModelConfig` with `tokenPassthrough`. Changes nothing. |
| `applyWorkflow(yaml)` | Direct mode. Compiles and applies them under the calling agent's name, in the server's namespace. The receipt's `state` is `pendingApproval` when the trigger is suspended until a person approves it in the inbox, or `live` when the server landed the change without approval and it runs now. |
| `proposeWorkflow(yaml)` | GitOps mode. Compiles them and opens a pull request that adds them as one file under the calling agent's name. They run once a person merges it. Returns the pull request's URL. |
| `listMine()` | Lists the workflows (`items`) and tools (`tools`) this agent authored and where each stands: `pendingApproval`, `live`, `rejected`, `timedOut` or `superseded` in direct mode, `proposed` (with the pull request) or `merged` in GitOps mode. |
| `listRuns(name, limit)` | Lists the latest runs of a workflow this agent authored, or in direct mode the runs this agent started with `startRun` of one whose `allowedStarters.agents` names it, 10 by default and at most 50, open runs first. `incomplete: true` means the agent may have started runs that the list leaves out, because the search stopped after about 500 runs or could not read who started one. A run started a moment ago may not show yet. Each has `id`, `status`, `start` and `close`. A failed run adds `failedStep`, `failureType` and `failure`, the error message. It returns no step input or output. It refuses a workflow another author holds, and in GitOps mode one that is not merged. A name that doesn't exist gets the same refusal. |
| `runStatus(id)` | Reads one run that `listRuns` would list, by the `id` that `listRuns` or `startRun` returns. It has the run's `workflow` name and `steps`, its steps or stages in order. Each has `name`, `kind`, `status` (`pending`, `running`, or how it ended), `times` it started, and where they apply `since`, `until`, `agents` at work, `ending` while the step makes sure that agents of failed attempts or turns have stopped, `retries` while agents that failed wait to start again (their `count` and when the `next` one does), `takesMessages: true` while a message goes to the step's agent when its turn ends, a fan-out's `of`, `done` and `failed`, `messagesTo`, the agent stage that gets a message sent while the step runs, and `back` when the run returned to it. When a run goes back to a stage, the steps after it are `pending` again. It also has how the latest 20 approvals ended in `decisions` (`task`, `step`, `outcome`: `approved`, `rejected`, `timed_out` or `replied`, and `bridged: true` when a bridge such as Slack answered for the person), `declined: true` when the run ended because nobody approved the last one, `descriptions`, the text of each step that has one by the step's name, `messages`, how many messages it has taken, `waiting`, the numbers of those that wait for an agent, and `discussed`, the number of the last message the run had when a message last closed an approval. Messages up to it close no other. `reading` names the approval that shows a document and whose task such a message closed, while its agent answers. An open run adds up to 20 open human `tasks` (`id`, `kind`, `step`, `item`, `deadlineAt`, `assignees`, but no title), and `stopping: true` once someone asked it to stop. A failed run adds `failedStep`, `failureType` and `failure`. It returns no step input or output, and no title, report or result. It refuses a run of a workflow another author holds, and answers `no run <id>` for a run from before the workflow existed, as for a run that doesn't exist. |
| `startRun(name, input, id)` | Direct mode. Starts a run of a workflow whose `allowedStarters.agents` names this agent, with `input` as the run's `input`, at most 64 KiB. Returns `id`, the run's ID for `runStatus` and `sendToRun`. With `alreadyOpen`, nothing started, because a run with the same `concurrencyKey` is open. Without an `id` in that answer, someone else started the run, and you can't follow or message it. Pass an `id` of your own so a retry returns the same run. After the run closes, Temporal keeps it for the namespace's retention, and a retry after that starts a new run. If the workflow is deleted and created again, the same `id` starts a new run. It refuses a workflow an agent applied, as the inbox does, and one whose task policy sets `excludeInitiator`. A workflow that doesn't exist gets the same refusal as one that doesn't name this agent. |
| `sendToRun(run, text, id)` | Direct mode. Queues `text`, at most 4 KiB, for an open run this agent started. The agent that works on the run gets it when its turn ends, or the next agent step gets it. It refuses a run that `runStatus` wouldn't read, and when the workflow's `conversation.allowedSenders` leaves out `starter`, past the run's 200 messages, and while 50 messages or 32 KiB wait for an agent. Pass an `id` of your own so a retry sends nothing new. When the call fails because kworkflow didn't answer in time, the run may still take the message, so retry with the same `id`. |
| `deleteWorkflow(name)` | Direct mode deletes a workflow and trigger this agent authored. GitOps mode opens a pull request that deletes them, or, for a name that was never merged, closes the agent's open pull request and deletes its branch. A name that doesn't exist gets the same refusal as one another author holds. |
| `applyTool(yaml)` | Direct mode. Asks for a `RemoteMCPServer` under the calling agent's name. Nothing is created until a person approves it in the inbox. |
| `proposeTool(yaml)` | GitOps mode. Opens a pull request that adds a `RemoteMCPServer` under the calling agent's name. It exists once a person merges it. |
| `deleteTool(name)` | Removes a `RemoteMCPServer` this agent authored, or withdraws its waiting request or pull request for one, the same way `deleteWorkflow` does. In direct mode, if the worker is already creating an approved tool, it waits for that and deletes the tool. It waits up to a minute. If no worker answers in that time, or the write takes longer, it fails and says to try again. |

The workflow YAML holds exactly one `Workflow` and one `WorkflowTrigger`, up to 256 KiB.
Leave `metadata.namespace` empty, because the server sets its own. The tools cannot create
an `EventSource`, so reference one that already exists in the server's namespace or use a
`schedule` source. The server refuses a name that another author already holds.

Call `compileWorkflow` until it returns a digest, then call `applyWorkflow` or
`proposeWorkflow`. In direct mode, read the receipt's `state`. For `pendingApproval`, tell
the person that the workflow waits for approval in the inbox. The task shows the approver
both specs in full, so the server refuses a Workflow spec or trigger spec over 16 KiB. When
`compileWorkflow` reports that limit, shorten the messages or the trigger's `input`. Applying a changed spec
suspends the trigger again and opens a new approval. For `live`, tell the person it is
running. A server that lands changes live limits how many live workflows an agent may have,
counting those that still wait for an approval, and how often one trigger's schedules together may fire. When
`compileWorkflow` reports the first limit, change an existing workflow or delete one with `deleteWorkflow`.
When it reports the second, use fewer fire times. In
GitOps mode, give the person the pull request's URL. Proposing the same name again updates
that pull request. An admission policy can limit which agents and event sources an
authored workflow may reference, a policy's `remind` agent included, and which users and
groups its `humanPolicies`, `conversation.allowedSenders` and `allowedStarters` may name.
The policy may allow nobody. Then it refuses any workflow with `humanPolicies`, and any
`allowedSenders` or `allowedStarters` that names a user or group. When a tool reports a
denial, choose an allowed agent, source, user or group instead of retrying. The server sets
`suspend`, so setting it yourself has no effect. It also sets the `kworkflow.dev/`
annotations and refuses YAML that carries one, and it refuses annotations that total more
than 64 KiB on one object. While a workflow is
`pendingApproval`, wait for the person. Applying it again
replaces their open approval. If its `detail` says the worker has failed to run the
approval, the person may have nothing in the inbox yet. A worker that is being upgraded
does this for a few minutes, so call `listMine` again later, and don't apply again
meanwhile. If it lasts, tell the person to have the operator check that the worker runs
with `--namespace`. If its `detail` says the decision in the inbox is recorded on the
trigger, the person has decided and the worker is still writing that to the trigger. Call
`listMine` again later, and if the `detail` keeps naming an error, tell the person. If a
workflow or tool is `rejected` and its `detail` says the worker settles approvals only in
another namespace, nobody can approve it until the operator fixes the worker's
`--namespace`. Tell the person, and apply it again only once they say it's fixed. A workflow
that is `rejected` with a `detail` that says the cluster refused the change was approved, but
the admission policy refused to set it live. Change what the `detail` names, and apply it
again. A workflow that is `superseded` runs nothing, and its `detail` says what to do. If no
approval is open for it, because its approval was decided after the watch changed or closed
without a decision, or an apply of it stopped partway, call `applyWorkflow` again to ask for
approval. Once Temporal drops the closed approval, `listMine` shows the workflow's earlier
state instead, such as an old rejection. If its trigger is live but was
approved for another version of the Workflow, or for none, someone changed the Workflow or
the trigger outside these tools, or an apply of it failed partway. Wait if a person has an
approval of it open, and otherwise call `applyWorkflow` again. If its trigger or
its Workflow is gone, apply it again or delete it. An apply that reports the workflow is being deleted ran right
after a delete, so wait a moment and apply again. A trigger stuck terminating refuses every
apply of its name until it is gone, and `deleteWorkflow` still works on it. A one-shot `at` that passes before the
person approves or merges it never fires, so tell them when it is due.

When asked where a run is or what it waits on, call `runStatus` with its ID. When asked why
a workflow fails, or to fix one, call `listRuns` with its name. Read
`failedStep` and `failure` of the failed runs, change that step, compile, and land the
change. When `failure` says `the message that asked the agent to finish failed`, or ends with
`its last reply may be lost`, the agent's runtime broke in a long turn, whatever the
`failureType` is. The agent may have done some or all of the work. Check what it did before
you start the run again, and ask the agent for shorter replies. The explanations below are
for the other failures. A `failureType` of `StepTimedOut` means the step ran out of time, so
raise its `timeout` or give it less work. When `failure` ends with another error, as in
`step exceeded its 10m0s timeout: gateway returned HTTP 502`, the step ran out of time
sending its first message, so look at that error first. `OpeningRefused`
means kagent refused the last attempt of the agent's first message, which no change to the workflow fixes. Tell the person to
check the credentials the worker uses to call the agent. If `failure` says the message
ID was already used with a different request, the agent changed between retries of its
first message, so start the run again. `UnanswerablePause` means the agent paused in a
way the inbox can't answer, such as an MCP server's sign-in URL, a tool approval with no
tool ID, or a question with no ID and no tool calls. Use an agent whose tools need no person to sign in. If `failure` says
the request has no ID, fix the agent so its questions carry one. `SessionLocked` means kagent refused a person's answer to
the agent for 30 minutes. `retry.maxAttempts` starts a new session and asks again, and
when every attempt is locked, tell the person who runs kagent. `AgentForwardsToken` means
the agent reaches a `RemoteMCPServer` or `ModelConfig` with `tokenPassthrough`, and
`failure` names it. Use another agent, or tell the person who owns the server or model.
`ConversationLost` means a step with `continueFrom` and `onMissing: fail` found its
session gone, because kagent deleted it after its idle TTL or the worker now calls kagent
as another identity. Start the run again, or use `onMissing: fresh` when the agent can
start over. `SessionBusy` means another turn ran in the session a `continueFrom` step
continues, for the 15 minutes the step had to send its message. When its `timeout` ends
first, the step fails with `StepTimedOut` instead, and `failure` ends with kagent's refusal,
such as `resource conflict`. `retry.maxAttempts` retries both in a new session. `InitiatorUnmapped` means a policy with `excludeInitiator` met a run whose initiator the
inbox can't map. For a GitHub or Kubernetes source, tell the person to give the inbox
people's accounts in that system through `server.oidc.accountClaims` or static tokens. For
any other source, drop `excludeInitiator` from the policy, because the sender chose the
initiator. `OutputTooLarge` means the agent replied, or asked for input, with more than
256 KiB. `InputTooLarge` means that something a step rendered is too long. A message, `data`
or a list of items may have 1.5 MiB, an approval's title 512 KiB and a correlation value 8 KiB.
The usual cause is a message that copies a long reply.
`ResultTooLarge` means the run's `spec.output` came to more than 1.5 MiB. `RunTooLarge` means
the run's history is nearly full, so start a new run for the rest.
Ask the agent for a shorter reply that links to anything large, copy less of it into
later steps, or tell the person who runs the worker to turn on external storage.

### Tools

When a workflow needs an MCP server that no agent has yet, declare one kagent
`RemoteMCPServer` (`api.kagent.dev/v1alpha3`) and call `applyTool` or `proposeTool` with it.
A tool and a workflow may share a name.

```yaml tool
apiVersion: api.kagent.dev/v1alpha3
kind: RemoteMCPServer
metadata:
  name: jira
spec:
  description: Jira issues, read-only
  url: https://mcp.example.com/jira
```

The server accepts only these spec fields: `description`, `protocol`, `url`, `timeout`,
`sseReadTimeout` and `terminateOnClose`. It refuses `headersFrom`, `tokenPassthrough`,
`actorJwt`, `allowedNamespaces` and `tls`. It also refuses a `url` that carries userinfo
or is not `http` or `https` on a host the operator allows, and the error names the allowed
hosts. The tool can't carry a credential, so declare only servers that need none or that a
gateway authenticates.

A new tool always waits for a person, in both modes. Direct mode creates the
`RemoteMCPServer` only once a person approves it in the inbox. A changed spec waits for a
new approval while the old one stays. Even then no agent can call the tool until a person
adds it to an `Agent`'s tools, so tell the person both steps. Never claim a workflow can
use a tool that `listMine` doesn't show as `live` or `merged`. A tool that is
`rejected` was not created, and its `detail` says why. A `live` tool whose `detail` says the
requested spec was not applied keeps its old spec, so change what the `detail` names
and call `applyTool` again.
