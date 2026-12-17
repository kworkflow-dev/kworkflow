# Driving a pull request through review rounds

Status: design, proposed 2026-12-08. Nothing here is built. Option A uses only fields that
exist today, except where a sketch marks a field as proposed.

A pull request gets review comments and failing checks. Someone has to fix them, push, wait
for CI and a new review, and repeat until the reviewer approves. This design hands that
loop to a workflow, the driver. The driver routes each round to the session that built the
pull request when that session holds a lease, and to an in-cluster fixer agent when it
doesn't.

## Two end states

The driver runs rounds until the pull request reaches one of two end states. Its merge
class, from [`.github/pr-classes.toml`](../.github/pr-classes.toml), decides which:

1. **Ready to merge on its own.** All of these hold on the head commit:
   - The class is `auto` or `after-review`, and the classifier ran on the head commit.
     [Merge class](#merge-class) says how the driver checks that.
   - Every check run and commit status has completed, and none failed.
   - No review thread is open that the reviewer started, or that an author whose
     `author_association` is `OWNER`, `MEMBER` or `COLLABORATOR` started.
   - The reviewer approved the head commit's diff, by the rule in
     [Approval](#approval).

   Someone has to resolve each thread. The fixer resolves the threads its commits address,
   with a tool that calls GraphQL `resolveReviewThread`. On the owner path, the owner
   session resolves the threads its push addresses, with its own GitHub access, before
   the push or with it. A thread still open when the reviewer's review of the new head
   lands goes out again in a new round. A person can resolve any thread.
2. **Ready for a person.** One of these holds on the head, and CI has finished unless the
   item says otherwise:
   - Nothing is open, the reviewer reviewed the head, and the class is anything but
     `auto` or `after-review`. An `auto` or `after-review` label that the classifier
     hasn't confirmed on the head counts as another class, as
     [Merge class](#merge-class) says.
   - Nothing is open, and the reviewer reviewed the head and didn't approve it, such as a
     `Risk: medium` review with no threads.
   - Work is open, the reviewer reviewed the head, and the round cap is reached.
   - Work is open, the reviewer reviewed the head, no session holds a lease, and the class
     is anything but `auto` or `after-review`, because the fixer works only on those two
     classes. That includes `human`.
   - No review will come for the head. Either the classifier's `pr-classify/diff` status
     isn't on the head, or #218's reviewer skips the pull request: a draft, more than 2000
     added and deleted lines, the label `depth/none`, or an author that isn't
     `renovate[bot]` and whose `author_association` isn't `OWNER`, `MEMBER` or
     `COLLABORATOR`. [When no review comes](#when-no-review-comes) says why.
   - The review is overdue: no review of the head has come 6 hours after the classifier's
     status on it.
   - CI is overdue: CI hasn't finished 6 hours after the classifier's status on the head,
     as when a check stays queued, waits for an environment approval or has no runner.
     This item doesn't need CI to have finished.

   The pull request has the reviews, the resolved threads and a summary of what's left,
   so a person who merges or takes over has the feedback. When the pull request went to a
   person before CI finished or before the reviewer reviewed the head, the first run that
   finds both done writes the summary again, once.

The driver never merges and never approves. Merging stays with the merge-class gate that
[Pull request labels and merging](../CONTRIBUTING.md#pull-request-labels-and-merging)
describes, and with people.
[What keeps the driver from merging](#what-keeps-the-driver-from-merging) says what
enforces that.

An end state belongs to the head commit it was reached on. A push makes a new head, and the
next run removes the end-state label and drives the pull request again. The exception is
`pr-driver/merge-ready` after a push that leaves the approved diff unchanged, such as a
rebase. The driver can tell that the diff is unchanged only once the classifier's
`pr-classify/diff` status is on the new head. A run after that keeps the label, and a run
records the new head once CI passes on it. A run before that removes the label, and once
CI has finished it sets `pr-driver/ready-for-person`, because the head has no status. The
next run after the status lands sets `pr-driver/merge-ready` again. When every check suite
finishes before the status lands, that run waits for a later event, such as a comment or a
`pr.drive` request. Other
events can change the outcome on the same head: a new thread from an allowed author, a
review by the reviewer that is new, edited or dismissed, a re-run check, a thread resolved
or reopened, the classifier's merge label, or a `pr.drive` request. Each starts a run that
triages again. When the outcome differs from the recorded end state, the run hands out a
round or moves the label. When it is the same, the run stops after triage, except for the
one rewrite of an early `pr-driver/ready-for-person` summary.

On the way to an end state, the driver does three things:

- It hands a round back to the session that built the pull request, even when that
  session is a harness on someone's laptop that no webhook can reach.
- It lets an in-cluster fixer take a round when no session holds the lease. This is the
  "make it green" path.
- It runs as many rounds as the pull request needs, up to a cap of 6.

### Approval

Approval means what [`hack/pr_classify.py`](../hack/pr_classify.py) means by it. Take the
latest review by `REVIEWER_LOGIN` that has a body. Replies in threads are reviews with an
empty body, so they don't count. That review approves when all of these hold:

- Its state is `APPROVED`.
- Its first line is the score line `Risk: low | Confidence: c`.
- `c` is at least 0.85, the threshold that `pr_classify.py` sets.
- It covers the head's diff. Either it is on the head commit, or the newest
  `pr-classify/diff` status on its commit has the same diff key as the newest one on the
  head. So a rebase that leaves the diff unchanged keeps the approval, as it does in the
  classifier.

The driver counts a review that covers the head's diff as a review of the head
everywhere, not only for approval. This matters because #218's reviewer doesn't review
such a head again. It starts on the `depth/*` label, which the classifier adds again only
when a push changes the diff.

The classifier sets `would-merge` on an `auto` pull request with no review at all. The
driver waits for the reviewer on `auto` too, because its job is to act on the review.

The classifier can still decline a pull request that the driver labels
`pr-driver/merge-ready`. It sets `would-merge` only on a pull request whose base is the
default branch. It also compares diff keys recorded by the time of the review, and drops
an approval when a change to the base branch alters the diff of the approved commit. The
driver checks neither. A mismatch affects only the driver's label.

### Merge class

The classifier keeps the old `merge/*` label on a pull request until it runs on the new
head. Anyone with triage permission can also set a `merge/*` label by hand, and it stays
until the classifier runs again and puts its own back. So the driver trusts the label only
when the head commit has a `pr-classify/diff` status that `github-actions[bot]` posted.
[Pull request labels and merging](../CONTRIBUTING.md#pull-request-labels-and-merging)
tells a merger to require the same status. Without it, the driver treats the class as
unknown, and once CI has finished it sends the pull request to a person. The classifier
posts the status only on a head that it sees while the pull request isn't a draft. A pull
request converted to a draft keeps the status on its head.

The status doesn't cover a label set by hand on a head the classifier already ran on.
[Known limits of Option A](#known-limits-of-option-a) lists that.

A merger doesn't act on the driver's labels. It recomputes the classes and `would-merge`
itself, as
[Pull request labels and merging](../CONTRIBUTING.md#pull-request-labels-and-merging)
requires. The driver's end-state labels tell people where the pull request stands.

## Non-goals

- Merging and approving, as above.
- Reaching into a laptop. The workflow talks to GitHub and to its own MCP server. An owner
  session reaches out to them.
- Pull requests from forks. The fixer can't push to a fork's branch, and a `check_suite`
  event lists no pull request for a fork. The review trigger drops fork pull requests, and
  the driver ends a run with no work on one that a `pr.drive` request names.

## Six actors

| Actor | What it is | What it does in a round |
|---|---|---|
| Owner session | The session that built the pull request: a Claude Code session on a laptop, or an agent in a cluster | Writes the lease comment, asks for a round, reads the work list, pushes fixes, resolves the threads its push addresses |
| Driver workflow | A `Workflow` and its triggers in kagent-workflows | Starts a run on a `pr.drive` request and on each review, review comment, thread resolved or reopened, merge label or CI result. Triages and routes. |
| Triage agent | A small-model agent with read-only GitHub tools | Reads the open threads, the checks, the reviewer's latest review, the lease, the merge class and the driver's state, and returns one JSON object |
| Post agent (`pr-driver-post`) | A small-model agent whose tools edit comments and labels | Writes the state comment, the summary and the labels |
| Fixer | An agent on kagent's Claude Code harness (`claude: {}`) with commit, reply and resolve tools | Takes a round when no session holds a fresh lease: fixes, commits, then replies on and resolves each thread its commits address |
| Reviewer | The existing reviewer agent and its workflow, as in [#218](https://github.com/jayaras/kagent-workflows/issues/218) | Reviews each head whose diff changed, when the classifier adds the `depth/*` label again and the author is one it reviews, and posts the score line that approval reads |

## The ownership lease

The session that drives a pull request claims it with a lease and renews it while it works.
The owner session writes the lease itself, in its own comment on the pull request, with the
GitHub access it already uses to push:

```markdown
<!-- kw-pr-driver lease -->
Lease: session `laptop-7f3c` until 2026-12-08T16:00:00Z.
```

- **Claim.** The owner session posts the lease comment, for example with
  `gh pr comment`.
- **Renew.** The owner session edits the time in its comment.
- **Release.** The owner session deletes its comment or sets a time in the past. A lease
  nobody renews lapses.
- **Fresh lease.** The driver posts the work list and waits for the owner's push, up to the
  `owner_push` wait's 2-hour timeout. If no push comes, the fixer takes the round on an
  `auto` or `after-review` pull request. On any other class, the round ends with no fix.
  The owner resolves the threads its push addresses before the push or with it, so that
  they aren't open when the reviewer's review of the new head starts the next run.
- **Lapsed or absent lease.** The fixer takes the round at once on an `auto` or
  `after-review` pull request. Any other pull request goes to a person.
- **Change of hands.** The lease can change between rounds. A person who picks up a pull
  request the fixer was driving posts a lease comment. An owner who walks away lets it
  lapse.

The lease and the driver's state are in two comments, each with one writer. The owner
session writes the lease, and the post agent writes the state. Neither overwrites the
other's edit. The triage agent reads only these comments:

- The state comment that `pr-driver[bot]` wrote.
- Lease comments whose `author_association` is `OWNER`, `MEMBER` or `COLLABORATOR`. When
  there are several, the most recently updated one wins, because renewing a lease is an
  edit.

A model applies both rules, so they hold only as well as the triage agent follows them.
[Known limits of Option A](#known-limits-of-option-a) lists that and the other limits.

The expiry is a UTC time in the form `2026-12-08T16:00:00Z`. GitHub writes its event times
in the same form, so the driver compares the two as strings. The step conditions check
the form with a regular expression that also checks the range of each field, so a month
13 or an hour 99 counts as no lease. A lease in any other form counts as no lease too. The
conditions don't call `timestamp()` on the lease, because CEL can't catch the error it
returns on a bad date, and the error would fail the run instead of counting as no lease. A
day past the end of its month, such as `2026-02-30`, passes the check. As a string it sorts
between February 28 and March 1, so it grants no more time than a real date. The overdue
check in [When no review comes](#when-no-review-comes) calls `timestamp()` only on the
event time, which GitHub writes and the `pr-driver-start` filter checks. The engine's CEL has
no clock, so a run compares the lease with the time of the event that started it, such as
`review.submitted_at`. [Option A](#option-a-one-run-per-event) says how old that time can
be. On a `pr.drive` request, the sender chooses that time.

The lease is not a `driver/<session>` label. A label holds no expiry, and the pull request
payload doesn't say when someone added it.

```mermaid
stateDiagram-v2
	[*] --> Unowned
	Unowned --> Owned: the owner posts a lease comment
	Owned --> Owned: the owner edits the expiry, to renew
	Owned --> Lapsed: expiry passes with no renewal
	Owned --> Unowned: the owner deletes the comment
	Lapsed --> Owned: a session claims it again
	Unowned --> FixerRound: a round is handed out, class auto or after-review
	Lapsed --> FixerRound: a round is handed out, class auto or after-review
	Owned --> OwnerRound: a round is handed out
	OwnerRound --> FixerRound: no push before the wait times out, class auto or after-review
	OwnerRound --> [*]: no push before the wait times out, any other class, the round ends with no fix
	OwnerRound --> [*]: the owner pushes, the round ends
	FixerRound --> [*]: the fixer pushes, the round ends
```

## Starting the driver

The driver starts in one of two ways:

- **The owner session asks.** The session that built the pull request posts its lease
  comment, if it wants the rounds, and then sends a CloudEvent of type `pr.drive` to a
  `direct` EventSource. The event carries only the repository, the pull request number as
  a JSON number, and the time of sending. It asks for a run now, without waiting for a
  review or a CI result.
  Right after the pull request opens, that run usually finds CI still running and ends
  with no work. Later, it starts a round on items that are already open. To
  ask for "make it green", the session deletes its lease comment and sends `pr.drive`. A
  proposed MCP tool, `drivePR(repo, pr, lease)`, would do both writes for a client without
  GitHub access.
- **An event arrives.** A review, a review comment, a thread resolved or reopened, a
  `merge/` label, or a completed check suite on a pull request starts a run, whether or
  not anyone asked. This covers pull requests whose author never started the driver. A
  `status` event from an external CI system starts nothing, because it names a commit and
  no pull request. [Known limits of Option A](#known-limits-of-option-a) says what that
  costs.

A `direct` source authenticates the sender with a key from its `secretRef`, or with a
Kubernetes token whose identity may `create` `eventsources/events` on the source. A
session on a laptop has no Kubernetes token, so the sketch below gives the source a shared
key. A `pr.drive` request claims nothing, because the lease is on the pull request. But any
holder of the key can start a round, and so start the fixer, on any pull request that the
fixer's App can reach. The sketch narrows that in two ways. Every trigger accepts only
repositories in a fixed list, and the fixer runs only on an `auto` or `after-review` pull
request. The holder also chooses the time the lease is compared with, so it can override a
lease, as [Known limits of Option A](#known-limits-of-option-a) says. The
`drivePR` tool would authenticate the person the way the rest of kagent-workflows' MCP
server does.

## Handoff through GitHub

A laptop harness can't receive webhooks, but it can watch a pull request. It can poll with
`gh`, or use its own pull request notifications. So the handoff goes through GitHub:

1. The driver posts the open work list on the pull request, in its state comment.
2. The owner session reads the work list, fixes the items and pushes.
3. The push leads to a new CI result and, when it changes the diff, a new review. Those
   events start the next round.

The workflow never calls the owner session. "Hand back" means "post the work and wait for
the next push."

[Pull handoff over MCP](#pull-handoff-over-mcp) adds a second channel for a session that
would rather poll kagent-workflows than watch GitHub.

## One run

Each run reads the pull request, then takes exactly one of these branches:

1. **Triage.** The triage agent reads the pull request and returns a JSON object: the head
   SHA, whether the head is in a fork, the open items, whether all checks completed,
   whether the reviewer's rules let it review the head, whether the classifier ran on it
   and when, whether the reviewer reviewed and approved its diff, the merge class, the end-state label, the
   round count and the end-state head from the state comment, and the lease.
2. **Reopen.** If an end-state label is for an older head, the post agent removes it,
   unless it is `pr-driver/merge-ready` and the approval still covers the head's diff.
3. **Nothing to do yet.** CI is still running and isn't overdue. Or the reviewer will
   review the head and hasn't, and the review isn't overdue. The run ends. It hands out no work and counts no round. Most runs end here. One
   push makes five to eight `check_suite.completed` events, and the first
   ones arrive while other suites still run.
4. **End state.** The outcome is an end state that isn't already recorded for this head.
   The post agent writes a summary in the state comment, records the head the end state
   is for and whether CI had finished and the reviewer had reviewed the head, and sets
   the end-state label in place of any other. A `pr-driver/ready-for-person` recorded
   before both were done counts as not recorded once both are, so the summary gets the
   review and the CI result.
5. **Hand out a round.** Items are open, CI has finished, the reviewer reviewed the head,
   and the cap isn't reached. The post agent records the next round number and the work list in the state
   comment, and removes any end-state label. Then, with a fresh lease, the run waits for the owner's push.
   Otherwise, or when the wait times out, the fixer takes the round on an `auto` or
   `after-review` pull request. On any other class, the round ends with no fix.

A round counts only when the run hands out work, and the run records it before the owner
or the fixer starts.

A round waits for the reviewer's review of the head. Without that wait, any event between
a push and the review would hand out a round on the old work list: the owner's reply on a
thread, the owner resolving a thread, or an early `check_suite.completed`. The owner then
has nothing to push, and after the 2-hour `owner_push` wait the fixer works items that may
be fixed already. The cost is that a check that fails before the review lands waits for
the review too. The round cap waits for the review as well, so the person gets the last
round's review in the summary. Three routes can reach a person before the review: a head
that no review will come for, an overdue review, and overdue CI. When a review of the head
lands after one of them, the run it starts writes the summary again.

### When no review comes

A head that the reviewer will review but hasn't would wait forever if the review never
came. The round cap doesn't help, because a round counts only when the run hands out work,
and that needs a review. A `pr.drive` request routes the same way as any other event.
Three things keep a review from coming:

- **The classifier didn't run.** `risk-labels.yaml` runs on `pull_request_target`, and
  GitHub starts no workflow for a pull request that a workflow opened with the token
  GitHub Actions gives it. A release pull request that `github-actions[bot]` opens gets no
  `depth/*` label, so the reviewer never starts, and no `pr-classify/diff` status.
- **The reviewer skips the author.** #218's reviewer reviews only a pull request whose
  `author_association` is `OWNER`, `MEMBER` or `COLLABORATOR`, or whose author is
  `renovate[bot]`. A pull request that a bot opens on a branch in the same repository has
  the association `NONE`.
- **The review is lost.** The reviewer's run fails, or its lane drops the event.

The driver checks the first two with two triage keys. `classified` is false when the head
has no status from the classifier. `reviewable` is false when the reviewer's rules skip
the pull request: a draft, more than 2000 changed lines, `depth/none`, or an author it
doesn't review. When either is false and CI has finished, the run sends the pull request
to a person.

The classifier usually posts its status before CI finishes. When CI finishes first, a run
sends the pull request to a person. The run that the review starts routes it again, and
writes the summary again when the outcome is still `pr-driver/ready-for-person`.

For the third, the driver bounds the wait. When CI has finished and the head is reviewable
but has no review, and the event time is more than 6 hours after the classifier's status on
the head, the run sends the pull request to a person. The status time stands in for the
push. The classifier posts it when it adds the `depth/*` label that starts the reviewer.
GitHub sets the status time, and a commit date is whatever the committer wrote. The run
compares the two times as strings, as it does for the lease. Any other value of the
status time counts as overdue, so a bad triage reply sends the pull request to a person
rather than leaving it waiting. The check runs only when an event starts a run.
[Known limits of Option A](#known-limits-of-option-a) says what that costs.

The deadline must be longer than the reviewer's longest run plus one queued review.
Otherwise a slow but healthy review counts as lost, and the label moves again when the
review lands. #218's reviewer's longest path is a deep review: the adversarial
`forEach`, which its 1-hour timeout bounds, and then two 30-minute attempts of the deep
step, 2 hours in all. Its lane queues one review per pull request behind the running one,
so the review of a new head can wait up to 2 hours for the previous head's review. That
makes 4 hours, and the sketch uses 6. When the reviewer's timeouts change, change the
deadline with them.

A check that never completes would also leave the pull request waiting, because every
other route waits for CI. A check can stay queued, wait for an environment approval, or
have no runner. So the same deadline bounds CI: when CI hasn't finished 6 hours after the
classifier's status, the run sends the pull request to a person. One deadline covers both,
because both count from the same status, and a check that hasn't finished in 6 hours needs
a person. The CI deadline needs the status, so a head that the classifier didn't run on
has no bound on CI. [Known edge cases](#known-edge-cases) lists that.

After a round, the push starts CI. When the push changes the diff, the classifier adds the
`depth/*` label again, and #218's reviewer starts on that label and reviews the new head.
In Option A, the CI results and the review are the events that start the next run. In
Option B, the same run waits for them with `waitEvent`.

```mermaid
stateDiagram-v2
	[*] --> Triage: pr.drive, review, comment, thread, merge label or CI result
	Triage --> Reopen: end-state label for an older head
	Reopen --> Route
	Triage --> Route: no stale label
	Route --> Idle: CI running and not overdue, or a review will come and isn't overdue
	Route --> Idle: the end state already recorded for this head
	Route --> MergeReady: nothing open, CI passed, approved, class auto or after-review
	Route --> ReadyForPerson: nothing open, CI done, reviewed, not merge-ready
	Route --> ReadyForPerson: CI done, no classifier status or the reviewer skips the pull request
	Route --> ReadyForPerson: CI done, no review 6 hours after the classifier's status
	Route --> ReadyForPerson: CI not done 6 hours after the classifier's status
	Route --> ReadyForPerson: work open, CI done, reviewed, round cap reached
	Route --> ReadyForPerson: work open, CI done, reviewed, no fresh lease, class not auto or after-review
	Route --> OwnerRound: work open, CI done, reviewed, fresh lease
	Route --> FixerRound: work open, CI done, reviewed, no fresh lease, class auto or after-review
	OwnerRound --> FixerRound: no push before the wait times out, class auto or after-review
	OwnerRound --> Stalled: no push before the wait times out, any other class
	OwnerRound --> Waiting: the owner pushes
	FixerRound --> Waiting: the fixer pushes
	Waiting --> Triage: CI results and a new review
	Stalled --> Triage: any later event on the pull request
	MergeReady --> Triage: a push, or a change on the same head
	ReadyForPerson --> Triage: a push, or a change on the same head
	Idle --> [*]
```

```mermaid
sequenceDiagram
	participant GH as GitHub
	participant D as Driver workflow
	participant T as Triage agent
	participant O as Owner session
	participant F as Fixer
	participant R as Reviewer
	O->>GH: post the lease comment
	O->>D: pr.drive
	GH->>D: review, comment or CI result
	D->>T: read the pull request
	T-->>D: items, checks, approval, lease, round, merge class, head SHA
	alt nothing to do yet
		D-->>D: end the run
	else end state
		D->>GH: summary and end-state label
	else fresh lease
		D->>GH: record the round and the work list
		O->>GH: read the work list
		O->>GH: push
		GH-->>D: synchronize ends the wait
	else no fresh lease, or the wait timed out
		D->>GH: record the round and the work list
		D->>F: fix these items on this head
		F->>GH: commit if the head is unchanged, then reply on and resolve each addressed thread
	end
	GH->>R: the classifier's depth label starts a review, if the diff changed
	R->>GH: review with a score line
	GH->>D: CI results and the review start the next run
```

## Option A: one run per event

Option A works with today's engine. It doesn't need the `drivePR` tool, because a
`pr.drive` event on a `direct` source starts a run the same way. Each event about a pull
request starts a run. Runs for one pull request take turns in one concurrency lane. The
state lives on the pull request.

- **Events.** A `pr.drive` request, a review that the reviewer submitted, edited or had
  dismissed, a new review or review comment from an author whose `author_association` is
  `OWNER`, `MEMBER` or `COLLABORATOR`, a review thread resolved or reopened, a `merge/`
  label that the classifier sets, and a completed check suite. Every trigger
  accepts only the listed repositories. A passing suite starts a run too, because a green
  CI result can be the last thing an end state waits for. Each completed suite costs one
  small-model triage.
- **Loops.** The review trigger drops events whose sender is the driver's or the fixer's
  App, so the fixer's own replies and resolved threads start no run. The CI trigger keeps
  the check suites that the fixer's push starts, because they are the next round's input.
  The label trigger takes only `merge/` labels that `github-actions[bot]` sets. That is the
  loop that [#221](https://github.com/jayaras/kagent-workflows/issues/221) describes.
- **Lane.** Every trigger names the group `pr-driver` and keys on `<repo>#<number>`, so
  their runs share a lane. The policy is `queue`. `replace` would cancel a fixer partway
  through its commit. The lane keeps one waiting event per key, the newest, and drops the
  one it replaces, whatever its trigger. So a `pr.drive` request waiting behind a round can
  be dropped for a later CI result. No event carries state the pull request doesn't hold,
  because the owner writes the lease before it sends `pr.drive`. The run that starts in
  its place reads the same lease and the same items.
- **Event time.** A waiting run keeps the time of its event. The run ahead of it can hold
  the lane for up to 7 hours: two 15-minute triage attempts, two 15-minute post steps, the
  2-hour owner wait, and two 2-hour fix attempts. Against that older time, a lease that
  lapsed while the run waited still tests fresh. The cost is one
  `owner_push` wait, up to 2 hours, before the fixer takes the round. The 7-hour bound
  holds only for an event that carries its own time. A thread event carries none, and an
  edited or dismissed review keeps the time it was first submitted. For those, the sketch
  uses `pull_request.updated_at`, the last time the pull request changed, which can be
  older than the event by any amount. A run start time
  that expressions can read, such as `run.startedAt` (proposed), would remove that wait.
- **State.** The state comment holds the round count, the head of the last end state, the
  open items as a checklist, and the summary. Labels show where the pull request is:
  `pr-driver/working` while a round is out, and the end-state labels
  `pr-driver/merge-ready` and `pr-driver/ready-for-person`. The state comment records the
  head an end-state label is for. A run on that head posts nothing more unless the outcome
  changes.
- **Cost.** The fixer starts a new agent session each round and rebuilds its context from
  the pull request. The triage agent runs on every event, so it uses a small model.

The workflow has no step that calls GitHub directly. Tool steps are proposed in
[#190](https://github.com/jayaras/kagent-workflows/issues/190) and not built. So an agent
reads the lease, the merge class and the round count, and another agent writes the state
comment and the labels. A model relays these values.
[Known limits of Option A](#known-limits-of-option-a) covers what that allows.

### Sketch

The sketch shows the shape of Option A. It compiles, but it isn't production
configuration. [Known limits of Option A](#known-limits-of-option-a) lists its limits, and
more prompt text in its steps wouldn't remove them. These objects use existing fields.
They assume the `github` EventSource from
[`examples/pr-review/ci.yaml`](../examples/pr-review/ci.yaml), with one more correlation
key. The agents `pr-triage`, `pr-driver-post` and `pr-fixer` are new. The reviewer's login
is `kagent-reviewer[bot]`, and the driver's and the fixer's Apps post as `pr-driver[bot]`
and `pr-fixer[bot]`.

```yaml
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: github
  namespace: kagent
spec:
  webhook:
    profile: github
    secretRef:
      name: github-hook
      keys: [current]
  correlation:
    keys:
      commit: ${{ event.data.repository.full_name + '@' + event.data.check_suite.head_sha }}
      # Events without a pull_request field get no pr key.
      pr: ${{ event.data.repository.full_name + '#' + string(int(event.data.pull_request.number)) }}
---
apiVersion: kworkflow.dev/v1alpha1
kind: EventSource
metadata:
  name: pr-driver
  namespace: kagent
spec:
  direct:
    # Shared tokens for owner sessions, which have no Kubernetes token. The Secret's
    # kworkflow.dev/event-sources annotation lists this source.
    secretRef:
      name: pr-driver-senders
      keys: [current]
---
apiVersion: kworkflow.dev/v1alpha1
kind: Workflow
metadata:
  name: pr-driver
  namespace: kagent
spec:
  humanPolicies:
    # Answers the fixer's questions, with a deadline well under the fix step's timeout.
    maintainers:
      users: [alice, bob]
      deadline: 60m
  steps:
    - name: triage
      timeout: 15m
      retry:
        maxAttempts: 2
      agent:
        agentRef:
          name: pr-triage
        message: >-
          Read pull request ${{ input.pr }} in ${{ input.repo }}. Reply with one JSON
          object and nothing else, with these keys.
          "headSha": the head commit.
          "fork": true when the head branch is in another repository.
          "items": the unresolved review threads started by kagent-reviewer[bot] or by a
          person whose author_association is OWNER, MEMBER or COLLABORATOR, and the
          failing checks on the head. Leave out every other thread.
          "checksDone": true when every check run and commit status on the head has
          completed.
          "reviewable": false when the pull request is a draft, has more than 2000 added
          plus deleted lines, or has the label depth/none, or when its author is not
          renovate[bot] and the pull request's author_association is not OWNER, MEMBER or
          COLLABORATOR. true otherwise.
          "classified": true when github-actions[bot] posted a pr-classify/diff commit
          status on the head.
          "classifiedAt": the created_at time of the newest such status on the head, or "".
          "reviewed": true when the latest review by kagent-reviewer[bot] that has a body
          is on the head commit, or on a commit whose newest pr-classify/diff status by
          github-actions[bot] has the same description as the head's newest one.
          "approved": true when that review has the state APPROVED and its first line is
          "Risk: low | Confidence: c" with c at least 0.85.
          "mergeClass": the name after merge/ in the merge label, or "".
          "ended": "merge-ready" or "ready-for-person" when the pull request has the label
          pr-driver/merge-ready or pr-driver/ready-for-person, or "".
          "round", "endedOn" and "endedSettled": the round, the end-state head and the
          settled flag in the comment by pr-driver[bot] that starts with
          <!-- kw-pr-driver state -->, or 0, "" and false.
          "leaseSession" and "leaseExpiresAt": the session and the time in the most
          recently updated comment that starts with <!-- kw-pr-driver lease --> and whose
          author_association is OWNER, MEMBER or COLLABORATOR, or "" and "".
    - name: reopen
      # Keeps a merge-ready label when the approval covers the new head's diff.
      if: >-
        cel.bind(t, steps.triage.output.data,
          t.ended != '' && t.endedOn != t.headSha &&
          !(t.ended == 'merge-ready' && t.reviewed && t.approved))
      timeout: 15m
      agent:
        agentRef:
          name: pr-driver-post
        message: >-
          On pull request ${{ input.pr }} in ${{ input.repo }}, remove the labels
          pr-driver/merge-ready and pr-driver/ready-for-person, and set the end-state
          head in the driver's state comment to "".
    - name: merge_ready
      if: >-
        cel.bind(t, steps.triage.output.data,
          !t.fork && t.reviewable && size(t.items) == 0 && t.checksDone &&
          t.reviewed && t.approved && t.classified &&
          t.mergeClass in ['auto', 'after-review'] &&
          !(t.ended == 'merge-ready' && t.endedOn == t.headSha))
      timeout: 15m
      agent:
        agentRef:
          name: pr-driver-post
        message: >-
          On pull request ${{ input.pr }} in ${{ input.repo }}, write a summary of the
          reviews and the resolved threads in the driver's state comment, set its
          end-state head to the head in the JSON data below, remove the labels
          pr-driver/working and pr-driver/ready-for-person, and add the label
          pr-driver/merge-ready.
        data:
          headSha: ${{ steps.triage.output.data.headSha }}
    - name: for_person
      if: >-
        cel.bind(t, steps.triage.output.data,
        cel.bind(fixable, t.classified && t.mergeClass in ['auto', 'after-review'],
          !t.fork &&
          !(t.ended == 'ready-for-person' && t.endedOn == t.headSha &&
            (t.endedSettled || !(t.checksDone && t.reviewed))) &&
          ((t.checksDone &&
            (!(t.reviewable && t.classified) ||
             (t.reviewed && size(t.items) == 0 && !(t.approved && fixable)) ||
             (t.reviewed && size(t.items) > 0 &&
              (int(t.round) >= 6 ||
               (!fixable &&
                !(type(t.leaseExpiresAt) == string &&
                  t.leaseExpiresAt.matches('^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z$') &&
                  t.leaseExpiresAt > input.at)))))) ||
           (t.classified && (!t.checksDone || !t.reviewed) &&
            !(type(t.classifiedAt) == string &&
              t.classifiedAt.matches('^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z$') &&
              t.classifiedAt >= string(timestamp(input.at) - duration('6h')))))))
      timeout: 15m
      agent:
        agentRef:
          name: pr-driver-post
        message: >-
          On pull request ${{ input.pr }} in ${{ input.repo }}, write a summary of the
          reviews, the resolved threads, the checks and the items still open in the JSON
          data below in the driver's state comment. Set its end-state head to the head in
          the data and its settled flag to the settled value in the data, remove the labels
          pr-driver/working and pr-driver/merge-ready, and add the label
          pr-driver/ready-for-person.
        data:
          headSha: ${{ steps.triage.output.data.headSha }}
          items: ${{ steps.triage.output.data.items }}
          settled: ${{ steps.triage.output.data.checksDone && steps.triage.output.data.reviewed }}
    - name: handout
      if: >-
        cel.bind(t, steps.triage.output.data,
          !t.fork && t.reviewable && t.classified && t.checksDone && t.reviewed &&
          size(t.items) > 0 && int(t.round) < 6 &&
          (t.mergeClass in ['auto', 'after-review'] ||
           (type(t.leaseExpiresAt) == string &&
            t.leaseExpiresAt.matches('^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z$') &&
            t.leaseExpiresAt > input.at)))
      timeout: 15m
      agent:
        agentRef:
          name: pr-driver-post
        message: >-
          In the driver's state comment on pull request ${{ input.pr }} in
          ${{ input.repo }}, record round ${{ int(steps.triage.output.data.round) + 1 }},
          the head, the items as a checklist and who holds the round, all from the JSON
          data below, and set the end-state head to "". Remove the labels
          pr-driver/merge-ready and pr-driver/ready-for-person, and add the label
          pr-driver/working.
        data:
          headSha: ${{ steps.triage.output.data.headSha }}
          items: ${{ steps.triage.output.data.items }}
          holder: "${{ cel.bind(t, steps.triage.output.data, type(t.leaseExpiresAt) == string && t.leaseExpiresAt.matches('^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z$') && t.leaseExpiresAt > input.at) ? 'owner session ' + steps.triage.output.data.leaseSession : 'fixer' }}"
    - name: owner_push
      if: >-
        steps.handout.status == 'succeeded' &&
        cel.bind(t, steps.triage.output.data,
          type(t.leaseExpiresAt) == string &&
          t.leaseExpiresAt.matches('^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])T([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9]Z$') &&
          t.leaseExpiresAt > input.at)
      # timeout is a fixed duration, not a template.
      timeout: 2h
      waitEvent:
        sourceRef:
          name: github
        correlation:
          key: pr
          value: ${{ input.repo + '#' + string(int(input.pr)) }}
        # Only a push on top of the head the work list was for.
        filter: >-
          event.type == 'pull_request.synchronize' &&
          event.data.before == steps.triage.output.data.headSha
        onTimeout: continue
    - name: fix
      if: >-
        steps.handout.status == 'succeeded' && steps.triage.output.data.classified &&
        steps.triage.output.data.mergeClass in ['auto', 'after-review'] &&
        (steps.owner_push.status == 'skipped' || steps.owner_push.status == 'timed_out')
      timeout: 2h
      retry:
        maxAttempts: 2
      agent:
        agentRef:
          name: pr-fixer
        message: >-
          Fix the items in the JSON data below on pull request ${{ input.pr }} in
          ${{ input.repo }}. Commit with the commit tool. Set expectedHeadOid to the head
          in the data for your first commit, and to your previous commit after that. If a
          commit fails because the head moved, stop. After your last commit, reply on each
          review thread your commits address and resolve it with the resolve tool.
        data:
          headSha: ${{ steps.triage.output.data.headSha }}
          items: ${{ steps.triage.output.data.items }}
        policy: maintainers
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-driver-start
  namespace: kagent
spec:
  workflowRef:
    name: pr-driver
  sources:
    - eventSourceRef:
        name: pr-driver
  # pr is a JSON number with no fraction. at is a real UTC time like 2026-12-08T12:00:00Z:
  # timestamp() fails on any other value, and a filter that fails matches nothing.
  filter: >-
    event.type == 'pr.drive' && has(event.data.repo) && has(event.data.pr) &&
    has(event.data.at) && event.data.repo in ['acme/app', 'acme/api'] &&
    type(event.data.pr) == double && event.data.pr >= 1.0 &&
    event.data.pr < 1000000000.0 && math.trunc(event.data.pr) == event.data.pr &&
    type(event.data.at) == string &&
    event.data.at.matches('^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z$') &&
    timestamp(event.data.at) > timestamp('2000-01-01T00:00:00Z')
  input:
    repo: ${{ event.data.repo }}
    pr: ${{ int(event.data.pr) }}
    at: ${{ event.data.at }}
  concurrency:
    group: pr-driver
    key: ${{ event.data.repo + '#' + string(int(event.data.pr)) }}
    policy: queue
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-driver-review
  namespace: kagent
spec:
  workflowRef:
    name: pr-driver
  sources:
    - eventSourceRef:
        name: github
  # Listed same-repository pull requests only. Any review event counts for a review by the
  # reviewer. A new review or review comment also counts from an author whose association
  # is OWNER, MEMBER or COLLABORATOR. A thread event has no author_association, so any
  # sender but the two Apps counts.
  filter: >-
    event.data.repository.full_name in ['acme/app', 'acme/api'] &&
    event.type in ['pull_request_review.submitted', 'pull_request_review.edited',
      'pull_request_review.dismissed', 'pull_request_review_comment.created',
      'pull_request_review_thread.resolved', 'pull_request_review_thread.unresolved'] &&
    !(event.data.sender.login in ['pr-driver[bot]', 'pr-fixer[bot]']) &&
    type(event.data.pull_request.head.repo) == map &&
    event.data.pull_request.head.repo.full_name == event.data.repository.full_name &&
    (has(event.data.thread) ||
     cel.bind(a, has(event.data.review) ? event.data.review : event.data.comment,
       a.user.login == 'kagent-reviewer[bot]' ||
       (event.type in ['pull_request_review.submitted', 'pull_request_review_comment.created'] &&
        a.author_association in ['OWNER', 'MEMBER', 'COLLABORATOR'])))
  input:
    repo: ${{ event.data.repository.full_name }}
    pr: ${{ int(event.data.pull_request.number) }}
    # An edited or dismissed review keeps its submitted_at, and a thread event has no time
    # of its own, so both use the pull request's updated_at.
    at: "${{ event.type == 'pull_request_review.submitted' ? event.data.review.submitted_at : has(event.data.comment) ? event.data.comment.created_at : event.data.pull_request.updated_at }}"
  concurrency:
    group: pr-driver
    key: ${{ event.data.repository.full_name + '#' + string(int(event.data.pull_request.number)) }}
    policy: queue
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-driver-ci
  namespace: kagent
spec:
  workflowRef:
    name: pr-driver
  sources:
    - eventSourceRef:
        name: github
  filter: >-
    event.type == 'check_suite.completed' &&
    event.data.repository.full_name in ['acme/app', 'acme/api'] &&
    size(event.data.check_suite.pull_requests) > 0
  input:
    repo: ${{ event.data.repository.full_name }}
    pr: ${{ int(event.data.check_suite.pull_requests[0].number) }}
    at: ${{ event.data.check_suite.updated_at }}
  concurrency:
    group: pr-driver
    key: ${{ event.data.repository.full_name + '#' + string(int(event.data.check_suite.pull_requests[0].number)) }}
    policy: queue
---
apiVersion: kworkflow.dev/v1alpha1
kind: WorkflowTrigger
metadata:
  name: pr-driver-class
  namespace: kagent
spec:
  workflowRef:
    name: pr-driver
  sources:
    - eventSourceRef:
        name: github
  # The classifier's merge label can land after the first review or CI result. A label
  # anyone else sets starts no run.
  filter: >-
    event.type == 'pull_request.labeled' &&
    event.data.repository.full_name in ['acme/app', 'acme/api'] &&
    event.data.label.name.startsWith('merge/') &&
    event.data.sender.login == 'github-actions[bot]' &&
    type(event.data.pull_request.head.repo) == map &&
    event.data.pull_request.head.repo.full_name == event.data.repository.full_name
  input:
    repo: ${{ event.data.repository.full_name }}
    pr: ${{ int(event.data.pull_request.number) }}
    at: ${{ event.data.pull_request.updated_at }}
  concurrency:
    group: pr-driver
    key: ${{ event.data.repository.full_name + '#' + string(int(event.data.pull_request.number)) }}
    policy: queue
```

Notes on the sketch:

- A run that matches none of `merge_ready`, `for_person` and `handout` is the "nothing to
  do yet" branch. Every later step is skipped, and the run ends. So is a run whose outcome
  is the end state already recorded for its head, which `ended` and `endedOn` show.
- The work list goes in `data`, because review comments are untrusted.
  `examples/pr-review/workflow.yaml` sets the same pattern. An agent step with `data` on a
  `claude: {}` Harness fails today
  ([#358](https://github.com/jayaras/kagent-workflows/issues/358)), and
  [#359](https://github.com/jayaras/kagent-workflows/pull/359) fixes it by sending a
  harness agent one text part. The fixer needs #359.
- Agent replies are JSON, and JSON numbers arrive as doubles. So the sketch reads the
  round as `int(t.round)`. `t.round + 1` would fail, because CEL doesn't add a double and
  an int.
- The deadline subtracts 6 hours from `input.at` with `timestamp()` and `duration()`, and
  compares the result as a string with `classifiedAt`. For a UTC input with no fraction,
  `string()` writes the same form as GitHub. `string()` keeps an input's offset and
  fraction, and the string comparison is then off by them. The `pr-driver-start` filter
  admits only the plain UTC form. The GitHub triggers pass GitHub's own times, and a time from them that isn't
  RFC 3339 fails the run at `for_person`.
- `endedSettled` records whether CI had finished and the reviewer had reviewed the head
  when the post agent wrote the end state. A `pr-driver/ready-for-person` that went out
  earlier counts as unrecorded once both are done, so `for_person` runs once more and the
  summary gets the review. After that the flag is true, and the same outcome posts
  nothing.
- A lease time that isn't a string in the form the `matches()` call checks makes the
  lease test false. The test never fails the run, because `&&` stops at the first false
  operand. The `pr-driver-start` filter does call `timestamp()` on `at`, because a filter
  that fails matches nothing, so a `pr.drive` request with an impossible time starts no
  run.
- `pr` in a `pr.drive` request must be a whole JSON number. A string such as `"07"` or
  `"7 "` matches no trigger, so it can't add text to a message or start a second lane for
  the same pull request.
- Every trigger passes the pull request number through `int()` before it goes into a key or
  an input. A JSON number is a double, and `string()` writes a double of 1000000 or more
  in exponent form, such as `1e+06`. Without `int()`, a `pr.drive` request and a GitHub
  event for the same pull request would get different lane keys.
- The `merge_ready`, `for_person`, `handout` and `fix` conditions name the classes the
  fixer may work on, `auto` and `after-review`, and read the class only when `classified`
  is true. A missing, unknown or unconfirmed class goes to a person once CI has finished. The
  `pr-driver-class` trigger starts a run when the classifier's label lands, so a pull
  request that went to a person before it had a class gets routed again.
- `owner_push` subscribes when the run starts, because its correlation value reads only
  `input`. The mailbox also forwards pushes from up to 24 hours before, so the filter
  accepts only a push whose `before` is the head the work list was for.
- A conversation comment (`issue_comment`) needs one more trigger, because its pull
  request number is under `event.data.issue`. It filters on `author_association` as
  #218's `pr-reply` does.
- The fixer's step has a `policy`, because the Claude Code harness can ask a question. Its
  60-minute deadline is well under the step's 2-hour timeout, as rule 5 in the skill
  asks. An unanswered question fails the step and ends the round.
- `fix` retries once. A retry after a commit finds a new head, so its commit fails and it
  stops. The threads that the first attempt's commits address stay unresolved, so the
  next round hands them out again. When both attempts fail without a commit, the round is
  spent. The next event on
  the pull request starts a run that hands out the same items again, as a new round. When
  no event comes, the pull request keeps `pr-driver/working` until the owner pushes or
  someone sends `pr.drive`.
- Each post step has a 15-minute timeout. Without one, a step defaults to 144 hours, and
  a stuck post agent would hold the lane for that long.
- A triage reply that isn't JSON, or that leaves out a key, fails the run at the first
  `if` that reads the missing key, before anything acts. The next event tries again.

### Known limits of Option A

Option A keeps its state in pull request comments and passes it through a model. Rules in
a prompt can narrow these limits but can't close them, so the sketch doesn't try. Each
entry names what removes it.

| Limit | What it allows | What removes it |
|---|---|---|
| The triage agent relays the lease, the round count, the merge class, its `pr-classify/diff` status and the status time, the approval, the review state and the end state | A comment that steers the agent can extend a lease, reset the round count, report the wrong class, report an approval, or report a status time that makes a review overdue early or late. A wrong class or a false approval changes only the driver's label, because a merger recomputes the class and `would-merge` itself. A wrong class can also let the fixer work a `human` pull request. | Tool steps ([#190](https://github.com/jayaras/kagent-workflows/issues/190)) that read the lease, the labels and the reviews without a model, or Option B for the round count |
| The triage agent applies the author rules to the state comment and the lease comment | A forged state comment or lease comment counts if the agent misreads its author | Tool steps (#190) that read the comment author from the API |
| The post agent writes the state comment | A steered post agent can write a wrong round count or end-state head | Tool steps (#190) that write the state, or Option B, which keeps it in the run |
| Nothing outside a model bounds the rounds | A reset round count lets rounds run past the cap. [#221](https://github.com/jayaras/kagent-workflows/issues/221) tracks a general bound on loops. | Tool steps (#190), or Option B, where `loop.maxIterations` is the cap |
| `author_association` stands in for write access | `COLLABORATOR` includes a collaborator with read access only, and `MEMBER` includes an organization member with no access to the repository. Their reviews, threads and lease comments count. | A tool step (#190) that reads the author's permission on the repository |
| The `pr.drive` sender chooses `at` | Any holder of the shared key can send a time in the past, so a lapsed lease tests fresh and the fixer waits 2 hours. A time far ahead makes a fresh lease test lapsed, so the fixer takes a round from the owner. A time far ahead also makes the head's review and CI overdue early, and a time in the past hides an overdue review or CI. Each costs one early or late `pr-driver/ready-for-person`. | `run.startedAt` (proposed), a run start time that expressions can read |
| A queued run compares the lease and the review deadline with the time of its event, and a thread event or an edited or dismissed review uses `pull_request.updated_at` | A lease that lapsed before the run started still tests fresh, which costs one `owner_push` wait. A review that was overdue when the run started can test not overdue. | `run.startedAt` (proposed) |
| The overdue checks run only when an event starts a run | A head whose review or CI never comes goes to a person at the first event more than 6 hours after the classifier's status. No event may come after that time, and the pull request waits until a comment, a thread or a `pr.drive` request starts a run. | Option B, where a `waitEvent` for the review and the CI results has a timeout |
| The `pr-classify/diff` status shows that the classifier ran on the head, not that it set the current label | Between someone setting a `merge/*` label by hand and the classifier's run that puts its own back, a run started by another event reads the hand-set class. A hand-set `merge/auto` can let the fixer work a `human` pull request for one round. | A tool step (#190) that reads who set the label, or a driver that computes the class from `.github/pr-classes.toml` itself |
| A lease day past the end of its month passes the time check | `2026-02-30` sorts between February 28 and March 1, so it grants no extra time | A tool step (#190) that parses the time |
| A `status` event starts no run | When an external CI system reports only commit statuses, a passing status that is the last thing an end state waits for starts nothing. The pull request reaches its end state at the next review, comment, thread, label, check suite or `pr.drive`. | Option B, where a `waitEvent` can wait on a `commit` key that also reads a `status` event's `sha` |
| The fixer resolves threads | Resolving is the fixer's claim that its commit addresses a thread. A thread resolved without a fix drops out of the work list, and only the reviewer's next review checks it. | Nothing in the driver. The reviewer's review of the new head is the check. |

### Known edge cases

Later reviews of this design record what they find in this list or as issues, not in more
review rounds. Each case below is known and has a low cost:

- **No CI deadline without a classifier status.** The CI deadline counts from the
  classifier's status. On a head that has none, a check that never completes leaves the
  pull request with no end state until a person acts. Most such heads are on pull
  requests that a workflow opened with its Actions token, and GitHub starts no Actions
  workflows for those either.
- **One summary rewrite per head.** The driver writes an early
  `pr-driver/ready-for-person` summary again once, when CI has finished and the reviewer
  has reviewed the head. A later review of the
  same head, such as an edited review, updates the summary only when it changes the
  outcome.
- **A review slower than the deadline.** The deadline covers the reviewer's timeouts and
  one queued review. A review held up longer, for example by an engine outage, still goes
  to a person at 6 hours, and the label moves again when the review lands.
- **A status time with a fraction or an offset.** The overdue check accepts only the plain
  UTC form, so a triage reply such as `2026-12-08T11:30:00.000Z` counts as overdue and
  sends the pull request to a person early. GitHub's API writes status times without a
  fraction or an offset.
- **An event time with a fraction.** `string()` keeps the fraction of `input.at`, so the
  string comparison can be off by less than a second.

## Option B: one long-lived run per pull request

The target is one run per pull request that loops until an end state. The run keeps the
round count in its own state rather than in a comment a model reads, and the fixer keeps
one session across rounds. Two engine features are missing.

### A `loop` step

A step that repeats its steps until a condition holds:

```yaml
# Proposed. None of loop, until, maxIterations, iterationTimeout or loop.* exists.
- name: rounds
  loop:
    maxIterations: 6
    # Read after each iteration.
    until: >-
      cel.bind(t, steps.triage.output.data,
        size(t.items) == 0 && t.checksDone && t.reviewed)
    iterationTimeout: 24h
    onMaxIterations: continue
    steps:
      - name: wait_signal
        waitEvent:
          sourceRef: {name: github}
          correlation: {key: pr, value: "${{ input.repo + '#' + string(int(input.pr)) }}"}
          filter: >-
            event.type == 'pull_request_review.submitted' ||
            event.type == 'check_suite.completed'
      - name: triage
        agent: {agentRef: {name: pr-triage}, message: "..."}
      - name: fix
        agent:
          agentRef: {name: pr-fixer}
          # Proposed: continue the session the previous iteration's fix step used.
          continueSession: ${{ loop.previous.fix.output.contextId }}
          message: "..."
# Writes the summary and the end-state label, after approval or the cap.
- name: finish
  agent: {agentRef: {name: pr-driver-post}, message: "..."}
```

| Field | Meaning |
|---|---|
| `loop.steps` | Leaf steps run in order each iteration, as in a `forEach` item |
| `loop.until` | A condition over this iteration's `steps`, read after the iteration. True ends the loop. |
| `loop.maxIterations` | Required. Bounds the loop, which is the round cap. |
| `loop.iterationTimeout` | Bounds one iteration from its start |
| `loop.onMaxIterations` | `fail`, the default, or `continue` with the loop's status `exhausted` |
| `loop.index`, `loop.previous` | In expressions inside the loop: the iteration number from 0, and the previous iteration's `steps` |

The loop ends when nothing is left to fix on a reviewed head, or at the round cap of 6.
`finish` then sets `pr-driver/merge-ready` or `pr-driver/ready-for-person` by Option A's
rules. The sketch's `until` leaves out Option A's other ways to a person: a head with no
review coming, an overdue review or CI, and a class the fixer doesn't work. Each needs its own term in
`until`. In Option B, the engine counts the iterations, so no model relays the count.

The run continues as new between iterations, carrying `input`, the loop index and the last
iteration's step outputs, so the history stays bounded however many rounds a pull request
takes. A `waitEvent` inside the loop whose value reads only `input` keeps its subscription
across iterations. A wait whose value reads `steps` subscribes at the step, and
[Waiting for events](runtime.md#waiting-for-events) describes the gap that leaves.

### Continuing an agent session

An agent step's output has `contextId` today, but no step can use it.
`Client.SendOpening` in `internal/kagent/client.go` sends a message with no `contextId`, so
every step and every retry opens a new session. The proposal adds `agent.continueSession`,
a template that renders a `contextId`. The opening then carries that `contextId`, and the
agent continues the earlier conversation.

Limits to settle in that work:

- kagent deletes a waiting session after `sessions.idleTtl`, 7 days by default.
  kagent-workflows keeps an agent step's wait under its own session budget,
  `--session-idle-budget`, which is `144h` (6 days) by default. A round that waits longer
  starts fresh, and the step needs a fallback for a session that is gone.
- The session must belong to the same agent and the same tenant invoker.
- A retry after `SessionLost` can't continue the lost session.
- Whether kagent continues a session from an A2A `contextId` on a new task, on every
  Harness kind, needs a test against kagent. The Claude Code harness stores a native
  continuation ID in its durable directory, which suggests it can.

### Recommendation

Build Option A first. It needs no engine change and shows where the round cap, the lease
and the fixer's prompt need work. Then propose `loop` and `continueSession` with Option A
as the case that motivates them, and move the driver to Option B when they land.

## The fixer

The fixer runs on kagent's Claude Code harness (`claude: {}`). A remote dev workspace is a
later alternative for repositories whose tests need more than the harness sandbox.

It needs:

- **A credential outside the sandbox.** A Harness's `env` takes literal values only in
  kagent at `558e3d7`, and secret-backed values are deferred. So the token can't reach the
  sandbox as an environment variable. It reaches GitHub through a `RemoteMCPServer` whose
  `headersFrom` Secret the egress gateway injects, as the reviewer's token does.
- **A token for its own App.** Give the fixer its own GitHub App, as
  [One App per role](github-access.md#one-app-per-role) says: Contents write, Pull
  requests write and Issues write, on the repositories it fixes. External Secrets
  Operator's `GithubAccessToken` generator mints its hourly token. Whether kagent rereads a
  rotated `headersFrom` Secret is an open question in #218.
- **A commit tool that checks the head.** The fixer commits through GraphQL
  `createCommitOnBranch` with `expectedHeadOid` set to the head that triage read. GitHub
  refuses the commit when the branch has moved, so an owner push and a fixer commit can't
  both land on the same head. A file-writing tool that calls the REST contents API has no
  such check. If the GitHub MCP server the fixer reaches has no tool that sets
  `expectedHeadOid`, the fixer's server adds one.
- **A tool that resolves threads.** After its last commit, the fixer replies on each
  thread its commits address and resolves it through GraphQL `resolveReviewThread`.
  Without it, a fixed thread stays open, and the pull request can't reach "ready to merge
  on its own" on the fixer path. Rounds would run until the cap.
- **A checkout, to run tests.** The harness image includes `git`. Whether the sandbox can
  clone the repository and run its tests depends on its network policy and on a clone
  credential, which has the same problem as the push token. Until that works, the fixer
  reads and writes files through the GitHub tools and relies on CI to test.

### What keeps the driver from merging

The fixer's App has Contents write and Pull requests write, so its token can merge a pull
request and submit an approving review. The post agent's token can approve too. A prompt
that says "don't merge" doesn't stop a model that a review comment steered. So each agent
gets an explicit tool list, and no list has a merge tool or a tool that submits a review:

| Agent | Tools | Left out |
|---|---|---|
| `pr-triage` | Read pull requests, reviews, review threads, checks, statuses, comments and labels | Every write |
| `pr-driver-post` | Create and edit an issue comment, add and remove a label | Merge, review, commit, every other write |
| `pr-fixer` | Read files and the pull request, the commit tool that sets `expectedHeadOid`, reply to a review thread, resolve a review thread | Merge, create or submit a review, branch and ref writes, file writes without a head check |

The tool names depend on the GitHub MCP server's version. Check each list against the
`RemoteMCPServer`'s `status.discoveredTools`.

`pr-triage` and `pr-driver-post` run on kagent's own runtime, which enforces the `tools`
list of an `MCPToolBinding`. The Claude Code harness doesn't. kagent at `558e3d7` exposes
the whole server to a `claude: {}` agent and reports the warning "does not support partial
tool selection". So the fixer's `RemoteMCPServer` must itself serve only the fixer's tools,
for example a gateway that filters the GitHub server's tools by name.

A tool list limits what the agent asks for. It doesn't limit the token. A repository needs
a ruleset or branch protection on its default branch, so that GitHub refuses a merge or a
push that skips the required checks and reviews. This repository has no branch protection,
as [Pull request labels and merging](../CONTRIBUTING.md#pull-request-labels-and-merging)
says, so don't run the fixer here until it has.

## Pull handoff over MCP

GitHub watching is the baseline. It needs nothing from the owner session's client beyond
GitHub access. A session that would rather ask kagent-workflows directly polls an MCP tool
on kagent-workflows' MCP server, the authoring server or one next to the inbox. It is the
same server that offers `drivePR`.

Today that is an ordinary tool, because clients such as Claude Code call tools but don't
call `events/poll`:

| Tool | Arguments | Result |
|---|---|---|
| `listHandoffs` (proposed) | Either `session`, the lease's session ID, or both `repo` and `pr`. Also `cursor`, from the last call. | `handoffs`, a list. `cursor`, for the next call. `truncated`, true when the server dropped handoffs older than the cursor. |

Each handoff has an `eventId`, the repository and pull request, the round, the head SHA the
work is for, the lease's expiry, and the work list. The driver records a handoff when it
hands a round to the owner, in the same step that posts the work list. A session that was
offline catches up from its cursor, and dedupes by `eventId`, because a handoff can arrive
twice.

The shape follows the poll mode of the MCP Events extension,
[SEP-3415](https://modelcontextprotocol.io/seps/3415-events-extension.md)
(`io.modelcontextprotocol/events`): a cursor, an `eventId` per occurrence and `truncated`
for a gap. So the server can later also advertise that extension with a `pr.handoff`
event type at little cost. The extension's push delivery, `events/stream`, can follow for
clients that hold a connection. Its webhook delivery doesn't suit a laptop, which has no
HTTPS endpoint.

As the extension says of events, treat a handoff with the same caution as a tool result,
and don't take receiving one as authorization to act. The session checks the pull request
on GitHub before it acts, and treats the work list as data.

Agent-to-agent hand-offs in
[#214](https://github.com/jayaras/kagent-workflows/issues/214) are the general case. The
proposed `listMyTasks` tool, a similar tool for a person's open tasks, is in
[Our MCP server](identity-and-auth.md#our-mcp-server-connectaccount-and-open-tasks).

## Security

- **One writer at a time.** The lease decides who works a round, and the lane runs one
  round per pull request at a time. The fixer commits with `expectedHeadOid`, so GitHub
  refuses its commit if the owner pushed after triage read the head.
- **Review comments are untrusted.** They are model output or text from anyone who can
  comment. The work list goes in `data`, never in `message`, as rule 3 in
  [the skill](../skills/kagent-workflows/SKILL.md#rules) says. That reduces prompt
  injection but doesn't prevent it. The review trigger accepts reviews and review comments
  only from the reviewer and from authors whose `author_association` is `OWNER`, `MEMBER`
  or `COLLABORATOR`. The triage agent leaves out threads that anyone else started, and
  lease comments from anyone else.
- **Model-relayed state.** In Option A, a model reads and writes the lease, the round
  count, the merge class, the approval and the end state.
  [Known limits of Option A](#known-limits-of-option-a) lists what that allows and what
  removes each limit.
- **Round cap.** The `handout` step records a round before the owner or the fixer starts,
  so a fixer that commits and then fails still uses up its round. In Option A, the count
  is model-relayed, as the known limits say.
- **Loops.** The review trigger drops events that the driver's and the fixer's Apps send.
  The CI trigger doesn't, and the round cap bounds the rounds that the fixer's pushes
  start.
- **The shared key.** Any holder can start a round on a listed repository, and can choose
  the time that the lease is compared with. A round can start the fixer on an `auto` or
  `after-review` pull request. Keep the list short, and rotate the key through `keys` in
  the source's Secret.
- **No approval by the driver.** No agent of the driver has a tool that submits a review,
  as [What keeps the driver from merging](#what-keeps-the-driver-from-merging) says.
  Even a review that the fixer's token submitted wouldn't count, because
  `pr_classify.py` counts only the latest review by `REVIEWER_LOGIN`. Keep the fixer's
  App apart from the reviewer's, and out of `CODEOWNERS`.
- **Separation of duties.** The owner or the fixer writes, the reviewer approves, and the
  merge class decides who merges, as
  [Separation of duties](github-access.md#separation-of-duties) lays out.

## Failure modes

| Failure | What happens |
|---|---|
| The owner holds a lease and never pushes | `owner_push` times out and the fixer takes the round on an `auto` or `after-review` pull request. On any other class, the round ends with no fix, and the pull request keeps `pr-driver/working`. With no push, no new CI result or review arrives. The next event on the pull request, such as a comment or a `pr.drive` request, starts a run that sends it to a person once the lease has lapsed. |
| The owner pushes while the fixer works | The fixer's commit fails on `expectedHeadOid`, and it stops. The next run triages the new head. |
| Reviews keep finding new issues | The round cap ends the driver in "ready for a person", with a summary of what's left |
| CI fails for a reason no code change fixes, such as a flaky runner | Each new event hands the same items out again, and the round cap limits the retries |
| The fixer fails twice without a commit | The round is spent. The next review, comment or CI result, a push, or a `pr.drive` request starts the next round. |
| The triage agent answers in prose | `data` is `{}`, and the first `if` that reads a missing key fails the run before anything acts. The next event retries. |
| The lease comment has a time in another form | The lease counts as absent. The fixer takes the round on an `auto` or `after-review` pull request, and any other goes to a person. |
| Events arrive faster than rounds finish | The lane keeps the newest waiting event, and each run reads the current state |
| Someone pushes after an end state | The next run removes the end-state label and drives the new head. `pr-driver/merge-ready` stays when the approval still covers the new head's diff. |
| A rebase leaves the diff unchanged | The reviewer doesn't review the new head, and the driver doesn't need it to, because the earlier review covers the same diff key. Once the classifier's status is on the new head and CI passes, the driver reaches the same end state on the new head. Until the status lands, a run removes `pr-driver/merge-ready`, and after CI it sets `pr-driver/ready-for-person`. |
| The reviewer won't review the head: a draft, more than 2000 changed lines, or `depth/none` | Once CI finishes, the pull request goes to a person. The driver takes it up again when a push or `ready_for_review` brings a head the reviewer reviews. |
| The classifier didn't run, as for a pull request that a workflow opened with its Actions token | No `pr-classify/diff` status or `depth/*` label lands, so no review comes. Once CI finishes, the pull request goes to a person. |
| The author is one the reviewer skips, such as a bot whose `author_association` is `NONE` | No review comes. Once CI finishes, the pull request goes to a person. |
| The review never comes: the reviewer's run fails, or its lane drops the event | The first run that starts more than 6 hours after the classifier's status on the head, with CI finished, sends the pull request to a person. With no event after that time, it waits for one. A review that lands later starts a run that routes the pull request again, or writes the summary again when the outcome is still `pr-driver/ready-for-person`. |
| A check never completes: it stays queued, waits for an environment approval, or has no runner | The first run that starts more than 6 hours after the classifier's status on the head sends the pull request to a person. When the check completes later, the run it starts routes the pull request again, or writes the summary again once the head is also reviewed. A head with no classifier status has no CI deadline, as [Known edge cases](#known-edge-cases) says. |
| The owner pushes but resolves its threads after the reviewer's review lands | The run that the review starts hands out the open threads as a new round, and the fixer may take items that are fixed already |
| A new thread, review, check result or `pr.drive` arrives after an end state, on the same head | The run triages again. A changed outcome hands out a round or moves the label. The same outcome posts nothing, except one rewrite of a `pr-driver/ready-for-person` summary written before CI finished and the reviewer reviewed the head. |
| External CI reports only commit statuses | A passing status starts no run, so the end state waits for the next other event on the pull request |
| The merge label is missing or lags a push | The driver reads the class as unknown until the classifier's `pr-classify/diff` status is on the head. Once CI finishes, the pull request goes to a person. When the label lands, the `pr-driver-class` trigger starts a run that routes it again, as does the review that the classifier's `depth/*` label starts. |
| The fixer's token expires mid-round | The commit fails and the step fails. The next event starts a new round. |
| A session lost across rounds in Option B | `continueSession` falls back to a new session with the context rebuilt from the pull request |

## Open questions

1. How long the lease should run, and whether a push by the owner renews it on its own.
2. Whether GitHub's hosted MCP server accepts App installation tokens for writes, an open
   question in #218.
3. Whether the Claude Code harness sandbox can clone a private repository and run its
   tests.
4. Whether kagent continues a session from an A2A `contextId` on every Harness kind.
5. Whether `drivePR` and `listHandoffs` belong on the authoring server or the inbox, and
   how that server authenticates the session.
6. Whether triage should use #219's small-model triage step, to share one agent.
7. Whether the driver should give up on a pull request after a deadline, not only a round
   count, and whether the engine should expose a run's start time for it.
   [When no review comes](#when-no-review-comes) already bounds the wait for one head's
   review and CI.

## Plan

1. **Triage and handback only.** Ship the triage agent, the post agent, the state comment,
   the labels, the lease comment, and the `pr.drive` request on a `direct` source. No
   fixer. Owner sessions read the work list on GitHub. Measure how often a lease lapses.
2. **The fixer.** Add the fixer App, its filtered `RemoteMCPServer`, the commit tool and
   the fixer agent on `claude: {}`, after #359 merges. Run it first on a repository with a
   ruleset on the default branch.
3. **Engine features.** Propose `loop` and `continueSession`, with Option A's round cap and
   fixer cost as the case. Move the driver to Option B when they land.
4. **MCP tools.** Add `drivePR` and `listHandoffs` to kagent-workflows' MCP server.
   Advertise the SEP-3415 extension once a client the owner sessions use supports it.

Related: [#214](https://github.com/jayaras/kagent-workflows/issues/214) agent-to-agent
hand-offs, [#218](https://github.com/jayaras/kagent-workflows/issues/218) code-review
agents, [#219](https://github.com/jayaras/kagent-workflows/issues/219) triage and
re-review limits, [#221](https://github.com/jayaras/kagent-workflows/issues/221) loop
detection, [#339](https://github.com/jayaras/kagent-workflows/issues/339) the PR
classification report, [#358](https://github.com/jayaras/kagent-workflows/issues/358) the
harness's one-text-part limit.
