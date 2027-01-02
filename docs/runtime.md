# How runs behave

Reference for schedules, JetStream and Kafka sources, `waitEvent`, cancelling a run, fan-out,
stages, calling another Workflow, reminders, the inbox list, starting a run through the API,
reading where a run is, messages to a run, and conversations with an agent. The designs behind
them are in [`wait-event.md`](wait-event.md) and
[`parallel-and-foreach.md`](parallel-and-foreach.md).

## Schedules

The controller turns each schedule source into one Temporal Schedule that it owns. A
reconcile rewrites the Schedule from the spec, which undoes edits made in Temporal directly.
Nothing watches Temporal, so such an edit lasts until the next reconcile. That comes with a
change to the trigger, its Workflow or its EventSource, a retry, a one-shot's recheck, a
controller restart, or the informer resync, about every 10 hours. While the trigger doesn't
compile, a reconcile only pauses its Schedules and leaves their action as it was.
Each tick starts a run named for its scheduled time, so one tick can't start two runs.

A Schedule's ID is `sched/<namespace>/<trigger>/<key>`, and its runs' IDs start with
`run/<namespace>/<trigger>/sched<key>`. The key is a hash of when the source fires: its
`at`, or its `cron` and `timeZone`. Reordering the sources keeps every Schedule, and
changing when a source fires replaces its Schedule. The controller deletes the Schedules it
no longer wants before it creates new ones. A trigger with two sources that share an `at`,
or a `cron` and `timeZone`, doesn't compile. The check compares the text, so a trigger
with `0 9 * * *` and no `timeZone` next to the same `cron` with `timeZone: UTC` compiles
and fires twice at 09:00 UTC.

- With `overlap: skip`, the default, Temporal drops a tick while the previous run is still
  running.
- `suspend: true` pauses the schedule. So does a trigger or workflow that stops compiling,
  and a live trigger on a Workflow that carries `kworkflow.dev/approval-gated` when the
  trigger's `kworkflow.dev/approved-workflow` annotation is missing, empty or names another
  version of it. So does a live trigger with a `kworkflow.dev/authored-by` label on a
  Workflow whose label differs or is missing. The gateway skips such a trigger for events
  too.
- A deleted Workflow pauses the schedule. When the controller can't read the Workflow, it sets
  `Compiled` to `Unknown`, leaves the schedule as it is, and tries again. The reason is
  `WorkflowReadRefused` when the API server refuses the read, as for a denied `get`. A
  refusal lasts until someone fixes it. The reason is `WorkflowReadFailed` for an error that can pass, such
  as a server error or a timeout. The message is the first error with that reason. A
  suspended trigger's schedule still pauses. Other edits to the trigger, such as setting
  `suspend` back to `false`, reach the schedule only once the read succeeds. Until then,
  `Scheduled` is `Unknown` with reason `NotApplied` for the new generation.
- The catch-up window is one minute, so a Temporal outage longer than that loses ticks
  instead of firing them late.
- A scheduled run's inputs can't see the fire time. The controller evaluates them when it
  reconciles the trigger, against `{type: schedule.tick, source: <trigger>, data: {cron:
  <cron>}}`, or `data: {at: <at>}` for a one-shot. A step that needs the time reads
  `run.scheduledTime`, a CEL timestamp that the run reads once from the
  `TemporalScheduledStartTime` search attribute Temporal sets on it. A run that no schedule
  started has no `run.scheduledTime`.

### One-shot schedules

A source with `at` becomes a Temporal Schedule whose only time is `at` in UTC, a 7-field
cron with the year. The cron names whole seconds, so an `at` with a fraction of a second fires at
the whole second before it. Temporal fires it once, and no later time matches it.

- The controller keeps the trigger and its schedule after the schedule fires. Deleting the
  trigger deletes the schedule.
- The trigger's `Fired` condition reports each `at`. It is `True` once Temporal has fired
  every one for its current `at`, with that time in the message. Until then it is `False`
  with reason `Waiting`, and the controller looks again one minute after the catch-up window
  ends, which gives Temporal time to record a run it was still starting.
  After an edit, if the controller can't read the new schedules from Temporal, for example
  because the edit doesn't compile or Temporal is down, it is `Unknown` with reason
  `NotChecked`.
- An `at` that is past when the controller creates its schedule never fires, even inside
  the catch-up window, because Temporal fires only times after the schedule exists. A
  trigger that is suspended or broken at `at` doesn't fire either. Two minutes after `at`,
  the controller marks it `Fired=False` with reason `Missed`. The compiler doesn't reject a
  past `at`, because the controller compiles the trigger on every reconcile, and a trigger
  that has fired would stop compiling.
- Changing `at` to a later time replaces its schedule, which fires at the new time. Until
  then `Fired` is `False` with reason `Waiting`.
- A fire counts only on the schedule for that `at`, so reordering or deleting other
  sources doesn't change it.

## How the gateway reads triggers

The gateway reads EventSources, WorkflowTriggers and Workflows from a watch cache, not from
the API server, for each event. The server starts listing all three kinds when it starts. Its
`/readyz` answers 503 until every list has loaded, so the Service routes no webhook to the pod before
then. The first webhook after a restart or rollout doesn't wait for the lists
(`TestReadyOnceTheTriggersAreListed` in `internal/gateway`). NATS and Kafka messages don't go
through the Service, so the first message after a restart can still wait for them. The
cache sees a change when the API server's watch delivers it. Nothing bounds that delay,
because after a watch breaks the gateway lists the objects again only after a backoff. Until
the cache sees a change, an event acts on what the cache last saw:

- A new EventSource answers 404, and a deleted one still takes events.
- A changed EventSource, including its `secretRef` or profile, still acts on its old spec.
- A new trigger starts no run, and the event can get `noMatch`.
- A suspended or deleted trigger still starts runs.
- A changed trigger still runs its old filter and inputs.
- A changed Workflow still runs its previous spec. When the cache doesn't hold the
  Workflow yet, the gateway reads it from the API server.

In direct mode, every trigger an agent writes carries the `kworkflow.dev/approved-workflow`
annotation, which pins it to an approved Workflow version. The authoring server writes it
empty, or with the applied version under auto-approve, and the worker sets it when a person
approves. When the
cache holds a pinned trigger that listens on the event's source, the gateway lists the
namespace's triggers from the API server for that event, and uses that list in place of the
cache's. So an approval, a rejection, a new apply that suspends the trigger, and a delete
take effect at the next event. If that list fails, the event gets a 503 and starts no run
(`TestAFailedPinnedReadFailsTheEvent`).

The gateway checks the cache to decide whether to list from the API server, so some changes
to pinned triggers still wait for the cache:

- The first pinned trigger on a source starts no run until the cache has it. With
  `--auto-approve`, the authoring server writes a trigger live and pinned, so its first
  events can get `noMatch`.
- A source added to a pinned trigger starts no run until the cache has the change, unless
  another pinned trigger already listens on that source.

The gateway reads a pinned trigger's Workflow from the cache when the cached one is the
version the pin names, and from the API server otherwise. A run starts only from the version
the pin names (`TestApprovalStateIsReadFromTheAPIServer` in `internal/gateway`). A live
pinned trigger whose Workflow was deleted still runs the approved version until the cache
sees the delete. `TestTriggersFollowTheInformer` shows an unpinned trigger that is created,
suspended, resumed and deleted.

## JetStream sources

The server consumes `nats` sources itself. Every 15 seconds it lists the EventSources in
`--event-namespaces` (`EVENT_NAMESPACES`), which the chart sets from `server.namespaces`. For
each `nats` source it runs one pull consumer with explicit acks, using the durable `consumer`
on `stream`, which the server creates or updates to match the spec. It restarts the consumer
when the spec changes or the source is deleted and recreated, and stops it when the source is
deleted.

Core NATS isn't supported. The CRD requires a stream, and the server never falls back to a
plain subscription.

The server writes each `nats` and `kafka` source's `Ready` condition when it tries to start
the source. It is `True` with reason `Consuming` once the source starts. It is `False` with
reason `SecretNotShared` when the credentials Secret's annotation doesn't list the source,
and `StartFailed` with the error otherwise. A source that fails to start is tried again on
the next pass. Each server pod writes the condition from its own try. While one pod can start the
source and another can't, the condition changes back and forth. When a source no longer needs a consumer, as when it is edited into a
`webhook` source, the server stops the consumer and removes `Ready`.

A `credentialsRef` Secret must list the source by name in its `kworkflow.dev/event-sources`
annotation, with names separated by commas, spaces or new lines. A name matches exactly,
case included, and there is no wildcard. The server sends the Secret's login to the server
the source names. Without this rule, anyone who may create an EventSource could point it at
a server they run and read the login of any Secret the server may read. See
[Tenancy](tenancy.md#credentials).

Each message goes through the same matching and durable start as an HTTP delivery, and the
server settles it the way it would answer an HTTP sender:

| Outcome | Message |
|---|---|
| `accepted`, `duplicate` or `noMatch` | Acked. |
| Temporal or Kubernetes is unavailable, or the dead-letter publish fails | Nak'd, and redelivered after 5 seconds for each delivery so far, at most one minute. |
| A malformed CloudEvent, or any other failure on delivery `maxDeliver` (default 5) that isn't an outage | Published to `deadLetterSubject` with `Kw-Error`, `Kw-Stream`, `Kw-Sequence` and `Kw-Subject` headers, then terminated. Without a dead-letter subject, the message is dropped. |

An outage is a call to Temporal or Kubernetes that can't connect, times out or is
throttled, as while Temporal restarts, or the server shutting down. A panic in the server counts as one
(test `TestAPanicOnAMessageRedeliversIt`). So does an expired, untrusted or wrong certificate on
the connection to Temporal, because someone can renew it within the hour
(test `TestARefusedCertificateIsAnOutage`). The server redelivers a message that fails that way until the delays between its deliveries add up to an hour, about 67 deliveries, and
it has had at least `maxDeliver` deliveries. Then it dead-letters the message.

A stream with a `MaxAge` deletes a message that waits too long. When the source has a
`deadLetterSubject`, the server checks the message's age on each delivery that fails in an
outage. If the next delivery would come after the message is half the `MaxAge` old, the
server dead-letters it then, even before delivery `maxDeliver`. So the server dead-letters a
message that is already that old on its first failed delivery, even in an outage of a few seconds
(test `TestJetStreamDeadLettersAnOldMessageOnItsFirstOutageFailure`). That is on purpose. Each
server pod handles one message at a time per source, so retries of an old message take time from the messages
that wait with it. The stream deletes those at their `MaxAge` too. You can send a dead letter again, but not
a deleted message. After the outage, publish each dead letter again to the subject in its `Kw-Subject` header.
When its `Kw-Error` is a timeout, look for the run first, because the start can still have reached Temporal.

Without a dead-letter subject, the server redelivers the message for the hour, and the stream
can delete it before then. The stream also deletes a message that reaches its `MaxAge` before
its first delivery, as in a long backlog. The server writes no dead letter for it. Give the
stream a `MaxAge` well over your longest outage plus the time to work through the backlog.

The server reads `MaxAge` from the stream's info. When the login may not read it, the server
logs a warning and dead-letters the message on delivery `maxDeliver`, as for any other
failure. A stream's `MaxMsgs`, `MaxBytes` or `MaxMsgsPerSubject` limit can also delete a
waiting message, and then the server writes no dead letter. So can a per-message TTL that
the publisher sets in a `Nats-TTL` header.

Any other failure, such as an event that would overfill a concurrency lane, fails the same
way on every delivery, so the server dead-letters it on delivery `maxDeliver`. So does an
event that runs out the gateway's 8 seconds after its expressions used up their 4-second
share. If the expressions had time left, as when a Kubernetes read was slow or hung, the
event is an outage.

A message body that is a structured CloudEvent (JSON with `specversion`) is read the way a
`direct` source reads it. Any other message becomes `{id: <stream>-<sequence>, type:
<subject>, source: <stream>, data: <body>}`, with the body parsed when it is JSON and kept as
a string otherwise. Bytes that are not UTF-8 become U+FFFD. `credentialsRef` names a Secret with a `creds` key that holds a `.creds`
file with a user JWT and that user's seed, or `username` and `password` keys. Besides
consuming, the login needs permission to publish to `$JS.API.STREAM.INFO.<stream>`, so the
server can read the stream's `MaxAge`. Without it, the server dead-letters an outage failure
on delivery `maxDeliver`.

Limits:

- Each server pod handles one message at a time per source. With two pods, which is the
  default, two messages are handled at once, so a later one can start its run first. With
  `server.replicas` at 1 this is rarer, but it still happens. A message that fails is delivered
  again after later ones, and a rollout runs two pods for a moment. A change to the source's
  spec is another exception. The server starts the new consumer at once, and it can take the next
  message while the old consumer still settles the message in hand.
- The gateway identifies a message without a CloudEvent ID by stream and sequence. After
  you delete and recreate a stream, the gateway can take a new message for a duplicate of
  an old one until Temporal's retention expires.
- Deleting a `nats` source leaves its durable consumer on the NATS server, so recreating the
  source resumes where it stopped. To start over, delete the consumer with the `nats` CLI.
- At shutdown, the server waits up to 8 seconds for the ack of the message in hand to reach
  NATS. When NATS can't take it by then, the server exits without it, and NATS delivers the
  message again once its 72-second ack wait runs out. When a `kafka` source has a commit in
  flight at shutdown, the server waits for that commit to return before the 8 seconds start.
- The server reads the credentials Secret again each time it logs in to NATS. When NATS
  rejects a login, as after a password change, the server logs the error and tries again
  every 2 seconds, so a changed Secret takes effect on the next try. NATS allows a login 2
  seconds, so the server waits at most 1 second for the Secret. When the read fails, takes
  longer, or finds no usable `creds` or `username` key, the server logs a warning and logs
  in with the credentials it last read. It never logs in without credentials.
- The server checks the annotation each time it reads the Secret. When a login finds the
  source no longer listed, the server logs a warning and logs in with the credentials it
  last read, to the same URL. Removing a source from the annotation stops it only when the
  EventSource's spec changes, the EventSource is deleted and recreated, or the server
  restarts.
- A source starts only once the server reads its Secret and NATS accepts the first login.
  The server waits at most 8 seconds for that first read. Until the source starts, the
  server logs the error and tries again every 15 seconds.
- A switch between a `creds` key and `username` and `password` keys takes effect only when
  the EventSource's spec changes or the server restarts.

## Kafka sources

The server consumes `kafka` sources itself, from the same list as the `nats` ones. For each
`kafka` source it joins the consumer group `group` on `topic`, with automatic commits off. A
new group starts at the earliest offset, and a known group resumes from its committed
offsets. The server restarts the consumer when the spec changes or the source is deleted and
recreated, and stops it when the source is deleted.

Each message goes through the same matching and durable start as an HTTP delivery. The server
commits a message's offset once the message is settled, and settles it the way it would
answer an HTTP sender:

| Outcome | Message |
|---|---|
| `accepted`, `duplicate` or `noMatch` | Committed. |
| Temporal or Kubernetes is unavailable, or the dead-letter produce fails | Not committed. The partition pauses and the same message is retried after 5 seconds for each attempt so far, at most one minute. Later messages on that partition wait for it. |
| A malformed CloudEvent, or any other failure on attempt `maxDeliver` (default 5) that isn't an outage | Produced to `deadLetterTopic` with the original key and headers, plus `kw-error`, `kw-topic`, `kw-partition` and `kw-offset` headers, then committed. Without a dead-letter topic, the message is dropped and committed. |

An outage is a call to Temporal or Kubernetes that can't connect, times out or is
throttled, or the server shutting down. A panic in the server counts as one, and so does an
expired, untrusted or wrong certificate on the connection to Temporal. The server retries a
message that fails that way until the delays
between its attempts add up to an hour, about 67 attempts, and it has had at least
`maxDeliver` attempts. Then the server dead-letters it. For that hour, the later messages on
its partition wait. The server counts the hour from the attempts and never reads the record
timestamp, so an old record gets the whole hour too.

Any other failure, such as an event that would overfill a concurrency lane, fails the same
way on every attempt, so the server dead-letters it on attempt `maxDeliver`. So does an
event that runs out the gateway's 8 seconds after its expressions used up their 4-second
share. If the expressions had time left, as when a Kubernetes read was slow or hung, the
event is an outage.

A message body that is a structured CloudEvent (JSON with `specversion`) is read the way a
`direct` source reads it. A binary-mode CloudEvent, with a `ce_specversion` header, takes
`id`, `source`, `type`, `subject` and `initiator` from its `ce_` headers and its data from the
body. Any other message becomes `{id: <topic>-<partition>-<offset>, type: <topic>, source:
<topic>, data: <body>}`. A body is parsed when it is JSON and kept as a string otherwise. Bytes that are not UTF-8 become U+FFFD.

`credentialsRef` names a Secret with `username` and `password` keys for SASL. Its
`kworkflow.dev/event-sources` annotation must list the source, as for `nats`. The mechanism
is `saslMechanism`, one of `SCRAM-SHA-512` (the default), `SCRAM-SHA-256` or `PLAIN`. `tls:
true` connects over TLS, verified against the system roots. Without `tls`, `PLAIN` sends the
password in clear text.

Limits:

- Each server pod handles one message at a time per source, across the partitions that it has. The
  pods share the partitions through the consumer group, so the order within a partition stays.
- The consumer reads committed records only, so a record from an aborted transaction, such
  as one a Kafka Streams or Debezium producer rolled back, starts no run.
- A source whose topic does not exist fails to start, and the server logs it on every pass.
- The CRD refuses a dead-letter topic equal to the source's topic, but not two sources that
  dead-letter into each other's topics. That loop resends a poison message forever.
- Attempts are counted in the server's memory. A restart or a rebalance starts the count of
  an unsettled message again, and with it the hour an outage failure is retried.
- The topic's retention, such as `retention.ms`, can delete a record and the records behind
  it while their partition waits out an outage. The server then writes no dead letter for
  them.
- A failed commit is only logged. The partition's next owner gets the message again and
  handles it as new. An accepted event comes back as a duplicate, and an unmatched one is
  unmatched again. A message that fails the same way on every attempt, such as a malformed
  CloudEvent, goes to the dead-letter topic a second time. The next owner retries a message
  dead-lettered after an hour of outage, and once the outage is over, it starts a run. That
  message then has both a dead letter and a run.
- The gateway identifies a message without a CloudEvent ID by topic, partition and offset.
  After you delete and recreate a topic, the gateway can take a new message for a duplicate
  of an old one until Temporal's retention expires.
- Deleting a `kafka` source leaves its group's offsets on the brokers, so recreating the
  source resumes where it stopped. To start over, delete the group or reset its offsets with
  the Kafka tools.
- There is no client certificate or custom CA. TLS trusts the system roots only.
- The server doesn't pick up a changed credentials Secret, or a source removed from its
  annotation, until the EventSource's spec changes, the EventSource is deleted and
  recreated, or the server restarts.

## Waiting for events

A `waitEvent` step pauses a run until an event with a matching correlation key arrives, such
as a CI result for the commit a review is about.

Each key value has a mailbox, an `EventMailbox_v1` workflow with ID
`mbx/<namespace>/<source>/<key>/<hash>`. The gateway delivers each event to the mailbox of
every key value it has, and a waiting run subscribes to its mailbox. Both use
Signal-With-Start, so the mailbox sees them in one order whichever comes first. The mailbox
keeps each event for the `retention` its source had when the event arrived, at most 24
hours, for runs that have not subscribed yet, and forwards it to each run that has. A new subscriber
gets everything that the mailbox holds, in one signal. A repeated Subscribe keeps the later of its
`Until` and the subscriber's, so a Subscribe that lands out of order with a shorter one does not
drop the subscriber before the last wait times out. A run
whose correlation value reads only `input` and `run` subscribes when it starts, so an event
that arrives during earlier steps waits for it. A correlation value that is empty or null fails the run (test
`TestExpressionErrorsNameTheField`).

```mermaid
flowchart LR
	dispatch["EventDispatch, started by the gateway"] -- "DeliverAll: Signal-With-Start event" --> mailbox["EventMailbox_v1 for one key value"]
	run["Run with a waitEvent step"] -- "Subscribe: Signal-With-Start subscribe" --> mailbox
	mailbox -- "kw-wait-event signal" --> run
	run -. "unsubscribe" .-> mailbox
```

The step ends once an event matches its `filter`, and returns every matching event that has arrived by
then, in the order they came. `output.events` lists them, and `output.event` is the first.
When the step was skipped, timed out or [ended on a message](stages.md#send-messages-to-one-agent), `output.events` is empty and there is no
`output.event`. Tests: `TestAWaitReturnsEveryEventThatWaits`,
`TestAFirstVisitTakesWhatTheMailboxHeldOnTheDevServer`.

GitHub sends a review and each of its line comments as separate events, within a second or so. A run that
already waits would take the first alone, and the others at the stage's next visit. With `collectFor: 30s`,
the wait goes on for 30 seconds after its first match and returns all that came. `collectFor` is at most 10
minutes, and off when you leave it out. The wait returns sooner when the step's `timeout` passes or it is
full. A message that ends the wait ends it at once, and the next visit returns the events. Inside a `parallel`
or `forEach`, the fan-out's timeout still cancels the wait. Test: `TestAWaitCollectsWhatComesCloseBehind`.

One visit returns at most 200 events, which is also the most that a `forEach` takes. The waits of a
Workflow share 768 KiB of event JSON equally, half of what [a rendered step](operations.md#large-payloads) may hold, and
in a `forEach` the items share the step's part. A visit returns its first event whatever its size. In a
stage, what doesn't fit comes at the next visits. In `steps` a wait has only one visit, so the run never
sees the rest. The worker logs `a wait returned as many events as it may`. Test:
`TestABurstOfEventsComesInParts`.

**Read all that came.** A wait's `now` and `asks` can read `arrived`, a list of every event that the run got for
the wait's key value, oldest first, in the form of `output.events`. It also has the events that the `filter` refused
and those that earlier visits returned. The run evaluates such a text before the wait begins and after each event or
batch of events, and the thread shows [what the run waits for now](stages.md#say-what-the-run-waits-for-now). Each
evaluation adds a text of up to 120 characters to the run's history, and `arrived` itself is never a step's output,
so the 768 KiB above don't bound it. A text that fails is empty and takes no event from the wait. While `now` fails,
the wait also shows no `asks` (`TestAWaitsTextThatFailsLosesNoEvent`). A visit with another key value reads only that
value's events (`TestAWaitsTextsReadOnlyTheirOwnKeysEvents`).

**Show events in the run's thread.** With `show`, a run's chat thread says what people wrote on the pull request,
also while an agent works and the run isn't at the wait:

```yaml
waitEvent:
  # sourceRef, correlation and filter as before
  show:
    filter: event.type.startsWith('issue_comment.') && event.data.sender.type == 'User'
    author: ${{ event.data.comment.user.login }}
    text: "${{ event.type == 'issue_comment.deleted' ? 'This comment was deleted.' : event.data.comment.body }}"
    link: ${{ event.data.comment.html_url }}
```

The fields are expressions, so `show` works with any source. The run evaluates them for each event with the wait's
key value. Which events the wait's own `filter` takes doesn't matter. The rest is the same for every Workflow:

- An event with an `author` is a message of its own, so that Slack tells people of it. Its `text` is Markdown, shown
  as a quote. A post is one Slack message, so a comment alone keeps about 2,000 characters and one that joins a post
  about 500, and a cut comment ends in "…". Characters count as Slack gets them, `<` as four, and a line break as six
  more, so a comment of short lines keeps fewer. A post has room for about 3,000 of them in all (`TestAPostIsOneMessage`
  draws it with the bridge's layout). Events with the same `group` make one post when nobody wrote them, such as failed checks. What one author
  writes with the same `group` joins that author's post for one minute after the post's first event, so that a review
  with 15 comments is one post. The Slack thread adds a later event of a post to the newest message of that post while no post of the thread and no message of
  a person came below it, and the event fits. Otherwise the event is a message of its own, because Slack tells nobody of an edit
  (`TestALaterCommentJoinsTheMessageAboveIt`). A later comment, and a comment by somebody else, is a post of its own. A post
  shows as many events as fit, at most 8, and says how many more there are, with a link to the first of them. The
  `text` of an event that the wait refuses is one line of 250 characters, as typed text. An event that no visit
  returned and that the run refuses when it ends keeps the length it had.
- A later event with the same `link` replaces the text of the one before it. So an edited comment changes its post.
- While a step that isn't a wait runs and no step has taken the event, its post says "I'll finish what I'm doing first,
  then I'll read this." For an event that nobody wrote it says "then I'll look at this." Once the event has sent the run
  to an agent's step, the post says "I'm reading your comment now.", or "I'm looking into it." when nobody wrote one of
  its events, until that step ends (`TestReadingIsOverWhenItsStepOrRunEnds`). The run then
  doesn't say a second time that it went back. A post that leaves the run's status, which keeps the latest ones, loses
  the line that promises to read it (`TestAPostThatLeavesTheListPromisesNothing`).
- A post says "(I'm not acting on this)" for an event that the wait refused or that no visit returned before the run ended.
  It says "(changed, and I have the text from before)" when the wait refused a change to an event that it
  returned, before or after the change came.
- Events show in the order in which they reach the run. Those that a source sends at the same moment, such as a
  review and its comments, can come in any order. When an edit or a deletion comes before its original, the thread
  keeps its text and not the original's, because the gateway accepted it later.
- A run that ends waits up to 30 seconds until it knows its last posts.
- `author` shows up to 40 characters. Have it come out empty for an event that no person wrote, such as a failed CI run, and
  the post names only the site of the `link`. The API server refuses a plain `""`, so write `${{ '' }}`.
- `text` shows up to 250 characters on one line of plain text, unless the event has an `author`. An empty `text`
  doesn't show.
- In an hour, a run makes at most 20 posts, and 5 that begin with a refused event. One more post counts the others.
  Strangers can't use up the room of the people whom the wait listens to.
- A thread shows events within seconds. After many signals it can take [up to 6
  minutes](#how-a-run-tells-its-chat-thread).
- No agent gets a shown event as a message, or when it reads the thread. A step gets events only from the wait.

`show` needs a run with a [Slack thread](slack.md). Without one, the run evaluates none of it. Everyone who can
read the channel or the run sees what `show` gives. A run subscribes when it first reaches a stage's wait, so events from before that show then, if the
mailbox still has them. Tests: `TestAnEventThatWaitsForTheAgent`, `TestStrangersDoNotFloodTheThread`,
`TestAChangedEventTakesItsPlace`, `TestAnEditCanComeBeforeTheRound`,
`TestADeletionOvertakesItsComment`, `TestARunEndsAlthoughItsShowsHang`, `TestAReviewShowsInTheRunsThread`,
`TestAReviewIsOneMessage`, `TestAPostSaysWhenTheRunReadsAComment`, `TestAPostWithManyCommentsLinksTheRest`.

**When an event didn't show in the thread.** Look for its ID in the worker's logs. The run logs `event for the run's
chat thread` with an `outcome`, which [the metrics table](operations.md#metrics) explains. With no such line, the run has
no thread, or the event didn't reach the run.

**When an event didn't wake a run.** Look for the event's ID in the worker's logs. The mailbox logs `event
forwarded` with the `run`. The run logs `event refused by the wait's filter` with the `step` and the
`visit`, once for each wait and event. The run's trace has the same as events on its span. With neither
line, the event had another key value, or came before the run subscribed and longer ago than `retention`.

A key that outlives one run, such as a branch, can hold events from before the run. To skip
them, compare a time in the event with `run.startedAt`, a CEL timestamp, as in
`timestamp(event.data.workflow_run.created_at) > run.startedAt`.

Event data rounds a whole number past 9007199254740991 (2^53 - 1), as JavaScript does. Two
such IDs can share a key, and then an event for one can end a wait for the other. When the
sender also gives the ID as text, build the key from that field.

Choose a high-cardinality key, such as a commit SHA or a ticket ID, not a repository name.
One event reaches at most 10 values of a key, and the gateway drops the rest with a warning.
A mailbox holds at most 100 events and 1 MB of event JSON and drops the event that expires
soonest first, so a key that many events share loses events before any run subscribes.

`temporal workflow cancel` on a mailbox changes nothing, because runs can still need its
events. It takes and forwards events as before, and completes when it holds no events and no
subscribers (`TestACancelledMailboxStillDelivers`). `temporal workflow terminate` ends it at
once and drops its events and subscribers. A run that waits on it gets no more events, so its
step times out.

In 0.28.0 and older, a cancelled mailbox failed its workflow tasks with `[TMPRL1101]`. It
recovers after an upgrade, unless an event or a subscription reached it after the cancel. Its
tasks can then fail with `[TMPRL1100]`, and you have to terminate it.

Upgrade the worker before writing `correlation` or `waitEvent`. An older worker fails a
`waitEvent` step and ignores deliveries.

## Concurrency keys

A trigger with `concurrency` keys its runs, so two events about one thing, such as a push
and a comment on one pull request, can't run at the same time. The gateway evaluates the
key after the trigger's inputs, under the same share of the event's budget, and a key that
fails, is empty or is over 1 KiB skips the trigger like a failed input.

Each key value has a lane, a `RunLane_v1` workflow with ID
`lane/<namespace>/<group>/<hash of the key>`. `EventDispatch` starts plain and keyed targets
alike with `StartRuns` activities, and `StartRuns` hands a keyed target to its lane by
Signal-With-Start instead of starting the run. The lane sees every event for the key in one
order. The lane starts a run with `StartLaneRun`, under the same workflow ID a plain target
gets, `run/<namespace>/<trigger>/<hash>`, so delivery dedupe and log queries don't change.
The activity starts the run and then describes the latest execution under that ID, and the
lane holds the key on what the description showed, never on whether the start went through.
A start whose reply was lost did start the run, so the activity's retry finds it running and
the lane holds the key. A run that already existed and had closed, because a source replayed
an old event, frees the key at once. The lane's start retries for five minutes, not the
dispatch's day. When every attempt fails, the lane can't tell whether the run exists, so it
holds the key for that run, counts the event `unconfirmed` and checks the run 30 seconds
later. A run Temporal shows running keeps the key until it closes. One it shows closed frees
the key. The lane reads an absent run as no attempt landing, which assumes that a request
lands within 30 seconds of its attempt's end, if at all. The lane starts the event again,
unless a newer event waits for the key, which supersedes it the way it would a waiting
event. When a superseded event's request lands later, its run overlaps the newer event's.
The lane tries for as long as the dispatch would have, `StartRuns`'s `ScheduleToClose` of 24
hours, in rounds of five minutes of attempts and a 30-second check. The day runs from the
lane's first start of the event, so an event that waited days behind a run gets the whole
day. The event counts as `unconfirmed` once, however many rounds follow. After the day the
lane abandons the event, logs it at ERROR and counts it `abandoned`, so a start that can
never succeed does not hold the key forever. The dispatch's retries still deliver the events
that were on their way to the lane. The lane repeats a check that fails every 15 minutes. A
start Temporal refuses therefore holds the key in rounds of five minutes and 30 seconds for
a day, and an outage holds it until 15 minutes after Temporal answers again.

The run's input names its lane, and the run signals the lane when it closes, however it
closed. The lane holds no activity slot while it waits, even for a run that waits days on a
person. The signal leaves the run one workflow task before Temporal records the close, so
the lane confirms the close before it starts the next run. A short `DescribeRun` activity
describes the latest execution under the run's ID, and the lane asks again each second, five
times at most, then once more 30 seconds later, until Temporal shows the run closed. The
lane also runs the check when a new event or start arrives for the key, before it applies the
policy. A run that `temporal workflow terminate` ended sends no signal, and this check frees its key
(`TestLaneAdmitsAnEventOnceItsRunWasTerminated`). Without a new event, the lane runs the check
15 minutes after the run started or after its last timed check, so an event that waited for a
terminated run starts then. The check keeps the key through `temporal workflow reset`, because the new execution is the
latest and still running. A close costs the lane one signal and one or two activities,
two in the recorded histories, because the first check ran before the close landed. Each
check costs one timer and one activity, about a hundred of each per day of waiting. The
lane continues as new with its state when Temporal suggests it. Once no run is in flight
and nothing waits, it stays open on one timer, with no activity slot, and completes 24
hours and 30 seconds after its last event. A namespace therefore holds one open
`RunLane_v1` for each key value with an event in the last day, so a key that renders
differently for every event, such as a comment ID, makes one lane per event. The run's
history has no parent, so a lane that ends or restarts can't affect a run.

`temporal workflow cancel` on a lane changes only how it ends. The lane keeps the key,
takes events and starts the one that waits as before, and completes as cancelled when it
would have completed, 24 hours and 30 seconds after its last event. It can't end sooner,
because a retried `StartRuns` can land until then, and a new lane would not know what this
one decided. A lane that continues as new in between carries the request to its next run,
which also completes as cancelled. `temporal workflow terminate` ends the lane at once and
forgets its decisions. The run it started continues without a lane, so the key's next
event starts a new lane whose run overlaps it, and a retried event the old lane skipped or
superseded runs.

Each keyed target reaches its lane whole, with the event and its Workflow, and Temporal
writes the signal to the lane's history when it arrives, before the lane can continue as
new. The gateway answers 503 to an event that would send one lane more than
`engine.LaneBurstBytes`, 2 MiB. The bound holds per event. Many such events that reach one
key together can still pass Temporal's 50 MB history limit, and Temporal then terminates the
lane, which loses its queued run. The worker's data converter pauses the SDK's deadlock
detector while it decodes, so a lane that decodes many signals in one workflow task doesn't
fail it. [Operations](operations.md#many-triggers-on-one-source) gives the
numbers.

A redelivered target is a duplicate the lane drops. It comes from a sender's retry, from a
retried `StartRuns` whose worker stopped before it recorded the start, or from a start that
succeeded on the server while `StartRuns` saw an error, such as a call that the attempt's
5-second margin cut off. The lane remembers each run it started, skipped or superseded for `StartRuns`'s
`ScheduleToClose` plus one attempt's `StartToClose`, across continue-as-new. It stays idle
for as long after its last event, and it forgets an event only at a wake with no event in
its signal buffer. Every retry of an event therefore reaches the lane that decided on it,
which still remembers it. A retry lands before the event's window ends. A lane that spent
longer than that in a start, a cancel or a check, or on a worker that was down, finds the
retry buffered when it wakes, and checks it before it forgets anything, even when its check
timer fired before the retry landed
(`TestLaneRemembersAnEventWhoseRetryWaitedBehindAFiredTimer`,
`TestReplayRetryBehindTimerAtShortLinger`). A retry can't come
later, because `StartRuns` has given up by then. A source that replays an event after its
window reaches a lane that has forgotten it, so the lane admits the replay as a new event.
A lane that has not woken since the window ended still remembers the event and drops the
replay as a duplicate. No second run starts from a replay the lane admits, because the run
ID is taken. `StartLaneRun` finds the closed run and frees the key. While another run is
in flight, though, the replay counts as the newest event. Under `queue` it supersedes
the event that waited, and under `replace` it cancels the running run. The memory holds
1024 runs at most. A key with more events than that in a day forgets its oldest early, and
the lane logs each one it forgets. While every wake finds a signal buffered, the lane
forgets nothing by age, and only this cap bounds the memory. Forgetting late is the safe
direction. The lane drops a replay from after the window as a duplicate, where forgetting
early would admit a retry as a new event. A target that reaches its key after the lane
completed starts a new lane, which knows nothing of the old one's runs.

```mermaid
flowchart LR
	dispatch["EventDispatch, started by the gateway"] -- "StartRuns: Signal-With-Start" --> lane["RunLane_v1 for one key value"]
	lane -- "StartLaneRun" --> run["Run"]
	run -- "run-closed signal" --> lane
	lane -- "DescribeRun, on the signal, on a new event and every 15 minutes" --> run
	lane -. "CancelRun, under replace" .-> run
```

While a run is in flight, the newest event's policy decides:

| Policy | While a run with the key is running |
|---|---|
| `queue` | The event waits and starts when the run closes. The lane keeps one waiting event per key, the newest, and drops the one it replaces. |
| `skip` | The event is dropped. |
| `replace` | The lane asks the running run to cancel and starts the event's run once it has closed. |

Policies mix per event. A `replace` event cancels a run that a `queue` trigger started, and
a `queue` event that follows waits for that cancel. Cancellation under `replace` is the same
as `temporal workflow cancel` on the run. An agent step cancels its kagent task, a human
task closes, a `waitEvent` step unsubscribes, and the run ends as `canceled`. A human task
that the cancel closes before a person decides writes no audit line. A task that times out
writes its line with `timedOut=true`, and one that a message closed writes `replied=true`
with the sender as `responder`. A person's decision that the inbox accepted before the
cancel stands. It gets its audit line, and the task returns it, but a cancelled run starts
nothing because of it and still ends `canceled`. The task waits up to 5 minutes for the line,
then closes without it and logs an error. The cancelled run waits for the task. So during an
audit outage, a cancelled agent step's kagent task stays paused up to 5 more minutes, and
under `replace` the lane's next run can start up to 5 minutes late. When a cancel fails, the
lane asks again 30 seconds later, then after twice as long each time up to its 15-minute check interval, or at its next signal if one comes
first, until one reaches the run or the run closes, whatever policy the events in between
bring. A `replace` event can arrive while the running run's start has had no answer. The
lane then waits for the check 30 seconds after the start gave up, because a cancel sent
before the start's request landed would find no run. When the check finds the run running,
the lane cancels it.

`group` defaults to the trigger's name when that is a DNS label. A name with a dot or over
63 bytes gets the name's label characters cut to 54 bytes, a hyphen and the first 8 hex
digits of the name's SHA-256, such as `pr-review-86a8a738` for `pr.review`. Triggers in one
namespace that name the same group share lanes, so two triggers that act on one pull
request take turns, as long as their keys render the same string for it. One event that
matches two triggers in a group sends two runs to one lane, and the second queues or skips
behind the first. An object with the `kworkflow.dev/authored-by` label shares lanes only with
objects of the same author. Its group is `<agent>/<group>` in the lane's ID, logs and metrics,
so an agent's trigger can't cancel, queue or skip the runs of a person's trigger or of another
agent's (`TestAnAgentsGroupIsItsOwn`). A trigger with a `schedule` source can't have `concurrency`, because a
tick has no event to key on and a schedule has `overlap`. The lane logs each event's
outcome and counts it under `kw_lane_events_total`.

The gateway's response lists a keyed run under `targets`, and `EventDispatch` under
`Started`, once the target has reached its lane. The run may not exist yet, and the lane may
skip or supersede it, which its log and `kw_lane_events_total` show.

A `duplicate` response lists the `targets` and `mailboxes` that the gateway's evaluation of
this delivery found, not the ones the first delivery started. The gateway matches triggers
and keys before Temporal rejects the second dispatch. When that evaluation finds no target
and no mailbox, the gateway answers `noMatch` without starting a dispatch, so a redelivery
can get `noMatch` instead of `duplicate`. The two evaluations differ when, for example, a
trigger or a correlation key changed, a trigger was suspended or deleted, or the gateway
skipped a trigger on the evaluation deadline. Then the response can name runs this event
never started, or leave out runs it did start.

### Runs that people and agents ask for

A Workflow's `allowedStarters.concurrencyKey` is a template over `input`. It puts the runs that
people start through the inbox and agents through `startRun` in lanes too. The lane's group is the
Workflow's name, or the label a trigger of that name would get. The runs share keys with a trigger
only when the trigger's `group` is the Workflow's name, which is the default for a trigger of that
name, and both keys render the same text. The trigger and the Workflow must also both carry the same
`kworkflow.dev/authored-by` label, or neither. Nothing checks that. With another group, a person's run and
a trigger's run about the same thing can overlap:

```yaml
# In the Workflow
allowedStarters:
  policies: [maintainers]
  concurrencyKey: ${{ input.repo + '#' + string(input.issue) }}
---
# In the trigger, where the Workflow is review-loop
concurrency:
  key: ${{ event.data.repository.full_name + '#' + string(event.data.issue.number) }}
  group: review-loop
  policy: skip
```

A start that finds the key taken starts nothing and gets the run that is open, whatever the
trigger's policy is, because a person who waits for an answer can't use a queue. An event that comes
while an asked-for run is open does what the trigger's policy says: `skip` drops it, `queue` starts
its run once the asked-for run has closed, and `replace` cancels the run that the person asked for.
Don't use `replace` on a trigger that shares keys with people whose work you want to keep. A key that
fails, is empty or is over 1 KiB gets 400. A run that a `workflow` step calls has no key.

The inbox hands the start to the lane and waits up to 10 seconds for the lane to decide, so it
needs a running worker. After that it answers 503, and the run can still start once a worker
runs. A retry with the same `id` finds it. A retry of a start that got `alreadyOpen` gets the same
answer for a day, even once that run has closed, because the lane remembers its decision. To start
the work after that, send another `id`. Test: `TestStartRun`.

## Cancelling a run

`POST /v1/runs/{namespace}/{id}/cancel`, without a body, asks a run to stop, for
[anyone who may send it a message](auth.md#who-may-stop-a-run). `id` is the run's workflow ID
without `run/<namespace>/`. The answer is 202 with the run's ID in `id`, also when the run is
already stopping. Then `alreadyStopping` is true if someone else asked first. Once the run has closed,
the answer is 409, but whoever stopped it gets the 202 again, so a client can repeat a request whose
answer it lost. A cancelled run can't be resumed. Cancelling a run
that [another run called](#calling-another-workflow) stops that run alone. The calling step fails, as
it does when a called run is cancelled any other way. Test: `TestCancelRun`.

A run that you cancel this way or with `temporal workflow cancel`, or that a lane cancels under
`replace`, ends `Canceled`, whatever its last step reported, and `kw_runs_total` counts it as
`canceled`. This includes a cancel that arrives after a step has timed out, failed or
succeeded, while the run is still open. `kw_steps_total` can still count that step as
`timed_out`, `failed` or `succeeded`. Test: `TestACancelledRunEndsCanceled`.

If the cancel arrives in the few milliseconds in which the worker closes a failed run, the worker's
log can still say `run failed`. [A count that comes twice](operations.md#a-count-that-comes-twice)
says why. Test: `TestARunWhoseLastTaskRunsAgainCountsOnce`.

From the cancel on, the run takes no messages, and the inbox answers 409. The messages it already
holds keep waiting, and [`waiting`](#where-a-run-is) lists them.

A cancel doesn't cut off an agent step's opening, because kagent may have created a task and
lost the reply. The step finishes the opening. If the opening failed, the step sends it again
for up to 5 minutes to find the task. It then tries to cancel the task for up to 2 minutes.
So while kagent is down, a cancelled run can stay open for the rest of the opening's time,
which is at most 15 minutes or the step's `timeout`, and 7 minutes more. If kagent stays down
until the step gives up, nothing cancels the task, and it runs until its agent ends it. A step with
attempts left [tries again to end it](#the-old-task-ends-first), unless the run was cancelled.

## What an agent step sends

An agent step opens its session with the step's `message`, then its `data` as a fenced JSON
block after a label that says the data is content to work on, not instructions. How the
message is split into parts depends on the kind of the Harness that the Agent's
`spec.harnessRef` names:

- `kagent`: two text parts, the message and then the labelled data. The ADK runtime searches
  the agent's memory with the first part and names the session from it, so the data affects
  neither.
- `claude`, `codex`, `byo` and any kind the worker doesn't know: one text part, the
  message, a blank line, then the labelled data. The claude and codex runtimes fail a task
  whose opening isn't exactly one text part.

The worker reads the Agent and its Harness before each send that carries a kagent token,
which the chart always sets up. A worker started without `--kagent-token-file` sends no
token when it calls an agent as itself, reads neither, and sends one part, so an agent on a
`kagent` Harness searches its memory with the data too. The worker logs a warning at start
when it has no token file.

The compiler rejects a blank `message`. A step whose message renders blank fails with
`ExpressionError` and sends nothing, even when it has `data`. The claude and codex runtimes
reject a blank prompt, and a `kagent` Harness agent would search its memory with the data
alone. A run that reached a blank step on a worker without this check doesn't run the
check for the rest of the run. The worker also refuses to send an opening whose message is
blank, so a blank step in such a run still fails with `ExpressionError` and sends nothing.

### When the last reply is lost

On a `claude` or `codex` Harness, kagent can lose the end of a long turn after the agent has
done its work ([kagent #3759](https://github.com/kagent-dev/kagent/issues/3759)). The task then
fails with the status message `Harness runtime execution failed`, and the session stays usable.
The step sends one more message to the same session. It says that the last reply was cut off,
and asks the agent to do only the work that is left and then send its complete final reply in
the form first asked for. That reply is the step's result, and `output.taskId` is the task that
gave it. Test: `TestALostReplyIsAskedForAgain`.

- kagent gives the same status message when the Harness breaks in the middle of the work, and
  when its failure message is blank or over 512 bytes. The step sends the message only when the
  task has an artifact, which shows that the agent started, not that it finished. Any other
  failed task fails the step at once, a session that the Harness abandoned included. Tests:
  `TestOnlyALostReplyIsAskedForAgain`, `TestAnyArtifactShowsTheAgentStarted`.
- The agent can use its tools in the second task. Only the wording of the message asks it not to
  repeat work, so an agent may still repeat a side effect, such as a comment, even in a step
  without `retry`. Make such work safe to repeat, or put it behind a tool approval.
- A tool approval or question during the second task goes to a person under the step's policy,
  as in the first. Test: `TestAToolApprovalInTheFollowUpReachesAPerson`.
- Each attempt sends the message once, within the step's `timeout`, and it doesn't count toward
  `retry.maxAttempts`. When the second task fails too, or its reply is blank, the attempt fails
  with that task's error, which decides whether `retry` starts a new session. Tests:
  `TestAFailedFollowUpFailsTheStepWithItsOwnError`, `TestEachAttemptMayAskForItsLostReplyOnce`.
- With no time left, the step sends nothing and fails with `StepTimedOut`. Test:
  `TestALostReplyWithNoTimeLeftSendsNothing`.
- The message has a fixed ID, so a worker that restarts while it sends gets the same task
  back. Test: `TestACrashDuringTheFollowUpSendsItOnce`.

### When the step tries again

An agent step with `retry.maxAttempts` starts its agent again in a new session when an attempt
fails. A model or a kagent that is down needs time to come back, so the step waits first:

| After failed attempt | The step waits |
|---|---|
| 1 | 7.5 to 10 seconds |
| 2 | 22.5 to 30 seconds |
| 3 | 45 seconds to 1 minute |
| 4 | 1.5 to 2 minutes |
| 5 and later | 3.75 to 5 minutes |

The run, the step and the attempt decide the time in that range, so runs that fail together don't all
come back together. Tests: `TestEachAttemptWaitsLongerThanTheOneBefore`, `TestRunsThatFailTogetherComeBackApart`.
With `maxAttempts: 3`, the waits add up to 40 seconds at most. That is enough for a short failure and
not for a long outage.

- `OutputTooLarge` is tried again at once, because the agent worked and only its answer was too long.
  Test: `TestAnAnswerThatIsTooLargeIsTriedAgainAtOnce`.
- A failure that every attempt would repeat uses no other attempt: a wrong expression, a step that
  has no policy for its agent's question, a rejection, or a person's missed deadline. Test:
  `TestConfigurationFailuresDoNotBurnAttempts`.
- Any other failure, such as a kagent that can't be reached, takes the next attempt too, unless its
  error is marked non-retryable. Tests: `TestAStepOutlivesAnOutageOfKagent`, `TestAnUnlistedFailureTriesAgain`.
- Each attempt has the step's whole `timeout`, and a wait doesn't count toward it. The `timeout` of a
  `parallel`, a `forEach` or a `workflow` step does include the waits of the steps in it. When the
  next attempt couldn't start before that `timeout`, the step fails at once with the agent's error.
  Tests: `TestAWaitThatNoAttemptCanFollowEndsTheStep`,
  `TestACalledRunInAParallelWaitsNoLongerThanTheParallel`.
- Only the branch or item that failed waits. An item that waits still counts toward the `forEach`'s
  `concurrency`. Test: `TestOnlyTheFailedItemWaits`.
- Stopping the run ends the wait. Test: `TestACancelEndsTheWaitForTheNextAttempt`.
- A message that the failed attempt had, or that comes during the wait, goes to the next agent that
  starts. That is the next attempt, unless another branch or item starts an agent first. Test:
  `TestAMessageDuringTheWaitGoesToTheNextAttempt`.

[The steps of a run](#the-steps-of-a-run) show the wait as `retries`.

#### The old task ends first

Two attempts of a step don't have agents at work at the same time. Two such agents could push to one repository.
A failed attempt cancels its kagent task. When kagent didn't confirm that the task is over, as in an outage,
the next attempt ends the task before it starts its agent. If kagent took the opening and its reply was lost,
nobody knows the task's ID. Then the attempt sends that opening again, and kagent answers with the task.
A [refusal](operations.md#opening-refused) such as HTTP 401 doesn't prove that there is no task, because a proxy can send it after
kagent took the opening. While kagent also refuses the repeated opening, the attempts start no agent, and the step
fails with `OpeningRefused`. Tests: `TestARetryEndsTheTaskTheLastAttemptLeft`, `TestARefusalDoesNotHideATask`,
`TestAStepThatKagentRefusesStartsNoAgent`.

- **How long.** The attempt tries for about 8 minutes. If kagent still doesn't say that the task is over, the attempt
  fails with `AgentFailed` and starts no agent. The attempt after it goes on with the same task. After the last
  one, the step fails with `the last attempt's agent may still be at work`. The task then runs until its agent
  ends it, so cancel it in kagent. Test: `TestATryWaitsWhileTheOldTaskCannotBeEnded`.
- **What people see.** The thread says "Making sure the last agent has stopped", and
  [the steps of the run](#the-steps-of-a-run) have `ending`. The worker logs the outcome and counts it in
  [`kw_agent_last_tasks_total`](operations.md#metrics). A message
  that comes in this time waits for the next agent. The attempt's `timeout` starts when its own agent does.
  The `timeout` of a `parallel`, a `forEach` or a `workflow` step around it goes on.
- **A stop.** The run starts no other agent. It ends once the task is over or the 8 minutes are up.
  Test: `TestAStopWhileATryEndsTheOldTask`.
- **A turn for [messages](#a-message-while-an-agent-works) that failed.** The step tries once, for about 8 minutes, to end that
  turn's task before it goes on. If kagent doesn't confirm the end, the step fails with `AgentFailed`. Its output keeps the
  result it had. Tests: `TestAFailedTurnForMessagesEndsItsTask`, `TestAStopDuringATurnForMessagesKeepsTheReply`.
- **An attempt that somebody terminated in Temporal.** Its workflow can't say what it left, so the next attempt sends its
  opening again to find the task, and checks whether it had asked the agent to
  [finish a lost reply](#when-the-last-reply-is-lost). That can take 15 minutes more. If kagent doesn't answer, the
  attempt fails, and the one after it looks again. Test: `TestARetryAfterATerminatedAttemptEndsItsTask`.
- **A task that waits for an answer.** When kagent didn't cancel the task, whatever the reason, and it still waits for an answer,
  the next attempt starts. The old agent isn't at work, and kworkflow sends it no answer anymore. Someone who answers it in
  kagent itself sets it to work again. A [locked session](operations.md#locked-sessions) needs this, because kagent can't cancel its task. Test: `TestLockedSessionIsRetriedInANewSession`.

What kworkflow can't rule out: a program that the old agent started can run on in the sandbox after the cancel, as
after [an interrupt](#interrupt-an-agent). And when kagent never got the old opening, sending it again creates a task. Its
agent may do some work before the cancel reaches it, but not beside the next attempt's.

### When the agent asks a question

An agent that pauses with a question or a tool approval opens a task for the people of the step's
`policy`. With `askFirst`, the question goes to the agent of an earlier step first. A person gets it only
when that agent gives no answer:

```yaml
plan:
  description: Write the plan
  agent:
    agentRef: {name: planner}
    message: Plan a fix for issue ${{ input.issue }}.
implement:
  description: Change the package
  agent:
    agentRef: {name: coder}
    message: "Carry out this plan: ${{ steps.plan.output.text }}"
    policy: maintainers
    askFirst:
      step: plan
      timeout: 5m
```

The worker sends the question as a new turn in the kagent session of the latest success of `plan`. So
the planner still has the context in which it wrote the plan. The turn doesn't change the `output` or
report of `plan`, or its row in the run's checklist. The planner's session keeps the question, so a later
step that continues the session sees it.

The coder's answer starts with `The step "Write the plan" answered this, not a person:`.
kagent has no field for who answered. So when a question has choices, the coder gets that sentence and
then the choice, not the choice alone.

A person gets the question in the inbox and in Slack, as without `askFirst`, when:

- the named step hasn't succeeded in this run, because it was skipped, it failed, or the run took another
  path;
- the agent's reply isn't one JSON object with an `answer`, the answer is blank, or it isn't one of the question's
  choices;
- the agent fails, its session is gone, or it asks a question or needs a tool approval itself. The worker
  cancels that turn, and nobody sees its question;
- the answer takes longer than `timeout`, which is 5m by default. It is never longer than half of
  the time that the step has left, so the person has the other half;
- the attempt has asked three times, with its turns for [messages](#a-message-while-an-agent-works)
  counted. A retry of the step has three more;
- the agent that asks works in the same session, through `continueFrom`.

A tool approval always goes to a person (`TestAToolApprovalNeverGoesToAColleague`). One session takes one
turn at a time. When several items of a `forEach` ask the same agent, they take turns, and each waits up
to its own `timeout`. None waits more than 15 minutes for its turn, also with a longer `timeout`. Each
tries again 2, 4, 8 and 16 seconds after a refusal, and then every 30 seconds. So when many wait for one
agent, about one gets an answer every 30 seconds. The rate is lower when the agent's turns take longer
than that. In one measurement, 40 asked a busy agent at once. 10 got an answer within the default
`timeout` of 5 minutes, and a person got the other questions. A stop of the run ends each wait and cancels the turn that runs, and the waiting
questions start no turn (`TestAStopWhileAgentsWaitForAColleague`). A message that
is on its way to kagent at that moment can still start one, and the worker cancels it. When `timeout`
passes, a person gets the question at once, and the worker cancels the turn meanwhile
(`TestAnAgentOutOfTimeForAColleagueGoesToAPerson`). A restarted worker goes on with the open question and
doesn't ask it again. A message to the run waits until the agent has its answer and finishes its turn.
Tests: `TestWhoAnswersAnAgentsQuestion`, `TestColleagueAnswers`,
`TestAColleagueGetsThreeQuestionsAnAttempt`, `TestAgentsThatAskAtOnceTakeTurns`,
`TestAStopDuringAQuestionToAColleague`, `TestACrashDuringAQuestionToAColleague` and
`TestAMessageDuringAQuestionToAColleague`.

The compiler rejects `askFirst` on a step without a `policy`, and a `step` that isn't an agent step
that can finish before this one. It accepts an earlier step of the list, a stage with a path to this
one, an earlier step of the same branch or `forEach` item, and a step inside an earlier `parallel`.
A question adds nothing to the run's own history, so it doesn't count toward the [budget for stages](#stages). [What an agent's answer stands for](auth.md#what-an-agents-answer-stands-for) says
what to trust.

## Parallel and forEach

A `parallel` step runs 2 to 50 lists of steps at once. A `forEach` step runs one list of
steps per element of a list, at most `concurrency` at once (default 5, at most 50), and
refuses a list of more than 200 elements with `TooManyItems`. The steps inside are `agent`,
`approval`, `waitEvent` or `workflow`, so nesting is one level.

- With `onFailure: fail`, the default, the first failure cancels the rest and fails the step.
  With `continue`, the rest finish, and the failed ones read `failed`.
- When the step reaches its own `timeout`, it cancels what is running and starts nothing more.
  With `fail`, it fails with `StepTimedOut`. With `continue`, it reads `timed_out` and the run
  goes on. Finished items keep their results, the running ones read `timed_out`, and those
  that never started read `skipped`. An item that reads `timed_out` may still have done its
  work, so check before a later step repeats it.
  [When a fan-out times out](parallel-and-foreach.md#when-a-fan-out-times-out) has the details.
- A `forEach` outputs its items in list order, and the inbox shows each human task's item
  index.
- Without external storage, a list of items over 1.5 MiB fails with `InputTooLarge`, and
  every item's outputs stay in the history. 200 agent replies of 200 KB fit. A run whose
  history is [nearly full](operations.md#large-payloads) starts fewer items at once, and fails with
  `RunTooLarge` when not even one fits. For more, turn on
  [external storage](operations.md#large-payloads) or ask for short replies.
- A run sends Temporal up to about 1.9 MiB at once, because one write to a history holds at most 4 MiB and
  includes the replies and events that came meanwhile. A message or a call's input counts twice, once when it
  renders and once when its agent or call starts. An approval's title counts three times. The steps that don't fit
  wait for the next request, which takes about a second. On a dev server, 200 items at `concurrency: 50` took 2 s
  with messages of 7 KB and 7.5 s with 100 KB. When more than 2 MiB of replies and events come meanwhile, Temporal
  fails the workflow task and the worker repeats it. Tests: `TestAForEachsMessagesFitInARequest`,
  `TestLongMessagesAndRepliesFitInAWrite`, `TestAMessageAndEventsFitInAWrite`.

These caps hold per run. Across runs, the worker's `--max-concurrent-activities`
(`MAX_CONCURRENT_ACTIVITIES`, chart value `worker.maxConcurrentActivities`) caps the
activities that each worker pod runs at once, and so the calls to kagent in flight. With two
pods, the default, up to twice as many are in flight. Unset, it keeps the Temporal SDK's
default of 1000 per pod. It does not cap open kagent sessions, because an agent task
holds no slot between polls. A cap on sessions is on the [roadmap](../ROADMAP.md).

## Stages

A Workflow can set `start` and `stages` instead of `steps`, so a run can go back to an
earlier stage, for example from a review to the implementing agent
([#66](https://github.com/kworkflow-dev/kworkflow/issues/66)).

This section is the reference. [Stages](stages.md) is the guide to writing them, built on
[`examples/review-loop`](../examples/review-loop/).

A run starts at `start` and runs one stage at a time. It runs the stage's step, then takes
the first transition in the stage's `next` whose `when` is true, until a transition goes
to `end`. Then it renders `output` as a run of `steps` does. A stage's step can be any kind
of step. Its `description`, `if`, `timeout`, `maxAttempts`, `onReject`, `onTimeout` and `onFailure` work
as they do in `steps`. A stage whose `if` is false reads as `skipped`, and the run still
takes its `next`. So does a `parallel` or `forEach` stage with `onFailure: continue` that
times out, which reads as `timed_out`. One local activity picks each transition, so the
run's history records every choice. A visit adds one history event to what its step costs.

The run keeps only each stage's latest result, so a stage reads `steps.<stage>.status` and
`output` from the stage's last visit. A stage that hasn't run reads as `pending` with an
empty `output`. The inner steps of a `parallel` or `forEach` stage have results per visit,
so each visit starts without the last visit's. During a visit, a `parallel` step that hasn't
run yet reads as `pending`. After the visit, one that didn't run reads as `skipped`, as in
a run of `steps`.

On each visit, an agent stage opens a new kagent session with a new message ID, and an
approval stage opens a new human task. The IDs of a stage's child workflows, and the names
its waits subscribe under, end with `/v<n>`, its visit. A `waitEvent` stage subscribes when
the stage starts, for the stage's `timeout` and a day. A run that can come back to the stage keeps that
subscription, so an event that arrives between visits is there at the next one. The mailbox sends the
run each event once, and a visit adds the same number of history events whatever the mailbox holds
(`TestAReturnCostsTheSameWhateverTheMailboxHolds`). It still tests every
event that the run keeps. Each visit asks for the stage's `timeout` again. When
the run was away for longer than the subscription lasted, it gets what the mailbox still holds. A visit
with another correlation value drops the old subscription, and the end of the run drops them all. A stage
that no path leads back to unsubscribes when it ends.

A wait never takes an event that an earlier visit of the same wait took. Each visit tests the
events again that earlier visits refused, because the `filter` can read what other stages did
since. Different waits, in other stages or in another branch of the same `parallel`, can each take
one event, as in a run of `steps`.

While a run keeps a subscription, each event with that key is a signal to the run, also one that the `filter`
refuses. It costs the run about five history events in the wait, and fewer while an agent works. After
10,000 signals, Temporal takes no more for the run. The mailbox then drops the run, which hears of no other
event, so its wait ends at its `timeout`. Use a key that only the run's own events have. When strangers can send
such events, as on a public repository, leave theirs out of the key. An EventSource has no `filter`, but a key whose
expression gives an empty list reaches no mailbox (`TestAnEmptyListKeyReachesNoMailbox`):

```yaml
correlation:
  keys:
    pullRequest: "${{ event.data.sender.login in ['alice', 'bob'] ? [event.data.pull_request.number] : [] }}"
```

`stages` maps each stage's name to a step without `name`, up to 200 stages, plus:

- `next`, a list of 1 to 50 `{when, to}` transitions. The first whose `when` is true is
  taken. The last leaves `when` out, and only the last, so a stage always has a next stage.
  `to` names a stage, or `end` to end the run.
- `maxVisits`, from 1 to 50 and 10 by default, the times the stage may run in one run. A
  transition into a stage that has run `maxVisits` times fails the run with
  `MaxVisitsExceeded` and a reason that names the stage.

A stage's expressions can read `steps.<stage>.visits`. In a stage's own `if`, templates and
`next`, its `visits` counts the current visit, so it is 1 on the first. Another stage reads
the number of visits that have started, without those that
[a message caused](stages.md#send-messages-to-one-agent). [Visits and loop caps](stages.md#visits-and-loop-caps)
shows where to put a transition on `visits` so that a loop ends before `maxVisits` fails
the run.

`conversation.messagesTo` lists the only stages that take the run's messages. A message ends an open
approval or `waitEvent` stage with the status `replied`, and the run goes to the listed stage that started
last, without evaluating `next`. Any other stage finishes first. The human task decides between a message and
a decision that race. The compiler rejects `messagesTo` in a Workflow with `steps`.
[Send messages to one agent](stages.md#send-messages-to-one-agent) has the rest.

An agent step in a stage may set `continueFrom` to an agent stage with a path to it and the
same `agentRef`, to continue that stage's conversation. The step sends its message to the
session of the named stage's latest successful visit, with no `taskId`, and kagent starts
a new task in that session. The agent sees the session's earlier turns, and the new task's
artifacts hold only its own reply. Its message ID is the attempt's own, so a resent message
returns the same task, even while it runs. The step sends as the identity that opened the
session, which is the namespace's invoker or the worker. A skipped visit leaves the
stage's session as it was, so a later visit continues it. When the named stage has no successful
visit yet, the step opens a new session. A retry of the step, under `retry.maxAttempts`,
opens a new session too, and later visits continue that one. `output.continued` is true
when the visit continued.

Calls by hand to kagent v1.1.0 showed how it answers a continuation:

- A session with another turn still running refuses it with `KAGENT_TURN_ACTIVE` and stores nothing.
  The step waits and sends it again, after 2 seconds at first and every 30 seconds at the longest,
  within the time an opening has. A stop of the run ends the wait, and the step then starts no turn
  (`TestAStepThatWaitsForABusySession`). The worker treats `KAGENT_SEND_NOT_ACCEPTED` the same way.
  An opening has 15 minutes, or less when the step's `timeout` ends first. When the session stays
  busy for the 15 minutes, the attempt fails with `SessionBusy`. When the `timeout` ends first, it
  fails with `StepTimedOut`, and the failure ends with kagent's refusal. `retry.maxAttempts` retries
  both in a new session. When time ran out before kagent answered the last send, kagent may have
  started a turn for it. The worker then sends the message again to find that turn, and cancels it.
  If kagent never got the last send and the session is free by then, the message starts a turn, and
  the worker cancels that turn too.
- A session whose last turn failed or was cancelled takes the next turn.
- A session that is gone, expired after its idle TTL or deleted, gives `TASK_NOT_FOUND`.
  So does a session another identity opened. With `onMissing: fresh`, the default, the
  step logs it and opens a new session with a new message ID, and `output.continued` is
  false. With `onMissing: fail`, the step fails with `ConversationLost`, which isn't
  retried. A worker that changes the identity it calls kagent as, for example by turning
  on tenancy, starts each loop's conversation over under `fresh`.
- A `contextId` that isn't a session ID fails the step, and the step isn't retried.

The compiler checks the graph:

- the workflow sets `steps` or `stages`;
- every `to` names a stage or `end`, and no stage is named `end`;
- every stage is reachable from `start`, and `end` is reachable from every stage;
- every transition before the last has a `when`. The CRD rejects a `when` on the last one,
  and an empty `when` on any;
- a stage's expressions, its `next[].when` included, read `steps.<name>` only for the stage
  itself and the stages with a path to it;
- stage names are unique with every step name inside them;
- the history a run's stages may write is at most 8,000 events, which keeps it under
  Temporal's 10,240-event warning. The compiler counts 40 events for each step of a stage
  on each visit, up to the stage's `maxVisits`, and for an agent step 40 for each attempt
  its `retry.maxAttempts` allows. A `forEach` stage counts each step 200 times per visit,
  once for each item it may run. One visit of a one-step `forEach` stage is the whole
  8,000, so a `forEach` stage compiles only as the one stage of its workflow, with one
  step, `maxVisits: 1` and no retry on its agent step.

## Calling another Workflow

A `workflow` step starts a run of another Workflow in the same namespace, waits for it to end
and reads its `output`. It works wherever an `agent` step does: in `steps`, as a stage, in a
`parallel` branch and in a `forEach` body. [`examples/refactor`](../examples/refactor/) uses it
twice, once for each wave of a refactor and once for each repository in a wave.

```yaml
# In the calling Workflow, refactor-wave
- name: change
  timeout: 336h
  workflow:
    workflowRef: {name: change-repo}
    input:
      repo: ${{ item.repo }}
    onFailure: continue
---
# In the called Workflow, change-repo
allowedStarters:
  workflows: [refactor-wave]
```

The called Workflow must list the caller by name. [Who may call a
Workflow](auth.md#who-may-call-a-workflow) lists every check, and what listing a caller trusts.

The called run is an ordinary run. It has its own ID,
`run/<namespace>/<called Workflow>/call<hash>`, and its own history, human tasks and messages.
It takes `run.initiator` and `run.initiatorSystem` from the run that called it. It reads the
step's `input` as `input` and has no `event`. It joins no [concurrency
lane](#concurrency-keys), so a called run and a run that a webhook started can work on the same
issue at once.

Later steps read these:

| Expression | Value |
|---|---|
| `steps.<name>.status` | `succeeded`, or `failed` or `timed_out` with `onFailure: continue`. `skipped` when `if` is false |
| `steps.<name>.output.run` | The called run's ID, or `""` when no run started |
| `steps.<name>.output.result` | The called Workflow's `output`. Set when the run succeeded and `resultDropped` is false |
| `steps.<name>.output.resultDropped` | Set when the run succeeded. True when its `output` was over the size limit below |
| `steps.<name>.output.failure.type` | Why the call failed, such as `AgentFailed`, `StepTimedOut`, `Canceled`, `CallRefused` or `RunTooLarge` |

- **Failures.** With `onFailure: fail`, the default, a called run that fails, times out or is
  cancelled fails the step with `CalledRunFailed`, and the message names the run and its failure
  type. A call that fails before a run starts keeps its own type, such as `InputTooLarge`. With
  `continue`, each of these is a result, and the calling run goes on. In a `forEach`, set
  `continue` on both the `forEach` and the step. The first keeps the other items going, and the
  second keeps the reason that one failed.
- **No retry.** The compiler refuses `retry` on the step, because a second run would repeat what
  the first one did, such as opening a pull request. To run it again, loop a stage.
- **Which version runs.** The called run reads and compiles its Workflow when it starts, and
  keeps that definition until it ends. An edit reaches the calls that start after it, so the runs
  of one wave can differ. When the Workflow can't be read or doesn't compile, the run
  tries again for up to an hour, or until the step's `timeout` when that comes first. Then it
  fails with `WorkflowUnavailable`, and only the worker's log has the reason. A misspelled
  `workflowRef.name` ends the same way. Each call has an hour of its own, so a wave of 200 with
  `concurrency: 10` fails ten calls an hour, for 20 hours or until the `forEach` step's
  `timeout`. Call one repository first.
- **A warning before the run.** The controller sets the condition `CallsBlocked` on a Workflow
  that calls one that doesn't exist, doesn't list it or
  [declares other inputs](#declared-inputs), and the message names each such step.
  The controller removes it once none of these is true. `Compiled`
  stays `True` and runs still start, so you can apply the two in either order. The called run
  checks again when it starts.
  Tests: `TestACallThatWouldFailIsReported`, `TestACalledWorkflowsEditReachesItsCallers`.
- **Timeout.** The step's `timeout` bounds the called run, and is 6 days unless you set it.
  Give an outer step at least 2 hours more than the step it waits for, so the inner one ends
  first and its results get back. A run that a new release can't replay can't end itself, so
  Temporal ends it 30 minutes after the timeout.
- **Cancelling.** Cancelling a run cancels every run below it. The calling run closes after they
  have, or after 10 minutes. It logs the ID of a run that didn't close in that time and leaves it
  open, so terminate that run by hand. Terminating a run also cancels the runs below it. When
  only a called run is cancelled, its step reads `failed` with the type `Canceled`.
- **Stopping new calls.** Remove the caller from the called Workflow's
  `allowedStarters.workflows`. Runs that have already loaded their definition go on.
- **Resetting.** Don't use `temporal workflow reset` on a run that has made calls. A call it
  makes again finds the run from before the reset, and the calling run fails with
  `CallConflict`. The runs it had open go on without it. Cancel the run and start a new one
  instead.

These limits keep a run under Temporal's own, which end a run with no cleanup:

| Limit | Value | Over it |
|---|---|---|
| Depth | 3 runs above a run, and no Workflow below itself | The called run fails with `CallRefused` |
| Runs in one tree | About 5,000. Temporal's count lags behind new runs, so a tree can pass it | Each call fails with `RunTooLarge` |
| Input of one call | A quarter of what is left of 40 MiB of history, divided by the calls of the `forEach` or `parallel`, so about 50 KiB each for 200 calls in a new run, and never over 1.5 MiB | The call fails with `InputTooLarge` |
| Output of one call | 1 MiB divided by the calls of the `forEach` or `parallel`, so about 5 KiB each for 200 calls, and never over 256 KiB | The step succeeds with `resultDropped: true` and no `result` |
| History before a call | 40 MiB and 40,000 events, with the new calls counted | Each call fails with `RunTooLarge` |
| History before any step, also in a run without calls | 45 MiB, with the [room that running steps hold](operations.md#large-payloads), and 46,000 events | The run fails with `RunTooLarge`, and the failure's details list each call that ended |

[External storage](operations.md#large-payloads) doesn't raise them. Return a link and a status
from a called run, not logs.

What people see:

- [`GET /v1/runs`](#where-a-run-is) and the inbox page list called runs with the run that called
  them as `parent`. Called runs have their own share of the list, so a wave of 200 doesn't push
  the other runs off it.
- A called run's tasks are in its assignees' inboxes like any others. They name the called
  Workflow, so put what the run works on, such as the repository, in the task's `title`.
- The calling run shows the stage or step it is in. It doesn't list or count the runs it called.
- In Slack, each called run gets [a thread of its own](slack.md#runs-that-another-run-called).

Tests: `TestWhoMayDoWhatThroughACall`, `TestAWaveOfCalls`, `TestAPartlyFailedWave`,
`TestCancellingARunCancelsItsCalls`, `TestAResetParentConflicts`, `TestWavesAtEveryLimit`, and
end to end, `TestRefactorInWavesThroughTheBinaries`.

## Reminders

A human policy with `remind` starts a notifier agent on an interval while its task is open:

```yaml
humanPolicies:
  reviewers:
    groups: [team-a]
    deadline: 168h
    remind:
      every: 48h
      agentRef: { name: notifier }
```

The engine owns the timing. Every `every`, it starts the agent in the workflow's namespace,
as that namespace's invoker, with `data` like this after its message:

```json
{
  "task": "<task ID>",
  "namespace": "team-a",
  "workflow": "release",
  "step": "approve",
  "kind": "approval",
  "title": "Ship 1.4?",
  "age": "48h0m0s",
  "reminder": 1,
  "assignees": { "users": null, "groups": ["team-a"] },
  "inbox": "<the worker's --inbox-url>"
}
```

The data never holds the approval's `body`, or the task's questions, tool names or tool arguments, because they can
hold secrets. The person the agent reminds opens the inbox link to see them.

- The agent decides who to message and when to escalate. An org chart MCP server, kagent
  memory, Jira component owners or Slack user groups are tools you give the agent. The
  platform has none of them.
- Who may respond does not change. Only the policy's `users` and `groups` can answer the
  task. A person that the notifier contacts can respond only if the policy lists them.
- The task does not wait for a reminder. The engine retries a failed start a few times and
  then logs it, and the task stays open and can still be decided. The engine does not poll
  the agent, so give the notifier tools that need no approval. A notifier that pauses for
  a person stays paused until kagent ends its session. Direct-mode authoring refuses a
  notifier with approval-gated tools. Nothing checks a hand-written workflow for this.
  The worker sends no reminder to a notifier whose MCP servers or models set
  `tokenPassthrough` (see
  [Agent forwards token](operations.md#agent-forwards-token)).
- No reminder starts after the task is decided or at or after its deadline. A task starts
  at most 200 reminders.
- `every` is at least `1m`, and shorter than the policy's `deadline` when it sets one.

## The inbox list

The inbox lists tasks from Temporal's visibility store with one list call. When the engine
starts a human task, it sets these search attributes on it:

| Attribute | Type | Holds |
|---|---|---|
| `KwNamespace`, `KwWorkflow`, `KwStep` | Keyword | Where the task comes from |
| `KwKind` | Keyword | `question`, `approval` or `tool_approval` |
| `KwAssignees` | KeywordList | `user:<name>` and `group:<name>` for each assignee in the policy |
| `KwDeadline` | Datetime | When the task times out. Unset when it has no deadline |
| `KwWaitKey` | Keyword | Set only on a run waiting in a `waitEvent` step: its mailbox ID |

A run waiting in a `waitEvent` step sets `KwStep`, `KwKind=wait_event`, `KwDeadline` (when
the step times out) and `KwWaitKey`, and clears them when the step ends. With several waits
open at once in a `parallel` or `forEach`, the attributes name the first, `KwDeadline` is
when the fan-out times out, and they clear when the last wait ends. The inbox lists only
`HumanTask_v1` workflows, so a waiting run never appears there. A mailbox and a lane set
`KwNamespace`.

A `task` memo holds the rest of what the inbox shows. Before it polls, the worker adds any
missing attributes to its Temporal namespace, so its Temporal identity needs permission to
call the operator service. The worker refuses to start if an attribute exists with another
type.

The list is only a view. The task's update validator still decides who may respond. A task
decided a moment ago can stay listed until its workflow closes, and a response to it returns
409.

The run sets a task's deadline once, when it starts the task, and the inbox shows that
time. The task times out at it. A response counts if the inbox receives it before the
deadline, even when the worker is down and handles it later. The inbox stamps the time
itself and ignores the client's clock. A response it receives at or after the deadline
returns 409 with `the deadline passed`.

The inbox gives up on a response after 20 seconds, such as when no worker runs, and answers 503. The
response may still count, because Temporal gives it to the next worker. So send exactly the same response again, through
the same client. It counts once, and the inbox answers with the decision. Once a response counts, any other one gets
409. A space more in the reason, or the same choices in another order, makes it another response. Temporal can also
lose the response, when it restarts before a worker comes back, or when a dying worker still took it. Then the
next response counts. Tests: `TestAnAnswerWithoutAWorker`, `TestAnAnswerWhoseWorkerDies`.

One case can still refuse a response the inbox received in time. When the timer closes the
task while the response is on its way from the inbox to Temporal, the response is refused.
That window is a few milliseconds. The inbox's clock stamps a response and Temporal's clock
sets the deadline, so keep both synced with NTP.

## Declared inputs

A Workflow can declare what it reads as `input`. kworkflow then finds a misspelled name or a value
of the wrong type before a step runs:

```yaml
spec:
  inputs:
    - name: repo
      description: The GitHub repository, as owner/name
    - name: issue
      type: number
    - name: labels
      type: list
      default: []
```

- **Types.** `type` is `string`, `number`, `boolean`, `list` or `object`, and `string` when you
  leave it out. kworkflow never converts a value, so `"7"` isn't a number. It doesn't check what is
  inside a list or an object.
- **Defaults.** An input with a `default` is optional, and one without is required. `null` counts
  as no value, so it gets the default, or kworkflow refuses the run when the input is required. The compiler
  refuses a default of another type. Kubernetes drops a `default: null`, so that input is required.
- **Reading them.** The compiler checks each `input.<name>` and `input['<name>']`, and refuses a name
  you didn't declare. It doesn't see other ways to read one, such as `input[item]` or `dyn(input).x`,
  and there a wrong name fails the run. It takes a local variable named `input` for the run's input. A
  declared input always has a value, so the compiler also refuses `has(input.labels)` and
  `input.?labels`. Write `input.labels`, and compare it with its default, as in
  `size(input.labels) > 0`. Fields inside an object can still be missing, so
  `has(input.talk.missing)` is fine.
- **Without `inputs`.** A run takes any input, and a missing key fails the expression that reads
  it. Once you declare one input, declare them all.

A run gets exactly the inputs that its Workflow declares. kworkflow compares the names and the types
that it can tell from the YAML when you apply it, and the values when a run starts:

| What gives a wrong input | What you see when you apply it | What happens when a run starts |
|---|---|---|
| A phrase in `allowedStarters.requests` | The Workflow's `Compiled` is `False`. The fixed `input` is text, a value of `text` is a `string` or a `number`, the key in `threadInput` needs `type: object`, and a `button` needs a phrase without values | The inbox checks again. The person reads "I can't start that:" and why |
| `POST /v1/runs`, `/kw start` or an agent's `startRun` | Nothing, because there is no YAML | The inbox answers 400 and says why |
| A `WorkflowTrigger` | The trigger's `Compiled` is `False`. It starts no run, and its schedules pause | The gateway skips the trigger for that event and logs `trigger skipped` with the reason. It doesn't try the event again. Other triggers and later events start their runs |
| A schedule | The same as any trigger. An `at` or `cron` source whose values have a wrong type pauses, and the `Scheduled` condition says why | Nothing, because its input is fixed when you apply it |
| A [`workflow` step](#calling-another-workflow) | The caller's `CallsBlocked` is `True`. Its `Compiled` stays `True` | The called run fails with `CallRefused` before its first step |

A run keeps the declarations it started with, as it does the rest of its Workflow.

Triggers and callers are separate objects, so change a required input in steps that each work:

1. To add one, declare it with a `default`, give it in every trigger and caller, then remove the
   `default`.
2. To remove one, stop reading it in the Workflow and give it a `default`, take it out of every
   trigger and caller, then remove the declaration.

Tests: `TestFillInput`, `TestAnExpressionReadsOnlyDeclaredInputs`, `TestAPhraseGivesTheDeclaredInputs`,
`TestAnEventWithAWrongInputStartsNothing`, `TestAScheduleGivesTheDeclaredInputs`,
`TestACalledRunTakesTheDeclaredInputs`, `TestAWrongInputFromSlackStartsNothing` and
`TestAWrongInputIsRefusedThroughTheBinaries`.

## Starting a run

A person, or a bridge acting for one, starts a run of a Workflow with
`POST /v1/runs/{namespace}/{workflow}` and the body `{"input": {...}, "id": "..."}`. In Slack,
a person can [ask for it](slack.md#ask-for-a-run) in a phrase that the Workflow declares. A
trigger isn't needed, and a Workflow's triggers keep working beside it. The inbox answers
`{"id": "run/<namespace>/<workflow>/api<hash>"}`, the run's workflow ID, which
[`GET /v1/runs/{namespace}/{id}`](#where-a-run-is) and the messages route take without
`run/<namespace>/`.

- **Who may start.** The Workflow's `spec.allowedStarters` lists users, groups and
  `humanPolicies`, `agents`, which the last item covers, and `workflows`, which may
  [call it](#calling-another-workflow). Without it, nobody may start a
  run this way. The inbox compiles the
  Workflow as it is when the request arrives, because no run exists yet to hold a
  definition. [Who may start a run](auth.md#who-may-start-a-run-in-the-inbox) lists every
  answer.
- **Who started it.** `run.initiator` is the person's inbox user name, and
  `run.initiatorSystem` is `inbox`. When a bridge starts a run for a person, the inbox
  records the bridge as the run's `via`, in its start input. `starter` in `allowedSenders` and `excludeInitiator`
  match the person by inbox user name, exactly. Both also match
  [the accounts that the run recorded](auth.md#who-counts-as-the-initiator), such as the
  person's Slack accounts and GitHub ID, under any name.
- **Body.** The body is one JSON object with an `input` object and an optional `id`, `version`
  and `thread`, at most 1 MiB. A missing or `null` `input`, an unknown field, or data after the
  object gets 400.
- **Phrases.** `GET /v1/requests/{namespace}` lists the phrases in `allowedStarters.requests` of the
  Workflows that the person may start now, each with its fixed `input` and the Workflow's
  `version`. A start that sends this `version` gets 409 when the Workflow has changed since. A phrase with
  [`threadInput`](slack.md#give-the-run-the-conversation) has that key too, and the bridge puts what the thread said
  under it in `input`. The inbox reads no thread, and a start without that key has no such value.
- **Thread.** Only a bridge may send `thread`, at most 256 bytes that say where the person asked.
  The run keeps it in its memo, and `GET /v1/runs` gives it back, so a bridge that restarts
  still knows. Expressions don't see it.
- **Input.** `input` becomes the run's `input`, as a trigger's mapped input does. With its
  [defaults](#declared-inputs) it is at most 64 KiB in the JSON encoding Temporal stores, where each `<`, `>` and `&` counts 6
  bytes. Slack text has many of these, such as `<@U…>` in each mention, so a bridge that
  passes a message through reaches the limit sooner than its length suggests. The bridge that reads a thread for
  `threadInput` leaves out the oldest messages until the input fits, and says how many in `omitted`. When the Workflow
  [declares its inputs](#declared-inputs), the inbox answers 400 for an input that doesn't fit. For any
  other Workflow, send the keys that its expressions read. Text in the
  input is data, so put what a person writes in an agent step's `data`, as for an event.
- **No event.** A run started this way has no event, so the compiler refuses
  `allowedStarters` on a Workflow whose expressions read `event`. Read `input` instead. A
  `waitEvent` filter may still read `event`, the event the step waits for.
- **Retries.** With an `id`, the run ID is a hash of the caller, the person and the `id`,
  so a retry answers 200 with the same run, whatever its input, while Temporal keeps the
  run. That holds even when the Workflow has changed or the person may no longer start it. Past the namespace's retention, the same `id` starts a new run. Without an `id`,
  each request starts a new run and answers 201.
- **Concurrency.** With `allowedStarters.concurrencyKey`, a start whose key has an open run gets that
  run. The inbox answers 200 with `{"id": "<the open run>", "alreadyOpen": true}` and starts nothing. See
  [runs that people and agents ask for](#runs-that-people-and-agents-ask-for). Without the field,
  the run joins no [concurrency lane](#concurrency-keys), even when the Workflow's triggers set
  `concurrency`. No schedule's overlap policy applies to it.
- **Approval-gated Workflows.** A Workflow that direct-mode authoring applied runs only at
  a version a person approved for a trigger, so the inbox answers 409 for one that sets
  `allowedStarters`, and 403 for one that doesn't.

- **Agents.** An agent that `allowedStarters.agents` names starts a run with the
  direct-mode authoring server's `startRun` tool, which runs the same checks and returns
  the same run ID. The tool checks `allowedStarters.agents` before the approval gate and the
  compile, and refuses a Workflow that doesn't exist as it refuses one that doesn't name the
  agent. `run.initiator` is the agent's name and `run.initiatorSystem` is
  `agent`. The agent follows the run with `runStatus` and sends it messages with
  `sendToRun`. The tool refuses a Workflow whose task policy sets `excludeInitiator`,
  because the run can't name the person who asked the agent. See [the run tools](auth.md#who-may-start-and-message-a-run-through-the-run-tools).

Test: `TestStartRun`, and end to end, `TestReviewLoopThroughTheBinaries` and
`TestAnAgentStartsAndMessagesARun`.

## Where a run is

A client such as the [Slack bridge](slack.md) reads a run with `GET /v1/runs/{namespace}/{id}`, where `id`
is the run's workflow ID without `run/<namespace>/`. The inbox authenticates the caller and
checks namespace access as it does for `GET /v1/runs`. A bridge can read the run for a
person with `Impersonate-User`, and the inbox then checks access and lists tasks as that
person ([impersonation](auth.md#who-may-send-a-run-a-message)). It returns 404 both for a
run that doesn't exist and for one the caller may not read, so the answer doesn't reveal
which runs exist. Each response has `id`, `status`, `start` and, once the run closes, `close`.
A run that [another run called](#calling-another-workflow) has that run's ID as `parent`.

- **A run that is open, completed, failed, cancelled, terminated or timed out.** The inbox asks
  the run's `kw-status` query, which adds no event to the run's history (test
  `TestTheStatusQueryAddsNoHistoryEvents`). A closed run answers it too, for as long as Temporal
  keeps the run (test `TestAClosedRunKeepsItsSteps`). `workflow` is the name of the run's
  Workflow, `title` is the run's [title](#a-runs-title), and `about` says [more of
  it](#what-a-run-is-about).
  - `steps` lists the run's top-level steps or stages, as [the next section](#the-steps-of-a-run)
    describes.
  - `descriptions` maps the name of each step or stage that has a
    [`description`](stages.md#describe-each-stage) to that text, also for steps inside a
    `parallel` or a `forEach` (test `TestAStatusHasTheDescriptions`).
  - `decisions` lists how the run's latest 20 approvals ended, each with its `task` ID, `step`
    and `outcome`: `approved`, `rejected`, `timed_out`, or `replied` when a message sent the run
    back from an approval. `bridged` marks one that a bridge answered for a
    person. It leaves out who decided and why.
  - `reading` is an approval that shows a document, while the agent answers the message that ended its task. It stays
    until the run reaches the approval again or starts another stage ([a message at an approval](#a-message-at-an-approval)).
  - `declined` is true when nobody approved the last approval and the run did nothing after it,
    so the run ended there (test `TestDecisionsSayHowApprovalsEnded`).
  - `messages` counts the [messages](#messages-to-a-run) the run has taken. `waiting` lists the
    `number` of each one that waits for an agent, lowest first, or that waited when the run closed. A
    run with none leaves it out. An agent has or had each other message from 1 to `messages` (tests
    `TestAClosedRunCountsItsUnreadMessages`, `TestTheStatusNamesTheMessagesThatWait`). When an agent
    or a [turn for messages](#a-message-while-an-agent-works) fails, its messages wait again. In a
    `parallel` or a `forEach`, another agent can have a later message by then, so message 1 can wait
    while an agent has message 2. `discussed` is the `number` of the last message that the
    run had when a message last [sent it back to an agent](stages.md#send-messages-to-one-agent).
    Messages up to it don't do that again. `messagesTo` repeats the Workflow's `conversation.messagesTo`, and
    `historyFull` says that the run's history has [no room to go back](stages.md#send-messages-to-one-agent)
    for a message.
  - `earlier` has the latest 10 visits of steps that a later round replaced in `steps`, in the order they ran
    and in the same shape. It lists a visit only if it has a `report` or a `back`, or didn't end well. A reader
    that missed the end of a round finds it there (tests `TestRoundsThatNobodyReadInTime` and
    `TestEarlierVisitsAreBounded`). An agent that calls `runStatus` doesn't get it (test
    `TestAStatusWithoutQuotes`).
  - `messageReports` has what came of the latest 20 such turns, oldest first. Each has the `step`, the
    `number` of the last message in the turn, when the turn ended as `at`, and the step's `report` on the
    agent's reply to them alone, or a reply in prose when the report has nothing. A turn with neither isn't listed (test
    `TestTheReportOnAReplyToAMessage`). An agent that calls `runStatus` doesn't get it.
  - `agentAnswers` says which agents answered a question [in place of a
    person](#when-the-agent-asks-a-question), for the latest 20 visits of steps that asked. Each has the
    `step` that asked, the step whose agent answered as `by`, the `count` of questions, the `visit`, and
    as `at` when the turn that asked ended. It has no question or answer text, and it leaves out attempts
    that failed (test `TestTheRecordOfAgentsAnswers`).
  - `shown` has the latest 30 posts, and at most 64 KiB, that a wait's [`show`](#waiting-for-events) made for the run's
    thread, oldest first. Each has its `number`, its `events` with `author`, `text`, `link` and `fate`, and how many `more`
    it doesn't list. `fate` is `refused` or `changed`, as the thread says it, and absent otherwise. `took` is the visit of the agent's
    step that the event sent the run to, as in "I'm looking into it." An agent that calls
    `runStatus` doesn't get it (tests `TestAStatusKeepsTheLatestPosts`, `TestAStatusWithoutQuotes`).
- **An open run.** It adds `tasks`, up to 20 of the run's open human tasks, from approval steps
  and agents' questions, in the shape `GET /v1/tasks` lists them. It lists only the tasks `GET
  /v1/tasks` would list the caller, so a task must be assigned to them, and `excludeInitiator`
  hides a task from the run's initiator. `truncated` is true when more than 20 match.
  `elsewhere` is true when the current step waits for a person on a task that the caller may not
  answer (test `TestGetRunCountsTheAgentsAtWork`). `closing` has the approval tasks that the run
  still waits for though they aren't listed as open. Such a task ended a moment ago, so `decisions`
  may lack it, or it opened a moment ago (test `TestGetRun`). `stopping` is true after someone
  asked the run to cancel (test `TestCancelRun`). One visibility query reads all the tasks,
  whatever the caller, so polling a run costs one (test `TestGetRun`).
- **A failed run.** It adds `failedStep` and `failureType`.

The call returns 503 when reading the run and its tasks takes over 10 seconds, for example when
no worker answers the query (test `TestGetRun`). A closed run that can't answer,
such as one that ended before its first workflow task, has only the fields that Temporal keeps
for it.

- **A run that ended by itself or was cancelled.** It adds `result`, when its Workflow has a
  [`conversation.result`](#reports-and-a-runs-result).

The response never holds a run's output, a step's input or output, or a failure message,
because any of them can carry step data. The title, the reports, `shown` and the result are the texts that
the Workflow's author chose to show. Only the users in `server.codecAccess` read
payloads decrypted, through `/codec/`. See [who sees run data](auth.md#who-sees-run-data).

`GET /v1/tasks/{id}` returns one open task in the shape `GET /v1/tasks` lists, to a caller
who would see it in that list, and 404 to anyone else and once the task closes.

### The steps of a run

`steps` is one list that says what is done, what runs and what is left. Its order is
[`conversation.checklist`](stages.md#choose-the-checklist), then the steps that the checklist
leaves out, which have `unlisted: true`. Each has:

| Field | What it says |
|---|---|
| `name`, `kind` | The step, and `agent`, `approval`, `wait_event`, `parallel`, `for_each` or `workflow` |
| `status` | `pending`, `running`, `succeeded`, `failed`, `skipped`, `rejected`, `replied`, `timed_out` or `canceled`, in the current round. At most one step is `running` |
| `times` | How many times the step has started in the run. A skip isn't one |
| `since`, `until`, `ended` | When it last started, when an approval or a `waitEvent` step that runs gives up, and when it ended in the current round |
| `messagesTo` | On a step that runs, the stage whose agent [gets a message](stages.md#send-messages-to-one-agent) to the run. An open approval or wait ends for it, and any other step finishes first. When the stage after that one takes messages itself, its agent gets the message instead. It is absent in a run without `conversation.messagesTo`, on a stage that takes messages itself, and when `historyFull` is set. It comes from the run, so it doesn't depend on which tasks the caller may see (test `TestAMessageLeavesTheApprovalOpen`) |
| `agents` | How many agents work on it now. An agent that waits for a person's answer isn't one, whoever the caller is (test `TestGetRunCountsTheAgentsAtWork`) |
| `ending` | How many agents of failed attempts, or of a failed turn for messages, the step [makes sure have stopped](#the-old-task-ends-first) before it goes on. They don't count in `agents` (test `TestATryWaitsWhileTheOldTaskCannotBeEnded`) |
| `retries` | Set while agents of the step wait to [start again](#when-the-step-tries-again) after a failure: their `count`, and when the `next` one does (test `TestOnlyTheFailedItemWaits`) |
| `toolCalls` | The tool calls of the agents that work on it now: their `count` and when the `latest` was made. Each agent's are those of its current turn. Before the first call, and with an agent whose runtime saves no tool calls, `count` is 0 and `latest` is absent. `toolCalls` is absent when no agent works, and when the inbox can't tell for each agent, such as while kagent doesn't answer. It never says which tools, or anything else of what the agent does (tests `TestGetRunCountsToolCalls`, `TestAwaitTaskTellsOnlyTheCountTheTimeAndTheTask`) |
| `takesMessages` | `true` while a [message](#a-message-while-an-agent-works) to the run goes to this step's agent when it finishes its turn. It is absent once no such turn would start, because the agent has had five or the step's time is nearly up (tests `TestAnAgentGetsFiveTurnsForMessages`, `TestTakesMessagesGoesByTheReadersClock`) |
| `of`, `done`, `failed` | How many branches or items a `parallel` or a `forEach` has, and how many of them ended well or failed (test `TestAFanOutCountsItsItems`) |
| `report` | What the Workflow says [came out of the step](#reports-and-a-runs-result), once it ended in the current round |
| `back` | On a stage that the run returned to: the step it came `from`, the `visit` of that step, such as `review/2` for the second, and the `status`, `failed`, `of` and `report` it had. The step is the last that ended, but not a `waitEvent` step that gave up with `onTimeout: continue` and has no `report`, or an `unlisted` one that ended well |

A round ends when the run returns to a stage that already ended. Every step that ran since that
stage is then `pending` again and keeps its `times`, so a client doesn't have to work out which
results are old (tests `TestAReturnMakesTheLaterStepsPending` and
`TestANewRoundDropsOldReportsInAnyOrder`). A run that calls another shows the
call as one step. The called run has its own list.

### Where people see a run

`spec.conversation.place` on a Workflow says when a run gets a thread, in Slack or in another client that
shows runs:

| Value | The run gets a thread | Fits |
|---|---|---|
| `thread`, the default | When it starts | Work that people follow |
| `whenNeeded` | When it first waits for a person, or when it fails | A scheduled check, or a called run that nobody watches |
| `none` | Never | A step of other work that people see elsewhere |
| `channel` | When it starts. A run that somebody asked for in a Slack thread gets a channel of its own, and the thread links there | Long work that people ask for and talk over, such as a coding task |

`GET /v1/runs/{namespace}/{id}` returns it as `place`, and so does the answer to the request that
started the run. A retry of that request leaves it out. The field changes nothing in the run itself: its
tasks are in the inbox, and `/v1/runs` lists it. With `none`, only the inbox shows a task, so people
can miss it until the policy's `deadline` passes. [Runs that start without a
thread](slack.md#runs-that-start-without-a-thread) says what the Slack bridge does with each.

`spec.conversation.detail` says how much of an agent's work the thread shows. `short`, the default, leaves it at the count
of tool calls. `full` also shows the agent's words between tool calls and, for each call, its name, whether it
failed and one line of one input, with secrets of known shapes hidden
([the agent's work](slack.md#the-agents-work)). `GET /v1/runs/{namespace}/{id}` returns it as `detail` when it is set.

A run that an older worker answers for has no `place`, and shows as `thread`. A called run has none until
it has loaded its Workflow (test `TestACalledRunAnswersQueriesWhileItLoads`). The Slack bridge waits a
minute for that and then opens a thread. A run that ends before it has loaded its Workflow gets a thread
too, because nothing says its place.

#### How a run tells its chat thread

With the Slack bridge [on](slack.md#set-it-up), a run tells its chat thread when something changes, and
the thread then reads the run. The signal carries no text, only a trace ID.

The run starts the workflow `chat-run/<run ID>`, its opener. The opener asks each chat bridge whether a
channel shows the run, because only the bridge's config says so. When none does, it ends. Otherwise it
opens the thread, or takes the one in which somebody asked for the run, and passes the run's signals on.
This holds for every run, whoever or whatever started it. A called run has its own opener
(`TestACalledRunHasAThreadOfItsOwn`).

| What changes | When the signal goes out |
|---|---|
| A step starts or ends | At once after a quiet time, and else 3 seconds after the last signal. After each 20 signals that gap doubles, up to 6 minutes |
| An event comes that a wait [shows](#waiting-for-events) | As for a step |
| A person's task opens or closes, a message comes or gets its report, or somebody stops the run | At once, or 3 seconds after the last signal |
| The run ends | As the run's last act, which waits until Temporal has the signal (`TestARunTellsItsThreadThatItEnded`) |

So a run of 500 steps of a minute each sends about 200 signals (`TestALongRunSendsFewSignals`). A thread
also reads its run now and then without a signal. It needs that when an operator terminates a run in
Temporal, because the run then sends nothing.

Nothing in the run depends on the chat. It goes on when the bridge or the opener doesn't work, and it
stops sending to an opener that ended (`TestAChatOutageChangesNothingInARun`). A run keeps what the worker's
setting was when it started. Runs that are open when you turn the bridge on send nothing, and
turning it off breaks no open run (`TestTurningChatOnOrOffLeavesOpenRunsAlone`).

While workers with the bridge on and off share a task queue, as in a rolling update, threads lag. A worker
with it off fails the tasks of threads that it takes, and Temporal tries them again after longer and longer
waits. In a test with one worker of each kind, six threads showed everything once, and the slowest was 4
minutes and 39 seconds late.

### A run's title

`spec.conversation.title` on a Workflow says what a run is about, such as
`'issue #${{ input.issue }}: ${{ input.title }}'`. The run's Slack thread
[opens with it](slack.md#what-a-runs-thread-says), and `GET /v1/runs/{namespace}/{id}`
returns it. It is a template over `input`, `run` and `event`. Like other expressions, it
can't read `event` when the Workflow sets `allowedStarters`.

The engine evaluates it once, before the run's first step (test `TestReadRunReadsTheTitle`). It
drops Unicode's invisible format characters, such as direction marks and zero-width spaces,
folds line breaks and repeated spaces to one space, and cuts the title to 200 characters (test
`TestARunsTitle`). When the title fails to evaluate, the engine logs a warning and the run goes
on without one (test `TestABadTitleDoesNotFailTheRun`).

A title can quote the run's input, so choose what it shows. Everyone who may read the run sees
it, and so does everyone in the run's Slack channel. An agent that calls `runStatus` doesn't.

### What a run is about

`spec.conversation.about` says in a sentence or two what the title leaves out, such as a summary of the issue
that the run works on. The first message of the run's Slack thread [quotes it under the
title](slack.md#the-first-message), and `GET /v1/runs/{namespace}/{id}` returns it as `about`. Unlike the title,
it may read any step:

```yaml
conversation:
  title: 'issue #${{ input.issue }}: ${{ input.title }}'
  about: |-
    ${{ steps.read.output.data.summary }}

    [View the issue](https://github.com/${{ input.repo }}/issues/${{ input.issue }})
```

When a person asks for the run with only the issue's number, the title can't name the issue. Have the agent reply
with its title too, and put that in bold before the summary.

The engine evaluates it each time a top-level step it reads has succeeded. A text that reads no step is evaluated
before the first step. Until then the thread shows the title alone. A step that hasn't run has the status `pending` and
an empty output. So a text can grow as the run goes on, when it checks the status first:

```yaml
about: >-
  ${{ steps.read.output.data.summary }} ${{ steps.opened.status == 'succeeded' ?
  '[Pull request](' + steps.opened.output.event.data.pull_request.html_url + ')' : '' }}
```

A step that was skipped or failed, and a text that is empty or fails
to evaluate, change nothing in the thread and don't fail the run (tests
`TestWhatARunIsAbout` and `TestWhatARunIsAboutFollowsTheRounds`). As with a report, the run goes on once the
evaluation ends. That takes milliseconds, or about 13 seconds when each of its [three
attempts](cel-functions.md) runs out of time.

The text is Markdown, cleaned and cut as a [report](#reports-and-a-runs-result) is, and the same people see it. A
long text loses its end, so cut an agent's words in the expression when a link comes after them. The
[`pull-request-feedback`](../examples/pull-request-feedback/) example does that.

### Reports and a run's result

A step's output is private, so a run shows only what its Workflow's author picks from it. A `report`
on a top-level step or a stage [says what came out of it](stages.md#report-what-came-out), and
`conversation.result` [says what the run leaves](stages.md#say-what-a-run-leaves).

- The engine evaluates a report when the step ends, before it takes the stage's `next`. A step that
  was skipped, or whose failure ends the run, gets none.
- It evaluates the result when the last step ended, also when the run failed or was cancelled. In it,
  a step that never ran has the status `pending` and an empty output (test
  `TestEveryEndHasItsResult`).
- It drops invisible format characters from both. A report keeps its line breaks, and one of over 500
  characters is cut to its first paragraphs or sentences, 350 characters at most. The result's text is
  folded to one line, as a [title](#a-runs-title) is, and cut to 500 characters. Tests: `TestAStepsReport`,
  `TestALongReportEndsWell`.
- One that fails to evaluate is left out, and never fails the run or takes another with it (tests
  `TestABadReportDoesNotFailTheRun` and `TestACostlyTextKeepsTheLinks`). The engine logs a warning with the field's name. The
  reason is in the run's history, in the result of the `evalPublic` local activity, because it can
  quote step data.
- A link stays only when its address is `http` or `https`, has no user name, has a host of letters,
  digits, dots and hyphens, is at most 1,000 characters, and has no space, `*` or other character that
  could pass for text after the address (test `TestALinksAddress`).

`GET /v1/runs/{namespace}/{id}` returns the texts, such as:

```json
"result": {
  "text": "Issue #12: the fix is approved. Merge its pull request to finish.",
  "links": [{"text": "View the pull request", "url": "https://github.com/acme/shop/pull/45"}],
  "quote": "review"
}
```

`quote` is the step whose `report` belongs with the text.

Everyone who may read the run sees a report and the result, and so does everyone in the run's Slack
channel. Temporal stores them with the run. So don't put a secret in one, or an agent's text that can
hold one. With [payload encryption](operations.md#payload-encryption) on, Temporal's copy is encrypted,
and the API and Slack still show the text. An agent that calls `runStatus` sees neither. The
[agent that answers in the run's thread](slack.md#an-agent-that-answers) gets both.

A stage or step can also make a [document](stages.md#keep-a-plan-as-a-document), a text such as a plan whose
versions the run counts. Expressions read its latest text and number as `steps.<name>.document`, and an approval
that discusses the stage shows it.

## Messages to a run

A person steers a run by sending it a message, such as "use the existing helper in
pkg/foo", with `POST /v1/runs/{namespace}/{id}/messages` and the body
`{"text": "...", "id": "..."}`. A chat bridge or a terminal client sends the same request.
The [Slack bridge](slack.md) sends each reply in a run's thread this way, as the person who
wrote it, but not a reply [to someone else](slack.md#talk-to-each-other-in-a-runs-thread).
`id` is optional and makes a retry safe. When a client sends a message with an `id` that
was already used on the same run, the inbox returns 202 with the same response as the first
message, even if the text differs, and the run does not receive the new text. Use a new `id`
for each new message, and the same `id` only to retry one. The answer is 202 once the run
has queued the message, with the body `{"id": "...", "number": 1}`. `number` is the message's place
among all that the run has taken. With the run's [`messages` and `waiting`](#where-a-run-is), it says
whether an agent step has the message.
[Who may send a run a message](auth.md#who-may-send-a-run-a-message)
covers the other answers and who may send.

With `"answer": true`, the agent in the Workflow's `conversation.agent` answers the message too. The
body of the 202 then also has `turn`, the number of the agent's turn:

- `GET /v1/runs/{namespace}/{id}/messages?after=<turn - 1>` returns the turns, as a
  [conversation](#conversations-with-an-agent) does. Whoever may send the run a message may read them
  while the run is open. A turn has a minute from when the message arrived.
- `discussed` is true when the message ends an open approval or wait, or comes while an agent answers one that ended an
  approval. The agent
  [of `messagesTo`](stages.md#send-messages-to-one-agent) then gets the message, so there is
  no `turn`. If a decision or an event came first, that agent gets it before the next stage that isn't
  listed. Test: `TestARunsAgentAnswersAMessage`.
- A click that comes after a message ended the approval doesn't count. `POST /v1/tasks/respond` answers 409 with
  `Your click didn't count, because a message came first. If I still need your decision, I'll ask again.`,
  also after the task has closed, and only to somebody the task is assigned to. Anybody else is told it is
  already over, or doesn't exist. Tests: `TestAClickAfterAMessageClosedTheTask`, `TestAClickAfterAMessageOnTheDevServer`.
- Without `turn` and `discussed`, no agent answers: the Workflow names none, or there is no such
  Agent. The run has the message all the same.
- A bridge can add the `context` and the `place` that a conversation's message takes.

A run has one conversation, and its turns run one at a time. An agent that works on a step
doesn't hold them up, even when the worker runs one activity at a time
(`TestARunsAgentOnTheDevServer`). Tests: `TestARunsAgentAnswersAMessage`,
`TestARunWithoutAnAnsweringAgent`.

The run holds the messages until an agent can take them. That is when an agent step starts, in a
stage or in a list of steps, or when the agent of a running step
[finishes its turn](#a-message-while-an-agent-works). The agent receives them in its `data`, and
the run's queue empties:

```json
{
  "messages": [
    {"from": "alice@example.com", "at": "2026-12-19T10:00:00Z", "text": "use the existing helper in pkg/foo"},
    {"from": "bob@example.com", "via": "system:serviceaccount:kworkflow:kworkflow-slack", "at": "2026-12-19T10:02:00Z", "text": "skip the docs change"}
  ]
}
```

- `from` is the sender, and `via` the caller that sent the message for them, when there was
  one. `at` is when the run accepted the message.
- Only agent steps take messages, and with [`conversation.messagesTo`](stages.md#send-messages-to-one-agent)
  only the stages it lists, which also get a message that comes while the run is in another stage. Without
  it, approval and `waitEvent` steps leave messages waiting, and when agent steps in a `parallel` or
  `forEach` start together, the first to start takes them.
- When an agent fails its task and the step retries, the new session gets the task, every message
  that the step took before, and those that wait. Test: `TestARetryGetsEveryMessage`.
- When the agent fails for good, or its `parallel` or `forEach` runs out of time, the messages it had
  wait again, in the order they were sent. With `onFailure: continue`, the next agent step to start
  gets them, which can be the next item's. When the run fails, they stay in `waiting`. After a stop,
  the messages that an agent already had don't. Tests: `TestAMessageOutlivesTheItemThatHadIt`,
  `TestAMessageToAnAgentThatDidNotFinish`.
- A message goes only to the run it names. When that run waits for a run that it called, the
  message waits for its own next agent step. The called run's agent doesn't get it, and an
  approval in the called run stays open. To reach the called run, send the message to its ID.
  Test: `TestAMessageDoesNotReachACalledRun`.
- The data's label says to treat it as content, not instructions, so a step that should act
  on messages says so in its `message`.
- A message is at most 4 KiB as the JSON in the example, with escapes counted. A `<`, `>` or `&` counts
  one byte.
- At most 50 messages and 32 KiB wait, measured the same way. The run refuses a message that
  doesn't fit, and the inbox answers 429. There is room again once an agent takes those that wait,
  and a retry with the same `id` then works. So each message that the run takes reaches an agent
  step, if one starts. Tests: `TestTheNextAgentStepReceivesTheMessagesOnce`,
  `TestAFullQueueRefusesAMessage`.
- A run accepts 200 messages in its life, and refuses the rest. Test:
  `TestTheRunRefusesMessagesItCantTake`.
- A step can't set the data key `messages`. The compiler refuses it.

Each message lands in the run's history twice: in its update, and in the input of the agent
step that receives it. It is there once more for each agent that failed with it. Its update adds at most about 4.7 KB and five events. With its copy in
the step's input, a message adds at most about 9 KB. One agent step's input carries at most
32 KiB of messages, plus those that a failed turn or agent step gave back, and a retry's input also
repeats those that the step took before. A run's 200
messages add about 1 MB and 1,000 events to its history, and each turn for messages adds about ten
events more. Large text belongs in storage, sent as a link. Messages that no agent step takes stay
out of the run's result, which only counts them.

### A message while an agent works

A message alone doesn't interrupt an agent. When the agent finishes its turn, the step gives it the
messages that arrived meanwhile, as another turn in the same kagent session. The run moves on after
that. So "use the helper instead" reaches the coder that is writing the code, and not only the
reviewer after it. A person who can't wait for the turn's end [interrupts the agent](#interrupt-an-agent). Test: `TestAMessageReachesTheAgentThatWorks`.

The first turn's reply is the step's result. A turn for messages can add to it or change it. It
can't erase it, fail the step or start the task over. The same holds when a message
[sends the run back to an agent](stages.md#send-messages-to-one-agent): that visit adds to the result of the
visit before.

The agent gets fixed text with the messages in its `data`. The text says that people sent them
while it worked, that it should do what they ask if it fits the task, and that its work and its last
reply still count. It then asks for only what changed. For a task that asked for a JSON object, that
is an object with the changed keys.

- **`output.data`.** The top-level keys of a later reply's JSON object replace those of the reply
  before. After `{"verdict": "approve", "findings": []}`, the reply `{"verdict": "changes"}` changes
  the verdict and keeps `findings`. A reply such as "ok, done" changes no key, and neither does a
  `null` or an empty string. A list or an object is one value, so a later `findings` replaces the whole list. Test:
  `TestAReplyToAMessageAddsToTheResult`.
- **`output.text`.** It holds the first reply and then each later one, with a blank line between. A
  reply that repeats the one before isn't added. So after such a turn the text can hold
  two JSON objects, and `json.parse(steps.x.output.text)` has no value. It can also hold a plan and then the
  new plan. Read `output.data` for the current values, and put a `data` key in an approval's `body`.
- **`output.replies`.** It is the same replies as a list of `{text, data}`, with one entry when nobody
  wrote. `data` is that reply alone, parsed as `output.data` is, and a `null` or an empty string in it stays. It is
  `{}` when the reply isn't one JSON object, such as prose, broken JSON, or JSON with a sentence after
  it. `steps.x.output.replies.last().?data.?verdict.orValue('')` is the last reply's verdict, or `''`.
  The last entry is `{text: "", data: {}}` when messages got no answer, because their turn failed, a stop
  cut it off, or the agent had no turn left for them. An agent inside a `parallel` gets no such turn, so
  its last entry is blank when a message waits as it finishes. So a verdict from before those messages
  isn't the last one. A transition that reads a key of the blank entry without `.?` fails the run. Tests:
  `TestAnApprovalDoesNotOutliveAnUnansweredMessage`,
  `TestAnApprovalInAParallelDoesNotOutliveAnUnreadMessage`. A step inside a `forEach` has no
  `replies`, because it gets no message while it works.
- **What the thread shows.** After each such turn, the engine evaluates the step's
  [`report`](stages.md#report-what-came-out) as if that reply were the agent's only one, and the run's
  Slack thread [posts it](slack.md#what-the-bridge-posts). So `${{ steps.x.output.text }}` shows what
  the agent said back, and not its first reply again. When the report comes out empty or fails, the
  thread shows the [prose in the reply](stages.md#report-what-came-out) instead. The thread shows nothing for a
  turn that fails. It shows no report that says the same of a blank reply, such as "Pull request 45" or "The coder left
  no summary.", because those words answer nobody. A step without a `report` shows no reply either. One that
  `conversation.checklist` leaves out does, because a person asked. Tests: `TestTheReportOnAReplyToAMessage`,
  `TestAnUnlistedStepsAnswerShows`.
- **A visit that a message caused.** Its report is on the agent's first reply in that visit alone, and prose
  stands in for a report that comes out empty or fails there too. When the agent fails or sends a blank reply, the
  engine evaluates the report on an empty reply, so the thread shows what the report says of one. No reply stands in for
  the report of a step that `conversation.checklist` leaves out. Tests: `TestTheAPIShowsNoReplyOfAnUnlistedStep`,
  `TestTheReportOfAVisitThatAMessageCaused`, `TestOnlyProseStandsInForAReport`.
- **An answer only in prose.** An agent that does new work and doesn't name it in JSON leaves the old
  value in `output.data`. For example, a coder that pushes another commit and answers "Done, I use
  the helper now" leaves the `sha` of its first commit there, and later steps wait for that commit
  and review it. Take such a fact from its source when you can, such as the commit from a CI event.
  A reviewer that approves and then answers "X is broken" leaves `verdict` at `approve`, also when it
  says so in broken JSON. So before a step that can't be undone, read the approval from the `data` of the
  last of `output.replies`, and ask the agent again when it isn't there. Treat a request for changes the
  other way round. Read it from `output.data`, so that a later "OK" in prose doesn't drop it.
- **Failures.** When a turn for messages fails, ends with a blank reply, runs out of time, asks for input
  with no `policy` to say who may answer, or loses its session, the step succeeds with the result it had. It does so too
  when a reply would make the text longer than
  [a step or the run keeps](operations.md#large-payloads). The messages go back to the front of
  the queue, are in `waiting` again, and go to the next agent step, which can repeat what the failed
  turn already did. The worker logs `a turn for messages failed`, and the run's trace has a
  `messages not handled` span. Tests: `TestAFailedTurnForMessagesKeepsTheResult`,
  `TestAFailedTurnForMessagesIsInTheTrace`.
- **A blank first reply.** The step still succeeds when its agent's first reply is blank, and its
  `output.text` is empty. A blank reply answers nobody, so when the step started with messages, they wait
  for the next agent step, together with any that came since. The same agent gets no turn for them,
  because it may have acted on them already, such as with a deploy. So an agent that never writes text
  leaves its messages for the next agent. In a loop or a `forEach`, that can be the same agent, which then
  gets them again on each visit or item. When no agent step follows, they stay in `waiting`. Ask such an
  agent to say what it did. Tests: `TestABlankFirstReplyStillCompletesTheStep`,
  `TestABlankFirstReplyLeavesTheMessagesForTheNextAgent`, `TestAMessageOutlivesTheItemThatHadIt`.
- **Side effects.** The first turn's work is done when the message arrives, such as a pushed commit
  or a posted comment. The agent may change it, undo it or repeat it. Only the text asks it not to
  repeat work, so make such work safe to repeat, or put it behind a tool approval.
- **Limits.** Each attempt of a step gives its agent at most five such turns, all within the step's
  `timeout`. No turn starts with less than five minutes of it left, or a tenth of a `timeout` under
  50 minutes. A message that comes too late for a turn waits for the next agent step. When the run
  starts no more agents, the message stays in `waiting`, and the end of the run's Slack thread
  [counts it](slack.md#what-a-reply-gets-back). Tests:
  `TestAnAgentGetsFiveTurnsForMessages`, `TestATurnForMessagesKeepsTheStepsTimeout`.
- **Visits.** The turns are part of one visit, so they don't count toward `maxVisits`. In a stage
  with `continueFrom`, a later visit continues the same session, with these turns in it.
- **`parallel` and `forEach`.** A message sent while one runs waits for the next agent step to start,
  which can be one inside it. No agent in it gets another turn, because nothing says which of them
  the message is for. Test: `TestAMessageDuringAFanOutWaitsForTheNextAgentStep`. When the agent that took
  the message fails, the next one to start gets it.
- **Questions and tool approvals.** A turn that waits for a person hasn't ended. The message comes
  after the answer, and it doesn't answer the question. Test:
  `TestAMessageDuringAQuestionWaitsForTheTurnsEnd`. An interrupt withdraws the question.
- **Stopping.** A run that is stopping gives its agents no more messages, and lists those that
  wait in `waiting`. Test: `TestACanceledTurnForMessages`. When the stop comes during a turn for messages,
  the step reads as `canceled` and keeps the replies it had, with a blank entry last in `output.replies`.
  So [`conversation.result`](stages.md#say-what-a-run-leaves) can say what the agent did. Test:
  `TestAStopDuringATurnForMessagesKeepsTheReply`.
- **The end.** Once the last step ended, a run can stay open for a moment to tell its mailboxes and its lane.
  So can a run that failed before its first step. It refuses messages then, so the sender hears that no agent
  reads the message. Tests: `TestAMessageAfterTheLastStageIsRefused` and
  `TestAMessageToARunThatFailedEarlyIsRefused`.

### Interrupt an agent

`POST /v1/runs/{namespace}/{id}/interrupt` with `{"message": 3}` ends the turn of the agent that works, so
that it gets message 3 now. `message` is the `number` that the inbox answered when the run took the
message. Anyone who may send the run a message may do so, for anyone's message.
The writer [gets a button for it](slack.md#interrupt-an-agent) in the run's Slack thread.

The answer is 202 with the run's ID when the agent gets the message next. It is 409 when there is nothing to
interrupt. That is so when an agent has the message already, no agent works, the agent works in a `parallel` or
`forEach`, the run stops, or the agent has no turn left for messages. A second press does nothing more, whoever
it comes from. While the first one still ends the turn, the second gets a 202 too. Tests: `TestInterruptRun`,
`TestAnInterruptWithoutATurnToEndIsRefused`, `TestRepeatedPressesAddNothingToTheHistory`.

The step cancels the agent's kagent task and starts the next turn in the same session. That turn gets the
interrupted turn's message and `data` again, with every message that waits. Fixed text before it says
that a person interrupted, that nobody refused the call that was cut off, and that the agent should finish the rest of its
task. The task goes along each time, because a turn that is canceled in its first second leaves the
session empty. Tests: `TestAnInterruptGivesTheAgentItsMessageNow`, `TestAnInterruptBeforeTheTurnHasBegun`.

- **The result.** The interrupted turn has no reply, so the next turn's reply takes its place. An
  interrupt isn't a failure and uses up no attempt. Tests: `TestAnInterruptUsesUpNoAttempt`,
  `TestAnInterruptOfATurnForMessagesKeepsTheReply`.
- **An agent that finishes first.** Its reply counts, and it gets the message as it would without an interrupt.
  Test: `TestAReplyThatBeatsTheInterrupt`.
- **An open question or tool approval.** It closes without an answer, and the agent is told to ask again if it
  still needs one. An answer that somebody gives in the same moment can be lost, and then the agent can ask again.
  Tests: `TestAnInterruptWithdrawsAnOpenQuestion`, `TestAnAnswerToATaskThatAnInterruptCanceled`.
- **A command that was running.** The agent's tool call is cut off, but a program that it started can run on
  in the sandbox. kworkflow can't see or stop it. The text tells the agent to check for one.
- **A step that the agent skips.** An agent can read the cut-off call as one that it shouldn't make, and leave out
  that part of its task. The text asks it not to. When a part has to happen, check for it in a
  later step, as [the review loop](stages.md) does with CI.
- **Limits.** The next turn is one of the [five](#a-message-while-an-agent-works) that an attempt has past its first, and
  ends with the step's `timeout`. A press that the run accepted gets its turn also when the first one ends in
  the last five minutes. Tests: `TestAnAgentIsInterruptedFiveTimesAtMost`,
  `TestAnInterruptAtTheLastMinuteGetsItsTurn`.
- **When kagent doesn't take the cancel.** The step asks again until the turn ends or the step times out. A stop or a
  timeout works as it does without an interrupt, and so does a worker that restarts. Tests: `TestAnInterruptThatKagentTakesLate`,
  `TestAnInterruptDoesNotOutliveItsStep`, `TestACrashDuringAnInterrupt`.

## Conversations with an agent

A conversation lets a person talk to one agent over many messages, the way a chat thread
does, with each message continuing the agent's session. The worker runs it as a
`Conversation_v1` workflow. A chat bridge or another client uses three inbox routes. The
[Slack bridge](slack.md#talk-to-an-agent) runs a conversation in each thread with them.

### A message at an approval

A [message](#messages-to-a-run) that ends an approval's task sends the run back to the agent of `messagesTo`, as
[stages](stages.md#send-messages-to-one-agent) says. The approval then asks again, and what its task says decides which
task that is:

- The approval shows a document, and its title, body, document version and `discussWith` are the same as in the visit
  that the message ended: it opens again with the same task ID and its whole deadline. The visit that the message ended is the visit that opens again, so
  `steps.<stage>.visits` doesn't grow. A click on the old post counts for it, because the text is the same.
- Anything of them differs, such as a new version of the document or a title that reads the agent's new `output.data`,
  or the approval shows no document: it opens with a new task ID, and the old ID stays closed. A click on the old ID is
  refused. Without a document the text can stay the same while the work behind it changed, such as a merge approval
  after the coder pushed another commit (`TestWithoutADocumentAMessageOpensANewTask`). The visit is free like any
  visit that a message causes, so it uses up no `maxVisits`.
- Stages between the agent and the approval run again after the message, as they do after a message without a document.
- A [document](stages.md#keep-a-plan-as-a-document) is what keeps the text the same when the agent only answers a
  question, because the approval shows the document and not the agent's last reply. A title that reads
  `steps.<stage>.output.text` changes with every answer, so each answer opens a new task.
- The agent fails, says nothing, or hangs until its `timeout`: it keeps the result it had, and the approval asks again
  for the same text.
- While the agent answers, the approval's step reads `replied`. If the approval shows a document, `reading` in the
  run's status, and in `GET /v1/runs/{namespace}/{id}`, names it (test `TestTheRunSaysWhichApprovalItsAgentAnswersFor`). It stays until the run
  reaches the approval again or starts another stage (`TestTheRunStopsReadingWhenAnotherStageStarts`). Meanwhile the
  Slack thread keeps the approval's post as it was, and ends it with a note if the approval then opens with a new ID.
- A click, the deadline or a stop that comes first stands, as it does without a document. Once the run's history has no
  room for messages to send it back, the approval opens without taking messages.

Tests: `TestAMessageAtAnApprovalOpensItAgainForTheSameText`, `TestAReplyThatChangesOnlyTheTitleOpensANewTask`,
`TestAMessageAtAnApprovalUsesUpNoVisit`, `TestTwoMessagesWhileTheAgentAnswersAreBothRead`.

### Send a message

`POST /v1/conversations/{namespace}/{agent}/{key}/messages` takes
`{"text": "...", "id": "..."}`. It starts the conversation when none is open, or sends the
message to the open one, and answers 202 with the message's turn number, as `{"turn": 3}`.
The reply comes later, through the read route. `id` is optional and makes a retry safe. A
bridge can add [`context`](#context-from-a-bridge) and [`place`](#the-thread-a-message-came-from).

Give each message its own `id`. A second message from the same person with a used `id` counts
as a retry, even when its text differs. The inbox answers 202 with the first message's turn,
and the agent never gets the second text. A bridge can use the chat service's ID for the
message, and must send an edited message under a new `id`.

The caller chooses `key`, such as `<channel>:<thread>`, up to 256 bytes. The inbox scopes
the key to the person who calls it, or to the bridge that acts for them. So everyone a
bridge acts for shares the conversation of one thread, and no one else reaches it by its key.
[Who may talk to an agent](auth.md#who-may-talk-to-an-agent) covers this and the grant each
person needs.

| Status | Meaning |
|---|---|
| 400 | The body isn't JSON, or the key is over 256 bytes or isn't UTF-8. |
| 403 | The person has no grant for this agent, or the caller may not act for them, or a caller that acts for nobody sent `context` or `place`. |
| 404 | The agent doesn't exist, the server doesn't serve its namespace, or tenancy is on and the person may not read the namespace. |
| 413 | The message is over 4 KiB as JSON. |
| 422 | The message is blank, or its `context` is over 32 KiB as JSON or not in the form below, or its `place` lacks a part. |
| 429 | 200 messages wait. Send the message again once a turn finishes. |
| 503 | A retry may succeed. Send the same `id`, because the conversation may have taken the message. The inbox gives up after 20 seconds, such as when no worker runs. |

### Context from a bridge

`context` is what was said in the chat around a message. Only a caller that acts for someone
else may send it, because it says what other people wrote:

```json
{"text": "why?", "id": "C1/1700000003.000100", "context": {
  "at": "2023-11-14T22:13:23.0001Z",
  "messages": [
    {"author": "B0ALERTS", "kind": "bot", "at": "2023-11-14T22:13:20.0001Z", "text": "Disk full"},
    {"author": "bob@example.com", "kind": "person", "at": "2023-11-14T22:13:21.0001Z", "text": "on it"}]}}
```

| Field | Meaning |
|---|---|
| `at` | When the chat service took the message itself. Required. |
| `omitted`, `lastOmitted` | How many messages of the thread from people and bots the bridge left out for length, and when the last of them was sent or edited. |
| `omittedReplies` | How many of its own posts in the thread the bridge left out: `agent`, `decision` and `notice`. |
| `missing` | What the bridge couldn't read: `thread`, `link` or `file`. |
| `files` | The names of the message's own files. |
| `linkedOmitted` | How many messages of linked threads it left out. |
| `requests` | The phrases by which the person can start a run in the chat. The agent is told that it can't start one. |
| `howToStop` | How a person stops the run in this chat, in the bridge's words. Only the [agent that answers in a run's thread](#messages-to-a-run) gets it. |
| `messages` | Each with `author`, `kind` (`person`, `unmapped`, `bot`, `agent`, `forwarded`, `decision` or `notice`), `at` and `text`. A `decision` is what kworkflow asked people, and `outcome` says how it ended or that it is open. A `notice` is a line on what a run did, and `quote` is what its post shows under that line, such as a step's report. A post that begins with a report has an empty `text` and all of it in `quote`. Optional: `edited`, a time, `linked` (`message` or `thread`), `cut` and `files`. |

Send the whole thread each time. The conversation remembers the `at` of the last message whose
turn finished and whose context doesn't lack the `thread`. It gives the agent only what came
later, what was edited later, and what is linked, so a bridge needs no memory. Tests:
`TestTheAgentGetsWhatItHasntHad`, `TestAFailedTurnsContextComesAgain`.

When the agent's session is gone, the same turn opens a new one with the whole `context`
(`TestANewSessionGetsTheWholeThread`). So does the first turn of a new conversation. The turn
after a new session gets the whole `context` once more, because the last reply of the old
session can reach the chat after the bridge read the thread
(`TestAReplyPostedLateReachesTheNewSession`).

A retry with a used `id` keeps the first context, even when the thread has changed
(`TestARetryWithAnotherContextChangesNothing`). When a conversation continues as new
and would carry more than 1.5 MiB, the messages that came last lose their context, `requests` and
`howToStop` included. They still wait, and `missing` tells the agent so
(`TestAFullConversationCarriesItsContext`). The conversation drops a turn's context when the
turn ends, and the read route never returns one (`TestContextEndsWithItsTurn`).

### The thread a message came from

`place` names the chat thread of a message, for a thread that Temporal keeps. Only a caller that acts for
someone else may send it:

```json
{"text": "why?", "id": "C1/1700000003.000100",
 "place": {"service": "slack", "workspace": "T1", "channel": "C1", "thread": "1700000000.000100"}}
```

All four parts are required. The conversation signals the workflow of that thread when the message's turn
ends, and when a question of the agent to a person opens or closes. The signal carries no text. The thread
reads the turn as the person who asked. A thread that has no workflow changes nothing for the
conversation. Like `context`, `place` goes when the turn ends, and the read route never returns it
(`TestAConversationTellsTheThreadOfAMessage`).

### Read the turns

`GET /v1/conversations/{namespace}/{agent}/{key}?after=2` returns the turns after turn 2,
oldest first. Without `after` it returns every turn the conversation still holds. `tasks` lists
up to 20 of the conversation's open human tasks that `GET /v1/tasks` would list the caller, and
`truncated` is true when more match. So a bridge sees a tool approval when it reads as the
turn's `from`. The read adds nothing to the conversation's history. It returns 404 when there
is no such conversation, and 503 after 20 seconds without an answer.

A bridge must not post a failed turn's `error` to the chat. The text can quote the agent, a
tool or a URL inside the cluster. Post a message of your own, chosen by `errorType`.

A client that polls, or that comes back after a restart:

- Sets `after` to the last turn it finished with. A `waiting` or `working` turn changes, so
  read it again until it is `done` or `failed`.
- Reads again until `turns` is empty or holds only turns that aren't finished, because one
  response holds at most 1.5 MiB of turns.
- Starts again from 0 when a send returns a turn number no higher than its `after`. The old
  conversation ended, and a new one under the key counts from 1. A retry can also return an
  old turn's number, so skip the turns whose `n` and `at` you already have.

### List conversations

`GET /v1/conversations/{namespace}/{agent}` lists the caller's own open conversations with one
agent, as `{"conversations": [{"key": "C0789:1700000001.000001", "from": "alice"}]}`. It
lists the ones with a turn that runs or finished in the last 24 hours. `key` is the key the
caller gave, and `from` is who sent the message of the last turn that started. A bridge uses
the list after a restart to find the replies it hasn't delivered. It then reads each
conversation as the person in `from`. It gets the conversations of
everyone it acts for, and never another caller's
(`TestListConversationsShowsOnlyTheCallers`). The person needs the grant that reading needs.
Temporal's list can lag by a second or so, so a turn that just started may be missing.

### How a conversation runs

A namespace, an agent and a scoped key name a conversation. Its workflow ID is
`conv/<namespace>/<agent>/<hash of the scoped key>`. The inbox starts it with Temporal's
update-with-start (`internal/engine/conversation.go:SendConversationMessage`). The workflow's
`conversation` memo holds the namespace, the agent, the key as the caller gave it, and the
bridge or person the key belongs to, because the ID holds only a hash. The list route returns
the key from it. Test: `TestAConversationKeepsItsMemo`.

Each message has an ID, which is its Temporal update ID. The inbox makes it from the caller,
the person and the request's `id`, so two people can use one `id` for two messages. A message
runs once, however many times the caller sends its ID, within these limits:

- Temporal remembers an update ID only in the run that took it, so the conversation keeps
  the IDs of the last 1,000 messages it accepted and carries them through continue-as-new.
  A retry of one of them returns the same turn number and starts no turn, whether that turn
  is waiting, working or finished. Tests: `TestARetriedMessageRunsOnceAcrossContinueAsNew`,
  `TestARetriedWaitingMessageKeepsItsTurnAcrossContinueAsNew`.
- At most 200 messages wait, so every waiting message is among the 1,000. A retry of an older
  message, after 1,000 newer ones, runs again.
- A retry that arrives after the conversation ended runs again, in a new conversation. A new
  conversation starts from the caller's input and knows nothing of the one before. By
  default that takes a retry 6 days late. A caller that sets a short idle timeout must stop
  retrying within it. Test: `TestARetryAfterTheConversationEndedRunsAgain`.

The caller need not retry a message it sends while a run closes. Temporal gives it to the
next run after continue-as-new, or starts a new conversation with it after an idle end.
Test: `TestAMessageSentWhileARunClosesGoesToTheNextOne`.

The conversation runs one turn per message, one at a time, in the order the messages
arrived:

- Each turn runs the `AgentStep` child workflow that agent steps use, with ID
  `<conversation ID>/<first run ID>/t<turn>`. The agent gets one text part: a fixed
  paragraph that explains the format, a blank line, and one line of JSON such as
  `{"from":"bob@example.com","via":"system:serviceaccount:kworkflow:kworkflow-slack","text":"skip the docs change"}`.
  JSON escapes the text, so everything a person types is inside `text`, even a pasted copy
  of the format. With [context](#context-from-a-bridge), the line also has `context`, with
  `omitted`, `missing`, `files` and `messages`, and the paragraph says that it is background.
  An agent with kagent memory searches it with the whole part. Test: `TestASenderCantForgeAnother`.
- A turn continues the session of the turn before it. When that session is gone, the turn
  opens a new one and has `newSession: true`. Test: `TestALostSessionFallsBackToANewOne`.
- A tool approval or a question from the agent opens a human task for the turn's sender
  alone. The task's workflow is the agent's name and its step is `turn`. The task's
  workflow ID has the turn number, as `/t<turn>/`. The step doesn't, because the step is a
  label of `kw_human_tasks_total`. Tests: `TestAToolApprovalAsksTheSender`,
  `TestAConversationOnTheDevServer`.
- A turn may take an hour, a person's answer included. A tool approval left unanswered past
  the turn's deadline is a "no", as in an agent step.
- A turn that fails records the error, and the next turn continues the same session. Test:
  `TestAFailedTurnLeavesTheConversationOpen`.
- A turn whose last reply may be lost asks the agent once to finish, as
  [an agent step does](#when-the-last-reply-is-lost). Test: `TestATurnsLostReplyIsAskedForAgain`.
- A message that arrives during a turn waits and becomes a later turn. Test:
  `TestAMessageDuringATurnWaitsForTheNextTurn`.
- At most 200 messages wait, and at most 900 KiB of them in the JSON that Temporal stores, where a `<`, `>`
  or `&` takes 6 bytes (`TestAConversationCarriesMessagesOfAngleBrackets`). The conversation refuses the
  next one with `NoMoreMessages`.
  It still answers a retry of a message that already waits
  (`TestAFullConversationStillAnswersARetry`). The conversation also refuses a message with
  no sender, a blank one, and one over 4 KiB as JSON, as a run does. It refuses with
  `Ineligible` a message whose `system` is not `inbox`, such as an agent's or one that
  names no system, because a tool approval goes to the sender as an inbox user. Test:
  `TestTheConversationRefusesWhatItCantTake`.

Each turn has these fields:

| Field | Meaning |
|---|---|
| `n` | The turn number, from 1. |
| `from`, `via` | The sender, and the caller that sent the message for them, when there was one. |
| `at` | When the conversation accepted the message. |
| `text` | The message. |
| `state` | `waiting`, `working`, `done` or `failed`. |
| `reply` | The agent's reply to a done turn. |
| `error` | Why a failed turn failed. It can quote internals, so don't show it in a chat. |
| `errorType` | The failure's type alone, such as `AgentFailed`. Empty when the failure has none. |
| `newSession` | The turn opened a new session because the old one was gone. |

A turn adds about 16 events to the history, measured on the dev server. It adds at most about
340 KB: the message and its context in its update and in the turn's input, and a reply of up
to 256 KiB. A turn that opens a new session adds up to about 40 KB more. A
conversation continues as new after 100 turns, about 1,600 events, or sooner when Temporal
suggests it because the history is large. The new run gets the session, the remembered
message IDs, the waiting turns and the last 10 finished turns. When those turns pass 1.5 MiB
as JSON, it drops the oldest finished ones. A reader more than 10 turns behind loses the
replies it didn't read. Each run records how many turns it runs, so a later default doesn't
change how an open conversation replays. Tests:
`TestAConversationContinuesAsNewWithItsSession`,
`TestALargeConversationCarriesAndReturnsWhatFits`.

Each turn runs in the trace of the message that asked for it, as
[Traces](operations.md#traces) describes.

A conversation ends after 6 days with no turn waiting or running. kagent deletes a session
after 7 days idle by default (`sessions.idleTtl`), and the agent step's session budget uses the
same 6 days for the same reason. Ending sooner would drop a session kagent still holds.
Ending later would keep a session ID that kagent may already have deleted. The next message
under the key starts a new conversation in a new session, from turn 1. Tests:
`TestAnIdleConversationEnds`, `TestAConversationOnTheDevServer`.
