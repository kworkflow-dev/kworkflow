# The Slack bridge

The Slack bridge posts each run to a thread in a Slack channel and lets people act on the run
from that thread as themselves. It runs as the `kworkflow slack` component, which the chart
installs when `slack.enabled` is set. It is off by default.

What the bridge does:

- **Threads.** It opens one thread per run in the run's channel. In the thread it posts each
  stage the run enters, with the visit number, and the run's end. It reads runs by polling
  the inbox every `slack.pollInterval`, 5 seconds by default. It misses a stage that starts
  and ends between two reads.
- **Replies.** A reply in a run's thread goes to the run as a
  [message](runtime.md#messages-to-a-run) from the person who wrote it. The bridge adds a
  check mark to a reply the run accepted, and tells the person when the run refuses it. A
  reply also sent to the channel counts, and so does the text of a reply with a file. The
  run takes only text, so the bridge tells the person when a reply has a file and no text.
- **Tasks.** It posts an open human task with Approve and Reject buttons, or with a button
  for each choice of a question that takes one answer. A click answers the task as the
  person who clicked, so the task's policy and `excludeInitiator` decide as they do in the
  inbox. The bridge says who answered once, in the task's own thread. If Slack refuses that
  note, the bridge tries again at each poll, even after the run ends, or at the next click.
  When the inbox fails before it confirms a click's answer, the bridge tells the person who
  clicked that the inbox may or may not have taken it. A task can also leave the reader's
  open tasks with no note from a click. Someone answered it in the inbox, it timed out,
  the run ended, or the inbox took a click's answer without confirming it. The inbox
  doesn't say which, so the bridge says once that the task is no longer open.
  A task that one click can't answer, such as a free-text question or several questions,
  says to answer it in the inbox.
- **`/kw runs`** lists the runs the person may read.
- **`/kw start <namespace>/<workflow> [JSON input]`** starts a run of a Workflow whose
  `allowedStarters` names the person. See [starting a run](runtime.md#starting-a-run).

A Slack user acts only through the person the bridge's config maps them to. Anyone else in
the channel can read the threads, and the bridge tells them, only in the thread they used,
that they can't act.

## Set it up

You need a Slack workspace where you may install apps, and the kworkflow chart with
`server.inboxTokenReview.enabled` set.

1. Create the app. In Slack's app settings, choose **Create New App**, then **From a
   manifest**, pick the workspace, and paste [slack-app-manifest.yaml](slack-app-manifest.yaml).
2. Install the app to the workspace from **Install App**. Copy the **Bot User OAuth Token**,
   which starts with `xoxb-`.
3. Make the app-level token. Under **Basic Information**, in **App-Level Tokens**, generate
   a token with the `connections:write` scope. It starts with `xapp-`. The manifest can't
   create this token.
4. Put both tokens in a Secret in the release namespace:

   ```sh
   kubectl -n kworkflow create secret generic slack-tokens \
     --from-literal=botToken=xoxb-... --from-literal=appToken=xapp-...
   ```

5. Invite the bot to each channel the bridge posts to, with `/invite @kworkflow`. The bot
   posts only to channels it is a member of.
6. Set the chart values and upgrade the release:

   ```yaml
   server:
     inboxTokenReview:
       enabled: true
   slack:
     enabled: true
     tokensSecret: slack-tokens
     people:
       # slack:<team ID>/<user ID>: the inbox person the Slack user acts as.
       "slack:T0123ABCD/U0456EFGH": {user: alice@example.com, groups: ["oidc:payments"]}
     channels:
       - namespace: payments
         name: release-review   # a WorkflowTrigger's name, or a Workflow's for /kw start
         channel: C0789IJKL
         reader: {user: payments-bot@example.com, groups: ["oidc:payments"]}
   ```

A user's ID is under **Copy member ID** in their Slack profile. The team ID is in the
workspace's URL in Slack's web client, `https://app.slack.com/client/T…/…`. A channel's ID
is at the bottom of its **About** tab.

## How runs find their channel

A run's ID is `run/<namespace>/<name>/<suffix>`. `<name>` is the WorkflowTrigger that started
the run, or the Workflow for a run that `/kw start` or `POST /v1/runs/{namespace}/{workflow}`
started. Each item in `slack.channels` takes the runs whose namespace and name match it. An
item without `name` takes the namespace's runs that no other item names. A run that no item
matches gets no thread. Two items can't have the same namespace and name, so each run has
one reader. To show a channel the tasks of several groups, give its one reader all of them.

The mapping lives in the bridge's config, not in the Workflow, because the inbox shows a
run's ID and not its Workflow. Reading the Workflow behind a trigger would need the bridge
to read WorkflowTriggers in every namespace. A channel per trigger also lets one Workflow
post its scheduled runs and its runs from GitHub to different channels.

## Who the bridge acts as

The bridge signs in to the inbox with a projected token for its ServiceAccount, with the
audience in `server.inboxTokenReview.audience`. The kubelet rotates the token, and the bridge
reads it again on every call. A ServiceAccount may act in the inbox only for a person, named
with `Impersonate-User` and `Impersonate-Group`
([impersonation](auth.md#who-may-send-a-run-a-message)).

- **Reading runs.** For each channel, the bridge lists and reads runs as the channel's
  `reader`. So the channel shows the runs in namespaces the reader may read, and only the
  tasks assigned to the reader or one of the reader's groups. Put the reader in the groups
  your Workflows' `humanPolicies` assign, or no buttons appear. Everyone in the channel sees
  what the reader sees. With tenancy on (`tenancy.invokerServiceAccount` set), the inbox
  shows a person only the runs in namespaces where Kubernetes RBAC lets them `get`
  Workflows, so give each channel's reader that permission in the namespace it reads
  ([who sees runs](auth.md#who-sees-run-data)).
- **Acting.** A reply, a click or a `/kw` command runs as the person that `slack.people`
  maps the Slack user to, with that person's groups. The inbox takes at most 32 groups for
  one person and refuses the call with 400 past that. The key's team is the user's own
  workspace, which Slack sends as `user_team` in a reply and `user.team_id` in a click.
  Only members of the workspace that installed the app can run a command, so a command's
  `team_id` is theirs. A Slack Connect user from another workspace is unmapped unless
  `slack.people` names them under their own workspace.
- **The grant.** The chart renders a ClusterRole that grants `impersonate` on `people` and
  `peoplegroups` in `inbox.kworkflow.dev`, limited by `resourceNames` to the users and groups
  in `slack.people` and the channels' readers. It grants nothing in the cluster. A person who
  isn't in the grant gets 403 from the inbox, and the bridge tells them so.

An impersonated person has no GitHub or Kubernetes account, so a task that sets
`excludeInitiator` refuses every answer through the bridge, unless the run was started
through the inbox. [Answering for someone](auth.md#who-sees-and-answers-a-task) explains why.

## Limits

- **Restarts.** The bridge keeps each run's thread in memory and in Slack. Each message it
  posts in a thread carries [message metadata](https://docs.slack.dev/messaging/message-metadata)
  of type `kworkflow_post` that names the run and what the message is. The chart restarts the
  bridge when its config changes. Before the bridge opens a thread for a run, it looks for
  one. It reads the channel's history back to an hour before the run's start, once for all
  the runs a poll lists without a thread. When it finds the run's thread, it reads the
  thread once and keeps using it. It posts no stage, task or note a second time. A reply in
  the thread reaches the run. A click on a task posted before the restart says in the
  thread who decided. A run that closed while the bridge was down gets its end in its
  thread. The bridge reads only its own bot's messages, so another app can't take over a
  run's thread.
  - The bridge polls once before it connects to Slack. It opens no thread for a run until
    it has read the channel's history for it, and it tries again at each poll. If the inbox
    or Slack fails during that first poll, the bridge connects without the thread. It ignores
    a reply sent before it has the thread. A click in that time tells only the person who
    clicked who decided, and the thread later says the task is no longer open.
  - A note the bridge hadn't posted yet, such as one Slack refused, is lost in a restart.
    The inbox doesn't say who decided a task, so the bridge can't post that note again. The
    thread later says the task is no longer open.
  - Messages that a bridge from before this change posted have no metadata. After an
    upgrade, a run started before it gets a new thread, as before. The manifest adds the
    `metadata.message:read` scope, so reinstall an app made from an older manifest.
  - After a restart, a run that no list shows gets nothing in its thread until a list shows
    it again.
  - The thread shows the tasks of the channel's reader. When a config change gives the
    channel a reader who isn't assigned a task the thread shows, the thread says the task
    is no longer open, though its buttons still work for the people it's assigned to.
  - Slack's limits for reading history are 50 or more calls a minute and 999 messages a
    call for an app made from the [manifest](slack-app-manifest.yaml) for one workspace.
    The bridge reads one page of history per 999 top-level messages in the window, and one
    page per thread it reuses, so a quiet channel takes a few calls after a restart and one
    call for each new run. Slack gives an app distributed outside its Marketplace 1 call a
    minute and 15 messages a call, and the bridge starts a read again from its first page
    after a refused call. Such an app finds no thread in a window of more than 15 messages,
    so the bridge needs the manifest's app for one workspace.
- **One replica.** Two bridges would each open a thread for every run. The chart runs one,
  and stops the old pod before it starts a new one.
- **Socket Mode only.** The bridge's handlers take events, clicks and commands from any
  transport, and the Socket Mode client acknowledges each one before it hands it over. An
  HTTP mode that verifies Slack's signing secret could feed the same handlers. It isn't built.
- **Answered buttons stay.** After a task is answered, its buttons stay in the thread. A
  second click on the same button by the same person gets a note, which only they see, that
  the task is already decided. Any other click gets the inbox's refusal.
- **One page of runs.** For each channel, the bridge reads one page of runs from the inbox,
  as [`GET /v1/runs`](auth.md#who-sees-run-data) describes. When the inbox says the list is
  cut short, the bridge logs a warning and opens no thread for a run past the end of the
  page. When a run that already has a thread drops off the page, the bridge reads that run
  on its own, up to 20 such runs each poll, so its thread still gets its stages and its end.
- **Many open tasks.** A run's page in the inbox lists at most 20 of the reader's open
  tasks. While a run has more, the bridge can't tell which tasks closed, so it posts no
  "no longer open" notes for that run.
- **Memory.** The bridge forgets a run's thread 25 hours after the run closed. The inbox
  lists a closed run for 24 hours, and the extra hour covers clocks up to an hour apart.
  The bridge forgets the thread sooner when the reader can't read the run in 3 polls in a
  row. After that it ignores replies in the thread until the reader can read the run again
  while the list still shows it. Then the bridge reads the channel's history, finds the
  thread and uses it again. A run whose reads keep failing and passing costs a history read
  and a thread read each time. If notes are still waiting when it forgets a thread, it logs
  an error that names their tasks. When Slack refuses the run's end note 10 times, the
  bridge logs an error and stops trying.
- **Lost answers from Slack.** The bridge ends a call to Slack or the inbox after 30
  seconds, so one call that hangs doesn't hold up every channel. It counts a post as failed
  when Slack's answer to it is lost, such as on a timeout, even if Slack stored the message.
  It tries the post again, so a lost answer to the run's first post opens a second thread at
  the next poll, and a restart keeps the newer one. A lost answer to a task or a note shows
  it twice. A task whose post failed still counts as shown, because someone may click it. So
  a click on it gets its note, and when it leaves the open tasks the thread says it is no
  longer open, even if Slack never showed it. The bridge doesn't post a task again while a
  click on it waits on the inbox, or once it has a note. The inbox lists a decided task
  until the task finishes its notification and audit, which can take minutes. A second post
  would show live buttons under the note that says who decided.
- **Mentions.** A mention reaches the run in Slack's form, such as `<@U0456EFGH>`.

Test: `TestBridge` in `internal/slackbridge` runs the bridge against a fake Slack and the
real inbox handler on the Temporal dev server. `TestBridgeRestart` restarts it while a run
waits on a task, and `TestRestartReusesThreads`, `TestPollWaitsForTheScan` and
`TestRestartFindsARunListedLater` cover the restart limits above.
