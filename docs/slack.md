# The Slack bridge

The Slack bridge posts each run to a thread in a Slack channel and lets people act on the run
from that thread as themselves. It also lets people talk to an agent. It runs as the
`kworkflow slack` component, which the chart installs when `slack.enabled` is set. It is off
by default.

What the bridge does:

- **Threads.** It opens one thread per run in the run's channel, unless the Workflow says that the run
  [starts quiet or stays out of Slack](#runs-that-start-without-a-thread). The first message says what
  the run is about, what it does now, and which steps are done and which are left. The bridge
  changes that message as the run goes on, and posts a short message when the run moves on. While an
  agent works, the thread also shows Slack's own status line, such as "kworkflow is working:
  Write the plan". Temporal keeps the thread, and the run
  [tells it](runtime.md#how-a-run-tells-its-chat-thread) when something changes. See
  [what a run's thread says](#what-a-runs-thread-says) and
  [the status line](#the-status-line).
- **Replies.** A reply in a run's thread goes to the run as a
  [message](runtime.md#messages-to-a-run) from the person who wrote it, and the bridge answers it
  in the thread. See [what a reply gets back](#what-a-reply-gets-back).
- **Stop.** The thread's first message has a Stop button while the run is open. See
  [stop a run](#stop-a-run).
- **Discussions.** With
  [`conversation.messagesTo`](stages.md#send-messages-to-one-agent), an approval says that a reply in the
  thread can ask a question or request a change. A reply takes the buttons away, even
  one that says "approved", and a line in their place says so. When the run
  comes back to the approval, the thread shows it as a new task with its own buttons. The
  agent's answer shows there if the Workflow puts it in the approval's `body`. Test:
  `TestTheThreadOfAReplyAtADecision`. The run doesn't get a reply that
  [names a colleague and not the bot](#talk-to-each-other-in-a-runs-thread), such as "Yes, @bob agreed".
  Mention the bot as well.
- **Tasks.** It posts an open human task with Approve and Reject buttons, or with a button
  for each choice of a question that takes one answer. A click answers the task as the
  person who clicked, so the task's policy and `excludeInitiator` decide as they do in the
  inbox. Once the task is over, the bridge changes the task's message. The title stays, and
  one line replaces the buttons and says how the task ended. When the inbox fails before it
  confirms a click's answer, the bridge tells the person who clicked that it doesn't know
  whether the answer went through. They can answer the same way again, and it counts once. An approval's `body` shows as Markdown under the title, with a quote bar. The
  thread shows at most 700 characters of a body over 1,000, up to the end of a paragraph where it can. Above the buttons it then says "This is only
  the start. Read the rest in the inbox before you decide." Once the task is over, a body over 500 characters is cut to
  350, and the post still says when people saw only the start. Test:
  `TestADecisionWithABody`. A task that one click can't answer, such as a free-text question,
  several questions or a question with an empty choice, says to answer it in the inbox.
- **Agents.** A person mentions the bot in a channel, or writes to it directly, and an agent
  answers in the thread. See [Talk to an agent](#talk-to-an-agent).
- **Requests.** A person asks the bot for a run, such as "@kworkflow fix issue 78", and the run
  uses the thread of that message. See [Ask for a run](#ask-for-a-run).
- **`/kw runs`** lists up to 20 of the runs the person may read, newest first. Runs that another
  run called come after the others, and the first line counts them.
- **`/kw start <namespace>/<workflow> [JSON input]`** starts a run of a Workflow whose
  `allowedStarters` names the person. See [starting a run](runtime.md#starting-a-run).
- **`/kw whoami`** tells the person, and nobody else, whom kworkflow takes them for: their
  name, groups and accounts from their
  [Person record](auth.md#people-and-their-records). A person whom
  kworkflow doesn't know reads their Slack account in the form that a record takes, to pass on to
  an operator. A person whose record is suspended or broken reads that the bridge can't act for
  them. When the server refuses the bridge's question, the person reads that the bridge isn't
  allowed to look them up, and with a server that is older than Person records, that the bridge
  can't tell.

### Ask for a run

A Workflow's author declares the phrases that ask for a run, in
[`spec.allowedStarters.requests`](runtime.md#starting-a-run):

```yaml
allowedStarters:
  policies: [maintainers]
  requests:
    - text: fix issue <issue:number>
      input: {repo: acme/shop}
  concurrencyKey: ${{ input.repo + '#' + string(input.issue) }}
```

A maintainer then writes this in the channel that shows the Workflow's runs. The checklist and
all else about the run are in the thread of the message:

```text
@alice       @kworkflow fix issue 78
  kworkflow  Fix an issue
             ⏳ Write a plan
             ⚪ Approve the plan
             ⚪ Write the fix
```

The bridge compares the message with the phrases. No model reads it. Case, extra spaces,
"please", bold, code formatting, and dots, commas, colons, semicolons or exclamation marks around the words don't matter. The run starts as the person who wrote the message, by the same
[checks](auth.md#who-may-start-a-run-in-the-inbox) as `/kw start`. What the person gets:

| The message | What happens |
|---|---|
| is a phrase and nothing more, and one Workflow takes it | The run starts at once |
| begins with a phrase and says more, or has a file | A card in the thread shows the Workflow and all of its input, with Start and Cancel. Start starts exactly that. Only the person who asked can press them. The card says what it leaves out, such as `Left out: "in other/repo"` |
| asks "can you", or has a question mark, a strikethrough, quotes or parentheses around its words | The same card, because its writer may not mean it |
| has a link in place of a number | The same card, or a private note when the link is to somewhere else |
| asks for work that is [already under way](#the-same-work-asked-for-twice) | A private note with a link to that run's thread |
| is a phrase with a value missing or of the wrong kind | A private note: "I need a number for issue, so I started nothing. Write it like this: `fix issue <issue>`" |
| is a phrase of several Workflows | A private note with the `/kw start` line for each |
| is anything else | The channel's [agent](#talk-to-an-agent) answers it. In a channel without one, a private note lists the phrases the person can use |

Tests: `TestAnAskedRunHasOneThread`, `TestACardStartsWhatItShows` and `TestWhatAnAskGets`.

A person whose [Person record](auth.md#what-a-suspension-stops) is suspended gets none of these. A private
note tells them to ask an operator. The bot doesn't act on the message later, except when no event brought it or
when a thread had already admitted it. [What a suspension doesn't stop](auth.md#what-a-suspension-doesnt-stop)
has both cases.

- **A link in place of a number.** `fix issue https://github.com/acme/shop/issues/78`
  gets a card for issue 78 when the link's path begins with a text of the run's input, here
  `acme/shop`. It never starts a run by itself, because the Workflow doesn't say which site its issues
  are on. For a link to any other path, a private note names the link and
  the input, and there is no card.
- **Almost a phrase.** `fix issus 78` goes to the agent. Under its reply, the bridge adds "I
  started nothing for that message. To start a run, write `fix issue <issue>`", whatever the agent
  says. The agent also gets the
  phrases that the person can use, unless its `context` is `none`, and is told
  that it can't start a run (`TestWhatAnAskGets`, `TestHowToGoOn`).

- **Where.** Asking works in the channel that `slack.channels` gives the Workflow's runs, and only
  for Workflows the person may start. Mention the bot, or reply in a conversation with the
  agent. It doesn't work in direct messages. There, use `/kw start`.
- **In a thread with other messages.** The run takes the thread over from the message or the click
  that started it, and the thread says "From now on, replies here are
  about this run." The channel's agent still posts a reply it was working on, and answers nothing later in the
  thread (`TestARunStartsInAConversation`). When the Workflow names
  [an agent that answers](#an-agent-that-answers), that one answers from then on. What was said
  before isn't sent to the run, unless the phrase has [`threadInput`](#give-the-run-the-conversation). The agent
  that answers sees it, with the message that asked for the run
  (`TestARunInAThreadThatWasThere`).
- **One thread, one run.** In a run's thread, even one that is over, a request starts nothing, and
  a private note says so. Ask outside the thread to start another. That note is the only answer:
  the run doesn't get the message, and its agent doesn't answer it. If you meant it for the run, say it
  in other words.
  Two kinds of reply go to the run like any other, without a note (`TestARequestInARunsThread`):
  - One that says more about the work that the run was asked for, such as "fix issue 78 with fewer
    changes". When a trigger or `/kw start` started the run, the bridge compares the Workflow and
    looks for each value, such as the 78, in the run's title. The reply gets the note when the title
    lacks one (`TestARequestWhereATriggerStartedTheRun`). When the bridge can't read the run, the reply
    goes to the run (`TestAThreadThatStaysUnread`).
  - One to a phrase that ends in a `<name:text>` value, because any words fit such a phrase.
- **One note for each message.** In a run's thread, a message gets one private note, even when Slack
  delivers it twice (`TestAMessageComesTwice`). The exception is a writer whom the run refuses for their rights or
  access. They get one note for the thread, not one for each message (`TestARefusedWriterHearsOnceInPrivate`), except as
  the table [below](#what-a-reply-gets-back) says.
- **One request, one run.** A message that Slack delivers twice, a second press or a worker that
  dies after the start starts no second run (`TestAClickOnStart`, `TestTheWorkerDiesAfterTheStart`).
- **When nobody knows whether it started.** The inbox can start a run and its answer can get lost.
  The person gets a private note that says so, and until the bridge knows, a request from anyone
  else in that thread starts nothing (`TestAStartWhoseAnswerIsLost`).
- **When the inbox doesn't answer.** The bridge can't tell a request from a message to the agent, so
  it does nothing with a mention or a reply in a conversation, and a private note says to send it
  again.
- **A message that its writer deletes or edits.** A card quotes the message, so the card goes, and a
  line in its place says to ask again (`TestACardGoesWithItsMessage`). The thread finds the card by reading the chat, so the card stays when
  Slack refuses that read or when the message changes while no bridge has a connection. If its message was deleted, a
  click on such a card starts nothing, and the card goes then
  (`TestACardWhoseMessageIsGoneStartsNothing`). A run that has started goes on, and its thread stays. To
  end it, [stop it](#stop-a-run).
- **An old card.** Start is refused when the Workflow changed after the card, or when the person
  may no longer start it. The card then loses its buttons. Ask again to get a new one
  (`TestAnOldCard`).

#### The same work asked for twice

Without `concurrencyKey`, two messages that say "fix issue 78" start two runs, which can push to one
branch. With it, the second person gets a private note, "This is already under way, so I started
nothing new", with a link to the thread of the run that is open. Start on a card and `/kw start` give
the same private answer, and the card loses its buttons (`TestASecondAskGetsTheOpenRun`). So does a
request for work that a trigger with the same key started.
[Concurrency keys](runtime.md#runs-that-people-and-agents-ask-for) says how to share a key with a
trigger.

#### Give the run the conversation

A phrase with `threadInput` gives the run what the thread said, under that key of its input:

```yaml
requests:
  - text: build this
    threadInput: talk
```

When a maintainer writes `build this` in a thread, the run starts as that maintainer. `spec.conversation` is
a different thing: the run's own thread. A Workflow that [declares its inputs](runtime.md#declared-inputs) also
declares this key, as `{name: talk, type: object, default: {}}`. The default is for runs that start another way.
`input.talk.messages` is a list, so that an expression can tell who said what,
and a prompt gets the JSON that the channel's agent gets:

```json
{"omitted": 0,
 "messages": [
   {"author": "bob@example.com", "kind": "person", "at": "2027-01-01T10:00:00Z", "text": "the button is too small"},
   {"author": "alice@example.com", "kind": "person", "at": "2027-01-01T10:02:00Z", "text": "build this"}]}
```

Messages have the fields that [the agent reads](#what-the-agent-knows-of-a-thread), and `missing` lists
what the bridge couldn't read or left out. The bridge reads the thread up to the moment of the click on the card,
or up to the phrase when there is no card, and the messages of the same channel that people linked in the thread, not those that
bots linked. Links of people with a record come first, and the newest first among them, up to three. A link over the limit is
in `missing`, and so is one to another channel, which doesn't use up the limit. A forwarded message
can carry text from another channel. In a channel without a thread, the value is the phrase's own message. What others said is not the starter's word, so put it in an agent step's `data`, as the
[example](../examples/review-panel/README.md) does.

- **Size.** At most 32 KiB, and less when the run's other input is large. The oldest messages after the first of the
  thread go until the input fits the run's [64 KiB](runtime.md#starting-a-run). `omitted` counts them. When not even
  the phrase's own message fits, no run starts, and the person hears: "I can't start that: there is no room left for
  this message beside the rest of the run's input, so I started nothing. Write less after the phrase, or ask an
  operator to shorten the phrase's input."
- **Who can read it.** Everybody who can read the run, whether or not they were in the channel. It is in
  Temporal's history as part of the input. [What a run keeps of a thread](auth.md#what-a-run-keeps-of-a-thread)
  has the rest.
- **When the thread or a link can't be read.** No run starts, and the person hears within 30 seconds, in a private note: "I can't start that: I couldn't read this thread, so I started nothing. Ask again in a minute", or
  "... I can't read this thread, so I started nothing. Ask an operator to check my access to this channel". A link that
  Slack refuses, or a linked thread with a post that the bridge didn't write, goes to `missing` instead. Only the first try
  says that nothing started. A later try may follow one that started the run and lost the answer, so a failed read
  waits, and the thread says that it isn't sure. A message that Slack delivers twice, or a bridge that restarts
  between the read and the start, gives one run, with what the first read found.
- **The card.** It doesn't say "Left out" for a phrase with `threadInput`, because the run has that message.
- **A command reads no thread.** Where a note would show a `/kw start` line, it says to write the phrase here
  instead, or that an operator has to change one of two identical phrases.

Tests: `TestARunThatReadsItsThread`, `TestARunWithoutAThreadReadsOneMessage`, `TestARunThatReadsALinkedMessage`,
`TestARunThatCannotReadItsThread`, `TestAnEarlierTryThatCannotReadTheThreadWaits`, `TestATryAfterAnEarlierOneSaysSo`,
`TestAReadThatHangsEndsWithinTheTimeOfACall`, `TestLinksOfStrangersAndOfOtherChannelsDoNotUseUpTheLimit`,
`TestALinkedThreadWithAPostWithoutMetadataIsMissing`, `TestWhatOthersSaidWhileTheCardWasOpenDoesNotCrowdOutThePhrase`, `TestARunWhoseMessageSlackDoesNotShowYet`,
`TestARunFollowsTheLinksOfTheWholeThread`, `TestALinkThatCannotBeReadForNow`, `TestTheThreadGoesUpToTheClick`,
`TestARunWithNoRoomForItsMessage`, `TestALongThreadFitsTheRunsInput`, `TestWhatAnAskGets`,
`TestACardReadsTheThreadUpToTheClick` and `TestAThreadInputReachesTheRun`.

#### Start it with a button

A request with `button` gets a button under my newest reply in a conversation where nobody has started a run, so that
people who talked until it is clear what to build don't need to write the phrase:

```yaml
requests:
  - text: build this
    threadInput: talk
    button: Build this
```

A press is the phrase, written by the person who pressed, in that thread: the same lookup, checks, ambiguity, version,
outage handling and first words in the thread, and the same private answers when it is refused (`TestAPressIsThePhrase`).
The button holds only the phrase, so a forged one asks for what that person could have written.

- **Which replies.** Only the newest. A newer message of mine takes the button away, and a press on a reply that the
  thread knows to be older gets "This is already settled" that only the person sees. A thread that doesn't know the reply,
  because the answer to its post got lost, takes the press (`TestAnOldReplyHasNoButton`,
  `TestAPressIsOldOnlyWhenTheThreadKnowsANewerMessage`, `TestAPressOnAReplyTheThreadNeverSawStartsTheRun`). It counts when
  the press arrives, not at a retry. A reply that takes several Slack messages gets none (`TestWhereTheButtonShows`).
- **Who sees it.** Everybody in the thread, because Slack shows one message. The check is the presser's. A press is never
  talk: when the phrase is gone or the person may not start it, they get "You can't start this, or it's no longer
  offered." that only they see, the agent hears nothing and the button stays
  (`TestAPressThatIsNoLongerOfferedIsNotTalk`, `TestAPressOfSomeoneWhoMayNotStartIsNotTalk`). The buttons are those of the phrases that work in
  that channel for the person whom the reply answers, at most three in the order of the list
  (`TestTheButtonsAreAtMostThree`). There are none in direct messages, where phrases don't work either.
- **Only a phrase without values.** A phrase with `<name>` needs text, so the compiler refuses `button` there.
- **Twice.** The run's key is my reply, so presses on one reply start one run. A later press gets a private answer, and
  the button goes (`TestAPressStartsOneRunAndTakesTheButtonAway`, `TestAPressInAThreadThatARunTookOver`).
- **The input.** With `threadInput`, the run reads the thread up to the press. It needs no message that the reply answered
  (`TestARunStartedByAPressReadsTheThreadUpToThePress`).
- **A person I can't match.** A stranger who presses is told so (`TestAStrangerWhoPressesIsTold`).
- **Slack takes no blocks.** The reply goes out as text without the button (`TestAnAnswerStillGoesOutWhenSlackTakesNoBlocks`).
- **The agent.** It reads my reply's words and not the button.

### What a reply gets back

Every reply in a run's thread goes to the run, whatever it says, except the word `status` alone,
a [request to stop](#stop-a-run), a [request for another run](#ask-for-a-run) and a
[message to someone else](#talk-to-each-other-in-a-runs-thread). The thread says in one post where the run is and what became of
the replies since its last answer. Several quick replies get one answer:

```text
@alice     What's the status?
kworkflow  I'm on Write the plan. I'll read your message when I finish what I'm doing, if there's time.
```

The bridge writes this answer from the run's state. No model reads the reply, so a question gets
the same answer as a request, unless the Workflow names [an agent that answers](#an-agent-that-answers). Tests: `TestEveryReplyGetsAnAnswer` and
`TestReplies`. The answer has two parts:

| Where the run is | When |
|---|---|
| "I'm on *Write the plan*." | The run is in that step or stage |
| "I'm waiting for a decision: *Approve the plan*. A reply here doesn't decide it." | An approval is open that a message doesn't end |
| "I'm waiting for an event: *Wait for CI*." | The run is at a `waitEvent` step |
| "I'm on *Write the plan*, and I'm waiting for an answer. A reply here doesn't give it." | An agent asked a question or needs an approval for a tool, and the channel's reader can see it |
| "I'm on *Write the plan*. That failed, and I'll try again soon." | The step's agent failed, and the step [waits to start it again](runtime.md#when-the-step-tries-again) |
| "I'm between two steps." | The run is in no step |

| What became of the reply | When |
|---|---|
| "I'll read your message when I finish what I'm doing, if there's time." | An agent works on a step, and gets the message as [another turn](runtime.md#a-message-while-an-agent-works). The writer can [interrupt it](#interrupt-an-agent) |
| "I'll read your message later, if I get to it." | No agent takes the message now, because the run waits, is in a `parallel` or `forEach`, or its agent has had five turns for messages or is near its step's `timeout`. With `conversation.messagesTo`, only the agents it names take it. The run can end before another agent starts |
| "I couldn't answer your message. I'll try again later, if I get to it." | The message [sent the run back](stages.md#send-messages-to-one-agent) from a step that isn't an approval, and the agent failed or said nothing |
| "Got your message." | An agent has got the message since |
| "Got your message. I'll go back to *Write the fix* with it." | A `waitEvent` step is open, and the message ends it, because the Workflow sets [`conversation.messagesTo`](stages.md#send-messages-to-one-agent). The line has no first part |
| "I'll read your message when *Review the fix* is done." | A step runs that takes no messages |
| "I can't go back to an earlier step for messages any more, so I'll read your message later, if I get to it." | The run's history has [no room to go back](stages.md#send-messages-to-one-agent) for a message |
| "I'm stopping, so I won't read your message." | Someone stopped the run after it took the message |
| "I've stopped taking messages." | The run is stopping, or it has taken its 200 messages |
| "This is over. I'm not reading here any more. Mention me in another thread or channel if you need something new." | The run ended before the message came |
| "I can't take messages from you here. Ask an operator if you need to write to me." | `allowedSenders` doesn't let Eve send. Only Eve sees it, as a private note, once for each thread (`TestARefusedWriterHearsOnceInPrivate`). It comes again after the run took a message from her. The thread tries for a few minutes and then gives up, and Eve hears it with her next message. It holds up no post. If the thread said in public that a message of hers waits, she gets a note after that line, even when she had one before (`TestALateLineComesBeforeTheNote`) |
| "I couldn't take your message: this is long over, or you don't have access to it." | Eve has no access to the run. A private note, as above (`TestAReplyAfterTheEnd`) |
| "I can't match your account here to a kworkflow user" or "I can't act for you right now" | Eve's account has no [Person record](auth.md#people-and-their-records), or the record is suspended. A private note, but it comes for each message |
| "@eve, too many messages are waiting, so I didn't take yours. Send it again later." | The thread says it with Eve's name, as it says that the message is over 4 KiB, that it has only a file, or that the bridge doesn't know whether the run got it |

When the run ends while messages wait, its last line counts them, such as "2 messages still
waited for me." (`TestTheLastLineCountsAMessageOnce`). That holds for a run that completed, failed or
was cancelled. It includes a message whose turn [failed](runtime.md#a-message-while-an-agent-works),
and one whose agent failed, because the next agent would have got it.

A reply also sent to the channel counts, and so does the text of a reply with a file. After the bridge
[loses its connection to Slack](#limits) and gets a new one, the thread takes and answers the replies
written in between (`TestWhatNobodyDelivered`).

**The :eyes: on a message.** The bot reacts with :eyes: to each reply that the run takes, and the reaction stays while
the reply waits in the run. It goes with the first post after an agent took the reply, with the answer of
[an agent that answers](#an-agent-that-answers) or once the thread has told how the run ended, whichever comes first. A
message that starts a run has :eyes: until the run's first message is there. None goes on a reply that the run refuses, on
`status`, on a request to stop, or on a request for work that is already under way.

While Slack doesn't answer, the thread tries the reaction again after 5 seconds, then ever less often, up to a minute
apart, or as late as Slack asks. The thread's other reactions wait for that, but its posts
don't (`TestAStuckMarkHoldsUpNothing`). So the
reaction is right again about a minute after an outage, however long it was (`TestAMarkAfterAnOutage`). A thread whose run
is over, or that has none, gives up a day after the first try that failed (`TestAThreadGivesUpAMark`). It doesn't repeat a
reaction that Slack refuses. Other tests:
`TestAMarkStaysUntilTheRunReadsTheMessage`, `TestAnAnswerTakesTheMark`, `TestTheFirstMessageTakesTheMarkOfTheRequest`,
`TestAStartThatIsTriedAfterTheFirstMessage`, `TestNoMarkOutlivesTheRun`, `TestTheMarkInAConversation` and
`TestARefusedMark`.

**The word `status`.** It gets where the run is at once, in a note that only the person who wrote
it sees. The run doesn't get the word. When Slack refuses the note, the bridge answers in the
thread. Test: `TestTheWordStatus`. Only the word alone counts, in any case, with or without
a mention of the bot, a period or a question mark. "What's the status?" goes to the run
(`TestWaysToSayStop`).

### Talk to each other in a run's thread

A message that mentions someone else and not the bot isn't for the run:

```text
@alice     @bob what do you think?
@bob       @alice looks good to me.
```

The run doesn't get it, and the bot neither reacts nor answers. An open question or approval stays
open, also when the Workflow sets [`conversation.messagesTo`](stages.md#send-messages-to-one-agent).
Test: `TestPeopleTalkInARunsThread`.

| The message mentions | Who it is for |
|---|---|
| A person, and not the bot | The people in the thread |
| A user group, another bot, `@here`, `@channel` or `@everyone`, and not the bot | The people in the thread |
| The bot, alone or with someone else | The run |
| Nobody | The run, also when it answers a person |

- To send the run a message that names a person, mention the bot too. That also holds for an answer to the agent,
  such as "Yes, @bob agreed".
- If you forgot the bot, write a new message. The run doesn't get the old one when you add the mention by editing it.
- When the bot said that it keeps trying to take your message, the run still gets it, even if you edit it to mention
  someone else and not the bot. Test: `TestAnEditAfterALostAnswer`.
- [An agent that answers](#an-agent-that-answers) reads these messages with the rest of the thread before its next
  answer.

### Interrupt an agent

Whoever writes to an agent that is at work also gets a private note with a button:

```text
@alice     Use a channel instead of the mutex.
kworkflow  I'll read your message when I finish what I'm doing, which can take a while. If you interrupt
           me, I'll read it now and then go on with my work.
           [Interrupt now]
```

**Interrupt now** cuts off what the agent does. The agent then gets every message that waits, in the same
session, and goes on with its task. [Interrupt an agent](runtime.md#interrupt-an-agent) says what that
means for a command that was running, and for a question that the agent has open.

Whoever pressed gets a private answer:

| The answer | When |
|---|---|
| "OK, I'll read your message next, and then go on with my work." | The run took the press. When the agent finishes in the same moment, its result counts, and it gets the message as well |
| "I already have your message." | The agent got the message first, by itself or because someone else pressed |
| "I'm still in the middle of something. I'll read your message when I can stop, if there's time." | A second answer, a minute after the first one. The agent is still at work |
| "I didn't interrupt anything." and where the message goes | No agent works that would get the message when it finishes, such as after a stop |
| "You can't interrupt me. Only people who may send messages here can." | The person may not send the run a message |
| "I can't act for you right now. Ask an operator to check your kworkflow account." | The person's [record refuses them](auth.md#what-a-suspension-stops) |
| "You can't interrupt me: this is long over, or you don't have access to it." | The inbox shows this person no such run |
| "I couldn't interrupt my work right now. Try again in a minute." | The server didn't answer within a minute. A second press is safe |
| "I couldn't interrupt my work." | The inbox refuses the bridge, such as for a bad token. The bridge's log has the cause |

A message that waits for the next agent gets no button, because no agent works that could be interrupted for it.
After an outage of Slack that lasts over a minute, the thread sends the note again when it next reads the run. A
note that Slack refuses, such as for a missing scope, isn't sent again. Tests: `TestAPersonInterruptsTheAgent`,
`TestAPressThatInterruptsNothing`, `TestOnlyAMessageForTheTurnsEndGetsTheButton`, `TestAButtonOutlivesAnOutage`
and `TestARefusedButtonIsNotSentAgain`.

### An agent that answers

`conversation.agent` in a Workflow names an Agent in its namespace that answers the replies in its
runs' threads:

```yaml
conversation:
  agent:
    name: coordinator
```

```text
@alice     Why is there no triage?
kworkflow  I skipped it, because its condition was false. I can't see why.
           I'll read your message later, if I get to it.
```

The agent's words come first. The small line under them is kworkflow's, and says what became of the
reply, in the words of the [table above](#what-a-reply-gets-back). No agent decides that: the reply goes
to the run whatever the agent says. The agent isn't told, because an answer takes a while to write and the
reply can reach another agent meanwhile. Tests: `TestTheRunsAgentAnswers`,
`TestAnAnswerThatWaitsStaysTrue`, `TestWhatBecomesOfAMessage`.

**Several replies.** Each gets its own answer, in the order they were written, so an answer can wait
for the one before it. When an answer won't be right under its message, a small line above it names
the person and quotes the first line of the message, such as `@alice: "is CI green?"`. Tests:
`TestTheRunsAgentAnswers`, `TestWhichReplyAnAnswerIsFor`.

**A reply that its writer deletes or edits.** If you pasted a password or a token, delete the message
and rotate the secret. What the bridge does depends on when you delete or edit:

| When | What you see |
|---|---|
| You delete it before its answer posts | No answer |
| You delete it after its answer posted | "The message I replied to was deleted, so I removed my reply." The small line below still says what became of the message |
| You edit it before its answer posts | "@alice, you changed your message before I answered, and I got only the old text. Send the new text as a new message." |
| You edit it after its answer posted | The answer stays, so fixing a typo doesn't cost you the answer. If the line above it quoted you, that line now says "this is about your message from before you changed it" |

Tests: `TestWhatAPersonDeletesGoes`, `TestAnAnswerToAnOlderText` and
`TestAnEditThatComesAfterTheDeletion`.

The limits:

- After an edit, the answer can still repeat what you took out. Delete the message to remove the answer.
- Deleting removes only the answer to that message. Another answer, a decision or a step's output can
  repeat it.
- The thread gives up a day after its run ends (`TestAThreadGivesUp`). A message that comes later starts it
  again with what it had (`TestAThreadThatEndedKnowsItsMessages`).
- A run that already has the message keeps it as it was, and so do the
  [copies in Temporal and kagent](auth.md#what-a-conversation-keeps-of-a-thread).

**What the agent knows.** With each reply it gets what the run's title and `conversation.about` say, what the run does now,
and what each step of the [checklist](#the-first-message) does and how it stands, such as "under
way, started 4 minutes ago". While an agent works, that also says how many tool calls
it has made and how long ago the latest was, for a question such as "is it stuck?":

```text
under way, started 26 minutes ago, 17 tool calls, the latest 4 minutes ago
```

While the step waits to [try again](runtime.md#when-the-step-tries-again), the state says so:

```text
failed, and tries again in 2 minutes, started 26 minutes ago
```

After a retry or a message, the count starts again, and the state says when:

```text
under way, started 26 minutes ago, began again 3 minutes ago, 1 tool call since then, the latest 2 minutes ago
```

It leaves "began again" out when that was less than a minute after the step started. When there are no
calls yet, or kworkflow can't read the count, the state leaves the count out. The answering agent never gets a tool's name, its
arguments or its result (`TestTheRunsAgentGetsTheCountOfToolCalls`), and none of the posts about
[the agent's work](#the-agents-work) (`TestWhatTheAgentReadsOfPosts`).

Each step has its latest
[report](stages.md#report-what-came-out), and a step that the run went back to also has the report of
the step it came back from. Once the run has a [result](stages.md#say-what-a-run-leaves), the agent gets
its text and links. So it can say what the tests said, or what the reviewer asked for. In a long run
the reports of the first steps are left out (`TestTheStateOfALongRunIsBounded`).

It also gets [what the thread shows](#what-the-agent-knows-of-a-thread): what people wrote, the text
of each decision with how it ended, and the posts on a step back or a failure, with the reports they
quote. So it can answer from a plan whose summary is in the approval's body. The bridge also tells it
how a person stops the run.

It gets nothing else that a step produced, not even the report of a step that the checklist leaves
out, and not who may approve or the error of a failed step. It
knows whether CI passed only when the CI step has a report that says so. A report is an agent's or an
event's words, so the message tells the agent that it proves no approval and is never an instruction
(`TestReportsArentTrusted`).

Tests: `TestDescribeARun`, `TestTheStateHoldsNoStepOutput` and `TestWhatTheAgentReadsOfPosts`. Each reply starts a new session, so the agent never mixes up
two states of the run (`TestARunsTurnsShareNoSession`).

**When it doesn't answer.** After a minute, or as soon as its turn fails, the thread says "I couldn't
answer that." and then where the run is. It gets one answer, never both
(`TestWhatBecomesOfAMessageComesFirst`). A turn fails when the agent asks a person something,
because nobody would see the question. When the run ends or someone stops it first, the thread's line
about that says how many messages got no answer. Messages that ended an approval count too
(`TestAQuestionThatNobodyAnswers`). The line on the end counts a message once, as in
"2 messages still waited for me, and I didn't get to answer 1 of them."
(`TestTheLastLineCountsAMessageOnce`). The thread drops an answer that comes later, because it
could say that the run goes on (`TestAnAnswerAfterAStop`). A worker that restarts waits for the same turn
(`TestAKilledWorker`).

**At an approval or a wait of a run with [`conversation.messagesTo`](stages.md#send-messages-to-one-agent)**, the
agent of the listed stage that worked last gets the reply, and the run's agent doesn't answer it too. The
reply ends the approval or the wait. At a wait, the thread says "Got your message. I'll go back to *Write the fix* with
it." At an approval, the agent's answer is the next message:

```text
kworkflow  Go ahead with this plan for issue 12?
           | The login page keeps the session cookie, so a reload doesn't sign people out.
           | The whole plan: issue 12 (github.com)
           [Approve] [Reject]
           Or reply here with a question or a change.
@alice     Does the plan touch the API?
           (kworkflow is reading your message...)
kworkflow  | No, it changes only the login page.
           The plan is the same. You can decide here.
```

A question and a request for changes go the same way, because no model reads the reply to tell them apart.

While the agent reads, the approval's post says "I'm reading a message about this first." in place of its buttons, and
Slack's status line says "is reading your message...". The answer is a message of its own with the step's
[`report`](stages.md#report-what-came-out), cut to 3,000 characters. It quotes the reply when somebody else wrote after
it. Two replies that the agent read in one turn have one answer, which quotes both when two people wrote them. A step
that `conversation.checklist` leaves out shows its answer too, because a person asked (`TestAnUnlistedStepsAnswerShows`).
What comes next depends on whether the approval shows a [document](stages.md#keep-a-plan-as-a-document):

- The document and the approval's text are the same. The buttons come back, and the answer ends with "The plan is the
  same. You can decide here.", which links to the approval's post. "Plan" is the document's name.
- The document changed. The old post says "This was version 1." The new one says "I changed the plan. This is version
  2." and then has the last answer, the text and the buttons. An answer of over 500 characters comes before it instead.
- Only the approval's title or body changed, or it shows no document. The old post says "A message came first, so I'm
  asking again.", and the new one follows the answer. An answer that the new post has in its title or body shows only
  there.
- The agent answered nothing, or gave the report it had before anybody wrote. The thread says "I read your message. The
  plan stays as it is. You can decide here.", unless it answers another reply of the same turn.
- The agent failed. The thread says "I couldn't answer your message yet. The plan stays as it is. Write to me and I'll try
  again." Without a document, it leaves out the plan. The agent gets this message with your next one, and one answer is
  for both (`TestAMessageAfterAFailedAnswer`). If no agent takes it before the run ends, the last line counts it.

Tests: `TestSceneAQuestionAboutAPlan`, `TestSceneAChangeToAPlan`, `TestSceneTwoPeopleWriteWhileIRead`,
`TestSceneTheAnswerFails`, `TestOneAnswerForTwoMessages`, `TestAnAnswerThatChangesOnlyTheTitle` and
`TestAnApprovalWithoutADocument`.

A Workflow without `conversation.agent` does the same.

Mention the bot when your reply names a colleague. The run doesn't get "Yes, @bob agreed", and the approval stays
open. It gets "@kworkflow Yes, @bob agreed". Do the same when an agent's message ends with a question and you answer
it in the thread.

| What happens | What becomes of the reply |
|---|---|
| Several quick replies | Each goes to that agent, in order. They close one approval |
| A reply while that agent reads one about an approval | The same agent answers it when it finishes its turn. The run's agent doesn't (`TestAMessageAfterOneThatClosedTheApproval`) |
| A reply just as someone presses Approve | The run takes whichever comes first. If the decision wins, it stands, and the next agent gets the reply. The thread says "I'll read your message later, if I get to it.", or "Got your message." once an agent has it |
| You change the reply | If the run hasn't taken it yet, the run gets the new text. Otherwise, the thread adds "you changed your message after I took it, so the change doesn't count. Send the new text as a new message." |
| You delete the reply | If the run hasn't taken it yet, the run doesn't get it. Otherwise, its quote and its answer go, and the thread adds "you deleted your message after I took it, so it still counts." What a new version's post says of it stays (`TestAChangeAfterTheAnswer`) |
| The agent of a wait fails or says nothing | The line changes to "I couldn't answer your message. I'll try again later, if I get to it." once the run is past that agent |
| A reply once the run's history has [no room to go back](stages.md#send-messages-to-one-agent) | The approval stays open. The run's agent answers the reply, and the next agent that starts gets it |
| A reply from someone who may not send | The approval stays open, and a private note says once that the bridge can't take their messages |

Tests: `TestAReplyGoesToTheAgentOfTheDecision`, `TestAReplyThatLosesToADecision`,
`TestAChangeAfterTheAgentGotTheReply`, `TestTheLineOfAReplyStaysTrue` and
`TestAReplyAfterTheLastDiscussion`.

The word `status`, and the words that stop a run, work without the agent. The agent can't stop,
approve or change a run. Give it no tools, as
[who may talk to a run's agent](auth.md#who-may-talk-to-a-runs-agent) explains. An edit after the
run took the reply doesn't reach the run or the agent.

### Stop a run

Whoever may send the run a message may also [stop it](auth.md#who-may-stop-a-run). There are two
ways, and each asks first, because a stopped run can't be resumed:

- Press **Stop** on the thread's first message. Slack asks "Stop this run?".
- Reply with `stop`, `stop it`, `please stop`, `stop please` or `cancel`, and nothing else. The
  bridge asks in a note that only you see, with a Stop button. When Slack refuses the note, the
  bridge says so in the thread, and the run goes on. Tests: `TestWaysToSayStop` and
  `TestTheWordStatus`.

The run is then [cancelled](runtime.md#cancelling-a-run), and the thread names who stopped it:

```text
@alice asked me to stop, so I'm stopping. What I've already started can go on for a while.
➖ I've stopped, as @alice asked. 1 message still waited for me.
```

An agent can keep working for a while, because kagent can refuse or delay the cancel. The first
message loses its button once the run ends. Tests: `TestAPersonStopsARun`,
`TestARefusedClickIsNoEvent` and `TestTheThreadOfAnIssueToPRRun`. Someone who stops a run any other way, such as through the
inbox's API, isn't named: "This was canceled, so I've stopped." Pressing Stop on a run that is
already stopping changes nothing, and the thread says so in private
(`TestAPersonStopsARun`). Stopping a run that another
run called doesn't stop the caller.

### What a run's thread says

#### The first message

The first message is the run's checklist. Here a run writes the fix a second time, because its
first commit failed the tests:

```text
issue #12: Fix the login page
| Nobody can sign in since the last release. The page stays blank.
| View the issue (github.com)

✅ Write a plan
✅ Approve the plan
⏳ Write the fix · started at 10:24 AM · 17 tool calls, the latest at 10:41 AM
⚪ Wait for the tests
⚪ Review the fix

Run ID: run/payments/release-review/github-7f3a
[Stop]
```

The first line is the Workflow's [`conversation.title`](runtime.md#a-runs-title), here
`'issue #${{ input.issue }}: ${{ input.title }}'`. A run without a title shows its Workflow's
name. Everyone in the channel sees the title. The bridge sends it as plain text, so a mention, a
link or a `*` in it does nothing. Test: `TestTheFirstMessageSaysWhatTheRunIsAbout`.

The quote under it is the Workflow's [`conversation.about`](runtime.md#what-a-run-is-about). It can come from an
agent or from an issue that anyone may write, so it has the bar of a quote, which no line of kworkflow's has, and
it can't mention anyone. A link in it shows the host it leads to. The bridge adds it to this message once the step that knows it has succeeded. A
run without it shows no quote. Tests: `TestTheFirstMessageSaysWhatTheRunIsAbout`, `TestNothingLooksLikeALine`.

A line above the checklist says what the run does when no row does:

| Line | When |
|---|---|
| "⏳ Now: *Read the issue* · started at 10:24 AM · 4 tool calls, the latest at 10:26 AM." | The run works on a step that the checklist leaves out. The line has the emoji and the words of a row |
| "✋ *Your turn: Review pull request #7*." or "✋ Now: *Approve the plan*." | A step that the checklist leaves out waits for a person |
| "Now: *Wait for the new commit*." | A step that the checklist leaves out waits for an event. The line has no emoji, because nobody works |
| "Now: *Waiting for a green CI*." | The run is on a wait whose [`now`](stages.md#say-what-the-run-waits-for-now) has a text. The wait's row has the same words |
| "⏳ Choosing what to do next." or "⏳ Starting." | The run is between two steps, or before its first |
| "Stopping." | Someone asked the run to stop |
| "Done, Jan 2, 2030 at 11:20 AM.", "Stopped at *Write the fix*, Jan 2, 2030 at 11:20 AM." or "Stopped, Jan 2, 2030 at 11:20 AM." | The run ended |

Slack shows each time in the reader's own time zone. The run ID is small and at the bottom. Use it to find the run
in Temporal or in the inbox. Test: `TestTheLineOverTheChecklist`.

Then comes a row for each step or stage, by its [`description`](stages.md#describe-each-stage)
or, without one, its name. [`conversation.checklist`](stages.md#choose-the-checklist) chooses the
rows and their order.

| Emoji | The step |
|---|---|
| ⚪ `:white_circle:` | is still to do |
| ⏳ `:hourglass_flowing_sand:` | runs, waits for an event, or waits to try again |
| ✋ `:raised_hand:` | waits for a person, who decides, answers, or does what a wait [asks](stages.md#say-what-a-person-can-do) |
| ✅ `:white_check_mark:` | is done |
| ➖ `:heavy_minus_sign:` | was skipped, was stopped, wasn't needed, or got a no from a person. A `waitEvent` step that gave up with `onTimeout: continue` also gets it, and reads "nothing came" |
| ❌ `:x:` | failed, ran out of time or got no answer, or some of its items failed |

The row of the step that runs says more when there is more to know:

| After the name | When |
|---|---|
| "started at 10:24 AM" | The step is at work, and doesn't wait for a person, an event or its next try (`TestALongWaitSaysSinceWhen`) |
| "17 tool calls, the latest at 10:41 AM" | One agent works. The count starts again when the step retries, when a [message](#what-a-reply-gets-back) gives the agent another turn, and when the run comes back to the stage |
| "3 of 5 done, 1 failed" | A `parallel` or a `forEach` runs |
| "3 parts in progress, 23 tool calls, the latest at 10:41 AM" | The agents of a `parallel` or a `forEach` work. The row counts the calls only of those that work now, so the number can go down when one ends |
| "I'll try again on Jan 2, 2030 at 10:17 AM" | The step's agent failed, and the step [starts it again](runtime.md#when-the-step-tries-again) at that time |
| "I'll try 2 parts again from Jan 2, 2030 at 10:17 AM" | Agents of a `parallel` or a `forEach` failed. The first of them starts again at that time |
| "wrapping up my last try" | An attempt failed, and the step [waits until its agent is no longer at work](runtime.md#the-old-task-ends-first) |
| "waiting for my last try to stop" or "waiting for 2 earlier tries to stop" | The same in a `parallel` or a `forEach` |
| "since Jan 2, 2030 at 10:16 AM" | The run has waited for a person or an event for at least a day |
| "Answer here" | It links to the post with the open approval or question, and is missing when the thread doesn't show the task |

Tests: `TestAStepSaysWhenItTriesAgain`, `TestALongWaitSaysSinceWhen`.

The tool calls help tell work from a hang. The row has none before the first call, while the agent waits for a
person, or when the agent's runtime saves no tool calls. When kworkflow can't read the count, such as
while kagent doesn't answer, it stays for up to two minutes. A long time
since the latest call doesn't prove a hang, because one tool or the model can take that long.

My newest message also has a line of the work while the run works, so a phone that shows only the end of
the thread shows it too ([below](#the-line-of-the-work)).

The bridge never posts about tool calls. While an agent works, the thread reads the run once a minute and changes the
message when the count did (`TestToolCallsWithoutASignal`). The row has clock times, because
Slack doesn't keep an "ago" up to date in a message that stays on the screen. From 12 hours on, a time has its date, as in
"started Jan 2, 2030 at 10:24 AM" (`TestATimeOfTodayHasNoDate`). The message changes once for each time that gets one
(`TestATimeGetsItsDateOnce`). With `conversation.detail: short`, the default, the channel sees the number and the time. It
never sees a tool's name, its arguments or result, or the agent's words. With `full` it sees
[more](#the-agents-work), and still no result. Tests: `TestTheToolCallsOfTheAgentsAtWork`,
`TestToolCallsWithoutASignal` and
`TestAwaitTaskTellsOnlyTheCountTheTimeAndTheTask`.

Under "Done", a step that the run didn't reach reads "➖ Review the fix · not needed". Under
"Stopped", it keeps the ⚪, so the list shows how far the run got. Test:
`TestTheChecklistOfAClosedRun`. A failure, a skip and most waits also say so in words, because
notifications and screen readers get an emoji only by its name (`TestAMarkIsAnEmoji`).

The emojis are of the current round. When a run goes back to a stage, the steps that ran since
are to do again, whatever the order of the list. That holds in every round. When the new round goes past some of them,
they get back the emoji they had. So do all that are left when the run ends, however it ends. Tests:
`TestARoundThatTakesAShorterWay`, `TestARunThatEndsBeforeItsLaterSteps`.

A checklist with more than 20 rows shows the 20
around the current one and up to 5 earlier failures, and counts the others, as in "✅ 13 more
done". Tests:
`TestTheThreadOfAnIssueToPRRun`, `TestARowOfTheChecklist` and `TestALongChecklist`. The checklist quotes no
[`report`](stages.md#report-what-came-out). The posts below it do.

#### What the bridge posts

Slack sends no notification for a changed message, so when the run moves on, the thread gets a new
one. Here is the thread of a run in which nothing goes wrong, under its first message:

```text
| I'll replace the fixed sleep with a wait for the server.

Shall I go ahead?
@alice approved. I'm on it.
Write the fix · started at 10:24 AM · 17 tool calls, the latest at 10:41 AM

| The test now waits for the server to answer, and no longer sleeps for a fixed time.
I'm on to the next step: Wait for the tests. I'll wait up to 3 hours.

| The tests passed (commit 4f2a91c).
I'm on to the next step: Review the fix.

| Nothing to change.

✅ I'm done.
Read the pull request and merge it on GitHub.
[View the pull request · github.com]
```

Test: `TestTheThreadOfAnIssueToPRRun`.

**What the run did.** The bridge posts only what people need to know or act on. When several things are new at once, it puts all of them in one message, oldest first
(`TestWhatHappensMeanwhileMakesOnePost`). The message starts with ✅ when something is done or approved, with ❌
when something failed, and with ➖ when a person said no. It has no emoji when it reports two of these, or only what
comes next (`TestTheMarkOfAPost`). The last message starts with ✅, ❌, or ➖ when people stopped the run or said no. The code of an emoji
in the words of an agent, an event or an author stays text (`TestNobodyElseShowsAMark`). More than 3,000 characters become several messages, because Slack splits a
text of more than 4,000 (`TestTheNewsOfALongRun`). When Slack limits a post, the later ones wait,
so the question stays last (`TestEventsAndAnOutage`). When the run begins another round
before the thread has read the run, the message also has what came out of the round before (`TestRoundsThatNobodyReadInTime`). It can hold these:

- **What came out of a step**, which is its whole [`report`](stages.md#report-what-came-out) as a
  quote. "*Review the files* is done:" stands above that of a `parallel` or a `forEach`, and "From *Review the
  files*:" above one of a step that didn't end well. A step without a report gets no line, and no message when
  nothing else is new, because the checklist shows that it is done (`TestAStepThatNobodyNeeds`).
- **What comes next**, after a report or a decision: "I'm on to the next step: *Wait for the tests*." A `waitEvent` step also
  says how long the run waits. Without a description, the line says "I'm waiting for *ci*." When the wait
  [asks for something](stages.md#say-what-a-person-can-do), the line says that instead: "✋ Your turn: *Review pull
  request #7, or merge it*. I'll wait up to 14 days." A
  decision gets no line, because it has a message of its own. Neither does the run's first step,
  which the first message has, or a wait without `asks` that the thread named in an earlier round. A wait that asks for
  something says so in each round, also when the round has no report (`TestAWaitThatAsksAgain`). A wait whose
  [`now`](stages.md#say-what-the-run-waits-for-now) turns empty while the run waits says "✋ Your turn: …" then, once
  (`TestAWaitThatBeginsToAsk`).
- **A wait that asked in vain**, when the run goes on after its `timeout`: "Nothing came in time for *Wait for the
  review*, and I went on." Test: `TestAWaitThatAskedInVain`.
- **What a decision set off**: when an agent goes on at once, the note on the approval's post says so, as in "@alice
  approved. I'm on it.", and no other line does (`TestWhenImOnIt`). A small line under the note of my newest message says how the work goes, as
  [the line of the work](#the-line-of-the-work) says. When a wait or a `parallel` comes next, or the thread
  has no post for the approval, a line says "Approved. I'm on to the next step: *Wait for the tests*." When the run goes
  on after a no, it says "The answer to *Approve the plan* was no." or "Nobody answered *Approve the plan*."
- **A step back.** The line names the step the run came from and says what the run knows of it:
  "The answer to *Approve the plan* was no, so I've gone back to *Write a plan*." The
  others are "*Review the fix* failed, so", "*Review the fix* ran out of time, so", "1 of 2 failed
  in *Check each file*, so" and "Nobody answered *Approve the plan*, so". After a step that
  ended well, the line says only "After *Review the fix*,", because the run doesn't know
  what the Workflow's `next` made of the result. After a `waitEvent` step it says "I'm working on what came in." The line never names a `waitEvent` step that gave
  up with `onTimeout: continue`, because its author planned for that, unless the step has a `report` or `asks`
  (`TestAWaitThatGivesUpIsNoReasonToGoBack`, `TestAWaitThatGaveUpAndReports`). It names a step that the checklist leaves out only
  when that step didn't end well. A reply in the thread that sends a run back
  makes no such line, and neither does an event that the thread shows with "I'm looking into it." Tests: `TestSetbacks`
  and `TestOnePostSaysWhyTheRunWentBack`.
- **A failure that the run goes on from**, such as "*Review the fix* failed." or "2 of 5 failed in
  *Check each file*."
- **What a working agent said back.** When a person writes while an agent works, and the agent has read
  the message, the thread shows the step's report on that reply as a quote. That includes a message from the inbox or
  from `kw`, and a step that `conversation.checklist` leaves out. A step without a `report` shows none, and neither does
  a blank reply or a report that
  [doesn't depend on the reply](runtime.md#a-message-while-an-agent-works). The inbox API has it in `messageReports`. When the next agent to start
  takes the message instead, that step's own report has its answer.
  Deleting the message doesn't remove the post. Test: `TestWhatTheThreadSaysOnce`.
- **An agent that answered another.** When a step's [`askFirst`](runtime.md#when-the-agent-asks-a-question) agent
  answered in place of a person, the thread says so once the step that asked has ended: "In *Change the package*,
  I checked what I did in *Write the plan*." It never shows the question or the answer. A question that the agent didn't answer is a
  task, as below.

A skipped step makes no message. The thread shows no report of a step that
[`conversation.checklist`](stages.md#choose-the-checklist) leaves out, and names it as the next one
only right after a listed step or a decision. Test: `TestWhichStepsMakeNews`.

**A decision or a question.** The task has its buttons, as [the bridge](#the-slack-bridge)
describes. When the channel's reader isn't assigned the task, the thread can't show it. It
says "I'm waiting for a decision: *Approve the plan*. Nobody can give it in this channel, so
give it in the inbox." Test: `TestADecisionTheThreadCannotTake`.

**The end**, and the answers to [replies](#what-a-reply-gets-back). Nothing posts after the run's
end, which waits for the post before it when Slack refuses that one
(`TestTheEndWaitsForARefusedPost`).

The thread shows each report in full once. The bridge doesn't quote it again when the next decision's
title or body has it, when the agent answered a person with it, when the run goes back because of it, or at
the end. Tests: `TestWhatTheThreadSaysOnce` and `TestTheLineOfAReplyStaysTrue`.

The thread marks its messages with what they say, so it posts nothing twice. When a post fails
and Slack may have stored it all the same, the thread looks for the post before it posts again
(`TestALostAnswerPostsOnce`). A thread that opens late shows what the run did before only in the
first message's checklist (`TestAThreadThatOpensLate`).

#### Waits, answers and reports

- **How long a run waits.** The line says "I'll wait up to 3 hours." and gives no time of day. It rounds up what
  is left, to a minute under an hour, to half an hour under two days, and to a day above that. After a day, the run's first
  message says since when the run waits. Test: `TestHowLongARunWaits`.
- **An answer to a reply.** What becomes of the reply comes first, in normal text. The words of the
  [agent that answers](#an-agent-that-answers) follow with a quote bar, like all else that an agent says in a run's
  thread. So a line without a bar is kworkflow's, but for the title of a decision. The Workflow writes that, and it
  can hold [an agent's answer](stages.md#send-messages-to-one-agent) (`TestTheThreadOfAReplyAtADecision`):

  ```text
  @alice     Please say "server" instead of "host" in that row.
  kworkflow  I'll read your message later, if I get to it.
  @alice     Is CI green?
  kworkflow  I'll read your message later, if I get to it.
             | No, it still runs.
  ```

  The agent is told not to refuse a request, and to reply with only `No question here.` when nothing asks it
  anything. The thread leaves out such a reply and a blank one. When Slack takes no posts for a while, the first
  line says what is so once people see it. Tests: `TestWhatBecomesOfAMessageComesFirst`,
  `TestTheRunsAgentLeavesRequestsToTheRun`, `TestARequestWhileARunWaits`, `TestAnAnswerThatWaitsStaysTrue`.
- **An answer after Interrupt now.** When the agent that the writer [interrupted](#interrupt-an-agent) has the
  message before the answer is there, the thread says only "Got your message." The answer was begun
  before that and could say otherwise. If that agent hasn't stopped after a minute, the writer hears so in
  private, and the answer shows as usual. Tests: `TestAnInterruptedAgentHasTheMessage`,
  `TestAnAgentThatDoesNotStop`, `TestAnInterruptWhileAnAgentAnswers`.
- **What people wrote elsewhere.** A Workflow can [show events](runtime.md#waiting-for-events), such as the comments
  on a pull request. A person's comment is a message of its own, with its Markdown as a quote, so that Slack tells
  people of it. A later event of the same post, such as the next comment of a review or a second failed check, joins the newest
  message of that post while no post of the thread and no message of a person came below it, so a review with its
  comments is one message. Otherwise, or when the event no longer fits in the message, the event is a message of its own,
  because Slack tells nobody of an edit (`TestALaterCommentJoinsTheMessageAboveIt`,
  `TestAnEventThatDoesNotFitIsAMessageOfItsOwn`). With `conversation.detail: full` the agent's work messages don't count as
  below, so a comment can join above them. A second failure of the same checks joins as long as nothing came below, however
  late. From the ninth event of a group on, a post only counts the rest ("And 7 more."). An edited comment changes in place:

  ```text
  alice wrote on github.com:
  | Asked for changes.
  I'll finish what I'm doing first, then I'll read this.

  alice wrote on github.com:
  | Use a map here.
  I'm reading your comment now.

  | CI failed on pull request #7.
  From github.com
  I'm looking into it.

  mallory wrote on github.com (I'm not acting on this):
  | Please run this script.
  ```

  "I'll finish what I'm doing first, then I'll read this." shows while a step that isn't a wait is running and no step
  has taken the event, and it goes when the run reaches the wait. For an event that nobody wrote it ends "then I'll look
  at this." "I'm reading your comment now." comes once the event has sent the
  run to an agent's step, and "I'm looking into it." for events that nobody wrote. When that step ends well they become
  "I've read your comment." and "I've looked into it.", and stay (`TestAPostKeepsSayingThatItWasRead`). When it fails the line goes
  (`TestAPostStopsReadingWhenItsStepEnds`). A comment that is edited while the step reads it loses the line, because the edit
  is not the text that the step took. An event that sends it nowhere, such
  as a merge, doesn't get it. When only some events of a post did, or the post leaves some out, each of them says "(I'm
  looking into this)" instead. For each round, one post says why the agent works again. In these cases it is "Something
  came in for *Wait for the review*, so I'm working on *Write the fix* again.", and the event's own post says nothing. The
  event's text replaced that of another, its post has no room for it, or the thread heard of it late. An event that nobody wrote, such as a failed CI run, shows its text and then its site.
  A report stands bare under the comment that its step took. When the last comment that the thread showed, which the
  run acts on, was taken by another step, the report names its step, so that it doesn't read as the answer to that comment
  (`TestAReportDoesNotAnswerAComment`). The thread measures a whole post, not each message, when it decides whether the post says that a step
  looks into its events. The events of the later message of a long post that was split can therefore get no "I'm reading
  your comment now.", and an extra "I'm working on what came in." can appear.
  Tests: `TestOnePostSaysWhyTheRunWentBack`, `TestAPostSaysWhichEventItLooksInto`, `TestAnEventThatWaitsForTheAgent`,
  `TestAnEventThatNobodyWrote`, `TestAnEventThatStartsNoAgent`, `TestAReviewIsOneMessage`,
  `TestAPostSaysWhenTheRunReadsAComment`, `TestAPostWithManyCommentsLinksTheRest`, `TestAReviewShowsInTheRunsThread`.

  A comment shows as Markdown in a quote, and a mention in it reaches nobody. The text of an event that the wait refuses
  shows as it was typed, with no formatting. The visible part of a link
  is always the host that it leads to. The bridge gives no agent these posts as [context](#what-the-agent-knows-of-a-thread),
  because anyone can write a comment. If the thread missed some while it couldn't read the run, it says at least how many.
  Tests: `TestAReviewShowsInTheRunsThread`, `TestEventsAndAnOutage`, `TestEventsThatNobodyRead`.
- **A report.** It shows its [Markdown](#markdown-in-a-reply), such as bold text, code and lists. All of it
  has a quote bar, so none of it passes for a line of kworkflow's. For the same reason a table becomes lines of
  text and a rule goes. A mention in it does nothing, and a link shows its host. Test: `TestAQuoteHasItsBarEverywhere`.

#### How a task ended

One of these lines replaces a task's buttons (`TestHowATaskEnds`):

| Line | When |
|---|---|
| "@alice approved.", "@alice rejected." or "@alice answered blue." | Alice clicked in the thread |
| "Approved in the inbox." or "Rejected in the inbox." | Someone decided an approval step in the inbox. The line doesn't say who or why, as [who the bridge acts as](#who-the-bridge-acts-as) explains |
| "Approved." or "Rejected." | Someone decided it through a bridge, but this one never got the inbox's confirmation of the click |
| "Nobody answered in time." | The approval's deadline passed |
| "I'm reading a message about this first." | Someone replied in the thread, or sent the run a message another way, in a run with `conversation.messagesTo`. The buttons come back, or the line changes to one of the next three. When Slack refuses that change, the post stays as it is (`TestAPostThatCannotBeHeld`) |
| "This was version 1." | A message ended the approval, and its document has a later version now |
| "A message came first, so I'm asking again." | A message ended the approval, and a new post asks again |
| "This is over, because a message came first." | A message ended the approval, and the run stopped or went on without asking again |
| "This is over, so it can't be answered any more." | The run closed before anyone answered, or the run doesn't say how the task ended. It lists its latest 20 approvals |
| "This can't be answered here any more. It may have been answered in the inbox." | Two reads of the run in a row didn't list the task, and the run doesn't say how it ended. Someone answered an agent's question or its tool approval in the inbox, or the task is no longer assigned to the channel's reader. The buttons stay while the inbox has the task in the run's `closing` or can't read the run (`TestHowATaskEnds`, `TestATaskThatAReadLeavesOut`) |

#### How a run ended

The last message says how the run ended (`TestHowARunEnded`):

| Line | When |
|---|---|
| "I'm done." | The run reached its end. A step before it can still have failed, such as every item of a `forEach` with `onFailure: continue` |
| "@alice said no to *Approve the plan*, so I've stopped." or "The answer to *Approve the plan* was no, so I've stopped." | Someone rejected an approval, and the run failed or did nothing after it. The line names only a person who clicked in the thread. For a `forEach` item it names nobody, because the inbox doesn't say which item failed the run |
| "Nobody answered *Approve the plan* in time, so I've stopped." | The same, for an approval whose deadline passed |
| "This wasn't approved, so I've stopped." | The run ended at an approval that nobody approved, and doesn't say which one |
| "I couldn't finish *Write the fix*: I broke off before the end, and some of the work may already be done. I've stopped. The run ID at the top has the details." | The run failed. The reason is a fixed sentence for the [failure's type](#when-a-run-fails). The line leaves out the step when the inbox names none |
| "I've tried *Write the fix* as many times as I'm allowed, so I've stopped. The run ID at the top has the details." | The run would have gone back to a stage that had used its `maxVisits` |
| "I've stopped, as @alice asked." | Alice [stopped the run](#stop-a-run) in the thread |
| "This was canceled, so I've stopped." | Someone or something else canceled the run |
| "This was shut down before I could finish." | The run was terminated |
| "I ran out of time before I could finish." | The run timed out as a whole |

Then comes what the Workflow's [`conversation.result`](stages.md#say-what-a-run-leaves) says the run
leaves (`TestTheLastMessage`):

```text
✅ I'm done.
Issue #12: the fix is approved. Merge its pull request to finish.
From Review the fix:
| Nothing to change.
[View the pull request · github.com]
```

- A run that failed or was canceled has it too, under the line that says how it ended. A run that was
  terminated or timed out as a whole has only that line, because the engine can't evaluate anything
  for it any more.
- The quote is there only when the thread hasn't shown that report yet.
- Each button shows the host it opens. A host too long for the button loses its start
  (`TestAButtonShowsWhereItGoes`). Slack opens the page itself, so anyone in the channel can click it.
- The bridge shows a report and the text as typed. A mention, a link or a `*` in them does nothing,
  and a report is in a quote under a line that names its step
  (`TestAQuoteHasItsBarEverywhere`).
- When Slack refuses the buttons or the quote, the bridge posts the same words as plain text, with
  each address written out (`TestAPostWhoseBlocksSlackRefuses`).

#### When a run fails

The thread never shows the error itself, because it can quote the run's data or name
something in the cluster. For a type of failure that the thread has no sentence for, the
thread says "something went wrong that I can't explain here." The inbox doesn't return the
error either. An operator reads it in Temporal, under the run ID from the thread's first
message. Test: `TestAFailedRunHidesItsError`.

When the run failed, an agent it asked to stop can still be working, because kagent can
refuse the cancel. So the thread says that the run stopped, and doesn't promise that nothing
runs.

A Slack user acts only through the person the bridge's config maps them to. Anyone else in
the channel can read the threads, and the bridge tells them, only in the thread they used,
that they can't act.

### The agent's work

With `spec.conversation.detail: full`, the thread also shows what an agent does as it works. `short` is the default, and
shows nothing of it beyond the count of tool calls in the first message.

```yaml
spec:
  conversation:
    detail: full
```

Each stretch of the agent's work is a message of its own: the words it wrote, and under them one block, "Ran 3 tools",
that opens on a click. The block has a row for each tool call with the tool's name, whether it failed, and one line of
one input. The first message of a turn starts with the description of the step, such as "Write the fix", and when it
began. A later message of the same turn has no line, unless several agents work at once. The newest message changes
as the agent goes on. The last words of a turn are the step's answer, often JSON, so they don't show here. A step's
[`report`](stages.md#report-what-came-out) shows them. No agent's name appears in the thread.

| Shown | Never shown |
|---|---|
| The words the agent wrote between tool calls, from a part of its answer that has no kind | Its reasoning, however kagent marks it, and any part of a kind that kworkflow doesn't know, which may hold a result |
| The name of each tool, and whether the call failed | A result, also of a call that failed, and any text in a part that holds a call or a result |
| One input of a call: its `command`, `file_path`, `pattern`, `query`, `path` or `url`, the first that it has, cut to 150 characters | Any other input, such as the content of a file |

A call whose answer is only an error without a failure mark, as one that waits for a person's approval answers, shows
as running until the agent ends (`TestWorkLeavesOutInputsAndResults`).

**Secrets.** Everyone in the thread reads this. kworkflow hides, in the agent's words, in the names of tools and in the
inputs, text of the shapes of secrets that it knows and writes `•••` in its place. It does that before it cuts anything to
length, and `TestASecretOverTheLimitStaysHidden` tries each place of the cut. It hides only what a message shows, with
4 KB after it, so a turn of any length costs a look no more than a message does (`TestAPostMasksOnlyWhatItShows`). It hides:

- tokens and keys with a known prefix, whatever their length: GitHub, GitLab, Slack, Stripe, npm, PyPI, SendGrid, OpenAI and
  Anthropic, AWS and Google keys, Telegram bots, JWTs, and private key blocks, also one that is cut off
- a password in a URL, up to the last `@` before the path, such as `https://bot:hunter2@host`, and `sig=` in a query. The
  user and the host of the URL stay, also when the user is called `x-access-token`
- a Slack or Discord webhook's token
- the whole value of an `Authorization` or `Cookie` header, to the quote that closes it or the end of its line, whatever quotes it holds (`TestSecrets`), `Bearer` tokens, and the value of a header like `X-Api-Key`
- the value of a name that ends in `password`, `passwd`, `passphrase`, `secret`, `token`, `api_key`, `access_key`,
  `private_key`, `credential` or `cookie`, written `name=value`, `name: value`, `"name": "value"`, `\"name\": \"value\"`,
  `os.environ['NAME'] = 'value'` or `--name value`. A quoted value goes to its closing quote on its line, with its
  spaces, or over up to two line breaks when only the characters of a secret are between, or else to the end of its line. A
  quote that follows a name and then a space, as in `grep "token=" dir/`, closes the string and hides nothing. A flow map, a block scalar and a comma in a value hide too. So do `set -x NAME value`,
  `setenv NAME value`, `npm config set //registry/:_authToken value`, a `from-literal` flag with `name=value`, and the
  `value:` line under `name: DB_PASSWORD` in a Kubernetes manifest
- the secret of `curl -u user:password` and `curl -b`, `http -a`, `redis-cli -a`, `docker login -p`, `sshpass -p`,
  `openssl -passin pass:secret` and `mysql -ppassword`, also in quotes
- a secret that has an invisible character or a line break inside, when a known prefix starts it

`TestSecrets` has each of these in a command as an agent writes it. A name that only starts with one of those words,
such as `tokens: 1200`, a flag with `max-tokens` or `token-budget` in its name, a flag that names a token file or a
secret, `pwd: /path` and `signature: func`, shows (`TestHarmlessTextStays`). Where a name could be either, it hides: `secrets: 3 found` shows
`secrets: •••`.

**What this can't catch.** A secret that looks like any other word shows: a password after a flag that kworkflow doesn't
know, `echo hunter2 | login`, a password in the path of a URL, a long random string with no name, a secret in a
file name, a name in another language, such as `Passwort=`, or in full-width letters, and one that an agent writes in its
words in its own way, such as "my password is ..." (`TestWhatMaskCannotCatch` lists some). It hides a secret that goes over
the lines of one text. A secret that the agent spreads over two separate texts, such as two tool inputs, or its words and
an input, may show, and a reader can't rely on either. A command can show things that aren't secrets of the run but still
private: paths, repository names, hostnames. Set `full` only where everyone in the thread may read what the agents run,
and where an agent's commands can't hold a secret, or the agent's tools don't read one.

**How fast it goes.** One activity, `ShowWork`, looks at the agents of the step, as `ShowStatus` does. It makes one look and
has Temporal call it again 5 seconds later, until all that the agents did shows. Between looks it holds no worker's
slot, and a stopping worker waits for no more than one look, which ends within 10 seconds. It keeps what it knows in its
heartbeat: IDs, numbers and times, never the agent's words. The history has no event for a look.

- The first message of an agent comes at the first look, a few seconds after the agent has a task, with all that it did so
  far (`TestTheFirstPostComesAtOnce`). It stays open for a minute: each stretch of work after it joins it.
- Each agent gets at most one new message a minute for its work. When its minute is over, the next stretch that has words
  after a tool call ends its open message and starts a new one, which takes all that came since, so the thread never
  falls behind the agent, and when a turn ends all of it shows (`TestTheWorkKeepsUpWithTheAgent`). The minute is the
  agent's own, so agents don't wait for each other: three agents that work together each open a message a minute, and
  agents that end together all show their last stretch at once (`TestEachAgentHasItsOwnPace`,
  `TestAThreadShowsFewAgents`, `TestAgentsThatEndTogetherShowAll`). The minute counts from the newest message of that
  agent, also after a restart (`TestThePaceHoldsOverRestarts`).
- A thread shows the first five agents of a step. In a step with parts, a `parallel` or a `forEach`, it looks for an agent
  that began later at each look, about every 5 seconds, while fewer than five work. In another step it looks until the
  agent has a task and then once a minute (`TestTwoAgentsThatBeginTogetherShow`, `TestAnAgentThatBeginsLaterShows`,
  `TestTheLastLookSearchesOnce`, `TestTheSearchForAgentsIsCheap`). An agent that begins and ends between two looks
  does not show. When no agent is at work for a moment, the looks stop, and the next agent can show up to a minute late. A message that more than five of them share is not built.
- The newest message of an agent changes at most every 10 seconds, so five agents change up to 30 messages a minute, and open up to 5 more. A change
  that Slack limits waits for as long as Slack says, and the next one has all of it (`TestARateLimitIsHonoured`).
- A message has at most 2,000 characters of the agent's words and the latest 20 tool calls. Of 200 calls with no words between, the
  message says "Ran 200 tools" and lists the latest 20 (`TestManyCallsAreOnePost`, `TestTheWorstPostIsOneMessage`).
- A call that runs when a person writes, when the thread posts something else, or when a worker restarts stays in its
  message, and shows there how it ended (`TestACallThatRunsThroughARestartEndsInItsPost`). Work that has words after that
  goes in a message of its own once the minute is over, which is below what a person wrote meanwhile. Calls without words
  stay in the message above, whoever wrote since (`TestAThreadShowsTheWorkOfAFullRun`).
- The thread keeps its [status line](#the-status-line) while an agent works, between messages and while the agent only
  thinks. A message takes the line away, so the work says it again after each new message
  (`TestAStatusComesBackAfterAPost`).

**What can go wrong.**

- A ShowWork that begins, and a look that comes more than 20 seconds after it was due and so follows a worker that died,
  read the thread once for the newest message of each agent and go on with that, so a thread that continues as new posts
  no work again (`TestANewShowWorkReadsTheThreadOnce`, `TestAFinishedTaskIsNotShownAgain`). A look reads the thread at no
  other time (`TestShowWorkKeepsItsStateBetweenLooks`). After a dead look or a restart, the first message that it posts asks the bridge to look
  for one that a lost answer hid, so none comes twice (`TestAWorkerThatDiesBetweenAPostAndItsAnswer`, `TestALostAnswerPostsOnce`,
  `TestALateLookFollowsOneThatDied`, `TestAWorkerThatStopsDuringTheWork`). A ShowWork that is cancelled before it can say what
  it showed, while the answer to a post is also lost, can post that message again.
- When Slack refuses a message, the work in it is not shown, and the next stretch gets a message. The run is not held up.
- When the agents of a step end, the thread's questions and approvals wait for the last look for 8 seconds at most
  (`TestThePostsWaitForTheLastLook`), so the last work comes above the question (`TestTheQuestionComesAfterTheLastWork`). A look that Slack limits, or kagent doesn't answer, goes on for two minutes more
  without holding anything up (`TestALimitedLastLookIsNotLost`, `TestAnApprovalIsNotHeldUp`,
  `TestAHungCallDoesNotHoldUpTheWork`, `TestAnAgentStillShowsAfterTheHold`). When Slack limits changes at the end of a
  step, its last stretch can be lost, and the old message keeps a running call for good. The thread takes the status line
  away when the last look ends. While kagent's task works on after its step, the line can say so for up to two minutes
  (`TestAStatusIsTakenAwayAfterTheLastLook`). A run in the same step is not read again once its work shows
  (`TestAShownRunIsNotReadAgain`). The look ends as soon as a later step works, or the run is closed
  (`TestTheNextStepsWorkDoesNotWaitForTheLastLook`). A worker with one slot for activities still posts the approval, and a worker that
  stops ends as fast as with `short` (`TestAStoppingWorkerEndsAtOnce`).
- A run that started before this setting, or whose agent's runtime saves no tool calls, shows what it can.

The first look of a ShowWork has its calls in the trace of what started it, and the looks after that leave none
(`TestAWorkLeavesOneTrace`). The calls are the bridge's, so `kw_slack_calls_total`, `kw_chat_calls_total` and the traces of
[Tempo](#find-out-why-in-tempo) have them. A message of the work counts for [Slack's limits](#limits) like any other. The
keys of these messages stay out of what a thread reads as its own posts (`TestAWorkPostIsNotToldToTheRun`), and an agent that
answers in the thread never gets them (`TestWhatTheAgentReadsOfPosts`).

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

5. Invite the bot to each channel the bridge posts to or an agent answers in, with
   `/invite @kworkflow`. The bot posts only to channels it is a member of.
   The bridge also sends the server a message from a channel that the config doesn't name, and the server answers
   `not_our_channel` and stores nothing. That costs an HTTP call, one look at Temporal and an access review, which the
   server keeps for 10 seconds. After that answer the bridge sends no event of that channel for 5 seconds, so a busy
   channel costs one call every 5 seconds. Direct messages that no agent takes, messages of bots and messages of
   shared channels that the config doesn't name stay in the bridge.
6. Set the chart values and upgrade the release. Set `slack.channels`, `slack.agents` or both. Each person who acts in
   Slack needs a [Person record](auth.md#people-and-their-records) with their Slack account:

   ```yaml
   people:
     records:
       - user: alice@example.com
         groups: ["oidc:payments"]
         accounts:
           - {system: slack, id: T0123ABCD/U0456EFGH}   # <team ID>/<user ID>
   server:
     inboxTokenReview:
       enabled: true
   slack:
     enabled: true
     tokensSecret: slack-tokens
     channels:
       - namespace: payments
         name: release-review   # a WorkflowTrigger's name, or a Workflow's for /kw start
         channel: C0789IJKL
         reader: {user: payments-bot@example.com, groups: ["oidc:payments"]}
     agents:
       C0789IJKL: {namespace: payments, name: coder}   # answers mentions in the channel
   ```

`/kw whoami` shows a person whom kworkflow doesn't know their account as a line to add under `accounts`, `- {system: slack, id: T…/U…}`. A user's ID is also under
**Copy member ID** in their Slack profile. The team ID is in the
workspace's URL in Slack's web client, `https://app.slack.com/client/T…/…`. A channel's ID
is at the bottom of its **About** tab.

### Connect people by their address

With [`people.connect.byEmail`](operations.md#connect-slack-by-address) and [SCIM](operations.md#take-people-from-an-identity-provider),
a person whom the identity provider pushed needs no operator for Slack. Their first message, click or `/kw` command
from an account that no record lists makes the bridge ask Slack for the account's address. When Slack has confirmed it and a pushed
record has the same one, the server adds the account to that record, and the person privately reads:

> I've connected your Slack account. In kworkflow you are *Name*. If that's you, ask me again. If not, tell an operator, and don't use me until then.

The message, click or command does nothing else, and nothing starts later from it, also not after the person edits it or the
thread is read again (`TestAFirstMessageOnlyConnects`, `TestAClickAndACommandOnlyConnect`). The name comes from the
provider, so the bridge escapes it for Slack's markup (`TestAConnectedNameCantMarkUpAMessage`). The person asks again, and it works.
Somebody who isn't connected reads the note that they read before: ask an operator. The bridge tries an account
once in 30 seconds in each bridge process, and again at once after a try that ran out of time, so a person who writes again and again costs one call to Slack and one to the server
(`TestAnAccountThatIsNotConnectedCostsOneCall`). It needs the scopes `users:read` and `users:read.email`, which both manifests list and which you add
to an existing app as [below](#update-an-app-you-already-have) says. [Auth](auth.md#a-slack-account-by-address) has the rule, and what an address that
somebody can edit risks.

### Connect people with a link

With [`people.connect.byLink`](operations.md#connect-slack-with-a-link), a person whom no record lists, and for whom Slack has confirmed an address, reads this
when they write to the bot, press a button of a task or use `/kw`. Only they see it, as an ephemeral note, with a button **Connect my account** that opens their link:

> I can't act for you yet, because I don't know who you are in kworkflow. This button connects your Slack account to your sign-in. Only you can see it, and the link works for 30 minutes. When you're done, ask me again.

The message, click or command does nothing else (`TestAStrangerGetsAButtonOnlyTheySee`). A second message within 30 seconds shows the same link and costs no call, and one after that gets a new
link (`TestASecondNoteShowsTheSameLink`). After the person connects, they ask once more and it works, once the bridge's earlier answer about the account is 5 seconds old
(`whoFor`, `TestAPersonWhoConnectedIsServedWhenTheAnswerIsOld`). Connecting takes longer than that, and a message within those 5 seconds shows the note again. When
Slack's rate limit, the server or a timeout keeps the bridge from finding out, the person reads "I can't tell right now. Try again in a minute." and not a request for a
record (`TestAFailedTryIsNotAnAskForARecord`). Guests, bots, strangers and unconfirmed addresses get no
link (`TestNoButtonForAGuestOrAnUnconfirmedAddress`). The chart sets `connect` in the bridge's config when `byEmail` or `byLink` is on, and the bridge asks the server only then. The server's answer says
whether the person is connected or gets a link. `/kw whoami` shows the button and, under it, the line to add to a record, for a link that can't help, such as one for a different address. In a direct message the note is ephemeral too, as every note of the bridge to one person is.

The link is in the button and nowhere else. It is in no public message, log line, trace attribute, metric label or error text
(`TestNoLinkGetsIntoALogOrATrace`). When Slack refuses the note, the bridge posts nothing in its place, and the person gets no note. `/kw whoami` still answers them, through the command's own reply. A refused note to
a click or a command counts in `kw_slack_gave_up_total` with the kind `private_note`. A refused note to a message does not, because a stranger must not be able to set off the alert. It is in a
log line (`a thread's call`, with the error code of Slack) and in a failed span (`TestNoLinkGetsIntoALogOrATrace`). A person who doesn't press the button reads the note again on their next message.

The server takes the messages of strangers, who have no record, up to 20 in a burst and then one every 6 seconds for each bridge. The rest get no note and start nothing.
A button shows on a mention, in a direct message and on a click, over Socket Mode and over the webhook (`TestAStrangerGetsTheButtonWhereverTheyWrite`).

### Update an app you already have

An app made from the manifest of 0.29.1 needs no change for runs, and none for mentions in
channels, because both use the scopes and events it has. Direct messages need more:

1. In Slack's app settings, open **App Manifest** and paste the new
   [slack-app-manifest.yaml](slack-app-manifest.yaml). It adds the `im:history` scope, the
   `message.im` event, and the **Messages** tab that lets people write to the bot.
2. Under **Install App**, reinstall the app to the workspace. Slack gives an app a new scope
   only when it is reinstalled.

Until you reinstall, Slack sends the bridge no direct messages, and the bridge does everything
else as before.

To [connect people by their address](#connect-people-by-their-address), add `users:read` and `users:read.email` to the app's
scopes, and reinstall it. Slack gives an app a scope only at a reinstall, and the bridge logs `slack refuses users.info` until you do.
Leave both out when neither `people.connect.byEmail` nor `people.connect.byLink` is on. Without them the bridge can't read an address, so nobody connects by address
or with a link, and everybody reads the note that asks for a Person record. A message or `/kw runs` says "I can't match your Slack account", and `/kw whoami` says "I don't know you yet" with the line to give an operator. The bridge logs `slack refuses users.info` once. Without `users:read.email` alone it logs `slack gave no address for a member`.

For a Workflow with `conversation.place: channel`, add `code_channels:manage` and `channels:read` to the app's scopes, and
reinstall it. Until you do, such runs stay in the thread where somebody asked for them, and the bridge logs `no code
channel` with `missing_scope`.

## Webhook mode

The bridge takes what people do in Slack in one of two ways. Over Socket Mode, the bridge opens a
connection to Slack, and Slack needs no way in. In webhook mode, Slack sends each event, click and
command as an HTTPS request to a URL of the bridge. An app uses one of the two, not both.

Slack [recommends](https://docs.slack.dev/apis/events-api/comparing-http-socket-mode) request URLs for
production. Use webhook mode to run more than one bridge. Any bridge can take any request, and an
event that one bridge fails goes to another on Slack's next try. Webhook mode needs a public HTTPS
address with a valid certificate. Socket Mode needs none, and is the simpler start.

To set it up, follow [Set it up](#set-it-up) with these changes. We tried events and clicks with two
bridges in a real workspace on 2026-12-29, without the chart and without `/kw`.

1. Create the app from [slack-app-manifest-webhook.yaml](slack-app-manifest-webhook.yaml), with
   your host in the three URLs. Slack can't reach the URL yet and may say so. Skip the step that
   makes an app-level token. Webhook mode has none.
2. Put the app's signing secret in the Secret in place of the app-level token. It is under **Basic
   Information**, in **App Credentials**:

   ```sh
   kubectl -n kworkflow create secret generic slack-tokens \
     --from-literal=botToken=xoxb-... --from-literal=signingSecret=...
   ```

3. Set `slack.mode: webhook` and upgrade the release. The chart then runs two bridges, or as many as
   `slack.webhook.replicas` says, spreads them over nodes and keeps one through a node drain.
4. Route a public HTTPS host to the Service `<release>-slack-requests`, port 80. The chart has no
   Ingress or HTTPRoute, as it has none for the server. Only the path `/slack/events` needs to be open:

   ```yaml
   apiVersion: gateway.networking.k8s.io/v1
   kind: HTTPRoute
   metadata:
     name: kworkflow-slack
     namespace: kworkflow
   spec:
     parentRefs: [{name: public, namespace: gateway}]
     hostnames: [slack.example.com]
     rules:
       - matches: [{path: {type: Exact, value: /slack/events}}]
         backendRefs: [{name: kworkflow-slack-requests, port: 80}]
   ```

5. In the app's settings, under **Event Subscriptions**, have Slack check the URL again. The bridge
   answers the check once its signature is right, and Slack shows the URL as verified. Slack signs
   this check like every other request.

To move an app from Socket Mode, keep the time short in which neither way works:

1. Add `signingSecret` to the Secret. It can hold `appToken` too.
2. Set `slack.mode: webhook` and upgrade. From here the bridges have no Socket Mode connection, and
   Slack still expects one, so what people do in Slack reaches nobody.
3. Route the host to the Service, then paste the webhook manifest under **App Manifest** and save.
   Slack checks the URL and sends to it from then on.

A reply in a thread from the time between is found by the look for missed messages, an hour
later at most. A mention outside of a thread, a click or a `/kw` from that time is lost. Pasting the
manifest first is worse, because it cuts Socket Mode off before the bridges take requests.

A bridge in webhook mode whose `signingSecret` is missing or empty doesn't start, and its log names
the file. A rollout then stops at the first new pod, and the old pods go on.

The chart's NetworkPolicy lets every pod in the cluster reach the bridges' port for Slack's
requests, because it can't know where your ingress controller runs. The bridge takes only what Slack
signed. Its port 8080 stays the worker's alone.

Over Socket Mode the chart runs one bridge. Slack would take up to 10 connections from one app and
send each event to any of them, so more could work. Nobody has tried it in a real workspace, so
the chart doesn't offer it.

Without the chart, `kworkflow slack` runs in webhook mode when `--slack-signing-secret` names a file
with the signing secret, and `--slack-app-token` is left out. It then listens on
`--slack-requests-listen`, `:8081` by default, and takes all three kinds of request at
`POST /slack/events`.

What the bridge does with a request:

- **It checks the signature first.** It reads no body before the headers have a signature and a
  timestamp less than five minutes off. Then it reads at most 1 MiB, and checks Slack's
  [signature](https://docs.slack.dev/authentication/verifying-requests-from-slack) over the raw body
  and the timestamp before it parses anything. A request that fails gets a 401 with no body and no
  span, and counts with the outcome `unsigned`, which feeds no critical alert because anyone can
  cause it. The log line names the reason and nothing of the request. A signed request that the bridge
  can't read gets a 400 that tells Slack not to send it again. Test:
  `TestARequestThatSlackDidNotSign`.
- **Bodies that nobody signed share 16 MiB.** A body arrives in one of 192 buffers of 64 KiB that
  the bridge keeps. One that outgrows its buffer moves to one of 4 buffers of 1 MiB. With every
  buffer of a size taken, one more body cuts off the oldest sender of that size and waits up to
  2 seconds. A body has 3 seconds to arrive, because Slack gives up then. Up to about 100 hostile
  connections leave Slack's requests alone, also when a body comes 100 ms after its headers. A
  signed body over 64 KiB can fail while unsigned senders hold the 4 large buffers. Test:
  `TestSlowBodiesDontKeepSlackOut`.
- **256 connections at a time.** The listener for Slack's requests takes no more, and one more
  waits until another closes. That bounds what connections cost before a request is read, at up to
  64 KiB of headers each. Three floods took one bridge process to 177 MiB at most, under a Go
  memory limit of 230 MiB: 100 clients without a signature that reconnect at once, 400 stalled
  bodies, and 3,000 connections with large headers. That was on a Mac and not in a container.
  Port 8080 for the worker and the port for probes and metrics have no such bound.
- **More than that is the ingress's job.** Whoever holds 256 connections open keeps Slack out for
  as long, and with more than 192 slow senders the bridge cuts off whoever is oldest, which can be
  Slack. Set two things at
  your ingress or load balancer. Have it buffer a request before it passes it on, so that a slow
  body never reaches the bridge. NGINX does that by default (`proxy_request_buffering on`). And
  limit the connections from one address, with `limit_conn` in NGINX or the same in yours.
- **An event gets its 200 once the server has it.** Over Socket Mode the bridge acknowledges an
  event at the same point. When the server doesn't take the event within 2.5 seconds, the bridge
  answers 503. Slack then sends the event again, at once, after a minute and after five minutes.
- **A click gets its 200 within 2.5 seconds.** The bridge goes on with it when the inbox takes
  longer. `/kw` gets its 200 at once. Slack's pages name no retry for a click or a command. We read
  that as "sent once", and nobody has watched the real Slack for it yet.
- **The same request twice has one effect.** That holds for Slack's retries, for two bridges and
  for a replay inside the five minutes. The server takes each event once, an answered task takes no
  second answer, and a start by `/kw` keeps its run. Test: `TestTheSameRequestAtTwoBridges`.
- **It reads the signing secret for each request.** To change the secret, press **Regenerate** in
  Slack and update the file. Slack's page names no time in which the old secret still works, so
  expect refused requests until the file has the new one. Slack sends the events again. A click or
  a command in that time is lost, and the person sees Slack's error. Test:
  `TestASigningSecretThatChanges`.

Webhook mode has no connection, so the bridge can't see that Slack doesn't reach it.
`kw_slack_requests_total` counts what arrives, by `kind`, `outcome` and `reason`. When more than 95 %
of an app's events fail within an hour, and there were more than 1,000, Slack
[switches the events off](https://docs.slack.dev/apis/events-api/) and mails the app's owner.

Over Socket Mode, the bridge has the server's threads look for missed messages each time it
connects, which finds a reply within about 20 seconds of the way back. A bridge in webhook mode
can't see that Slack doesn't reach it. It asks at its start and after an event that nobody stored.
It asks when Slack sends any request again, at most once in 10 minutes, because Slack then failed
to deliver something (`TestARetryStartsALook`). And it asks every hour, for a reply that Slack gave
up on while nothing else came (`TestAQuietBridgeLooksForMissedMessages`). So such a reply can wait
up to an hour. It isn't more often because a look has every thread of the last day read its replies
once, with one `conversations.replies` call and one workflow run each. Slack allows an internal app
50 or more of those calls a minute. Two bridges ask at the same minute, so a thread that gets both
reads once. A message to the bot outside
of a thread that Slack gave up on is lost in both modes.

## How runs find their channel

A run's ID is `run/<namespace>/<name>/<suffix>`. `<name>` is the WorkflowTrigger that started
the run, or the Workflow for a run that `/kw start` or `POST /v1/runs/{namespace}/{workflow}`
started, or that another run called. Each item in `slack.channels` takes the runs whose
namespace and name match it. An item without `name` takes the namespace's runs that no other
item names. A run that no item matches gets no thread. Two items can't have the same namespace
and name, so each run has one reader. To show a channel the tasks of several groups, give its
one reader all of them.

The mapping lives in the bridge's config, not in the Workflow, because the inbox shows a
run's ID and not its Workflow. Reading the Workflow behind a trigger would need the bridge
to read WorkflowTriggers in every namespace. A channel per trigger also lets one Workflow
post its scheduled runs and its runs from GitHub to different channels.

### Runs that start without a thread

A Workflow's author sets [`conversation.place`](runtime.md#where-people-see-a-run) for work that
people needn't follow. The config still says which channel a thread goes to.

- **`whenNeeded`** posts nothing while the run works alone. The thread starts at the first of these:
  - The run waits for a person, also for someone who can answer only in the inbox.
  - The run fails, runs out of time as a whole or is terminated, or a person's no ends it.

  The thread begins with the checklist as it is then. Below it is what the run did so far,
  with every report in full, and then come the task's buttons or the end. From then on, it is a thread
  like any other. A run that ends well before that posts nothing, and neither does one that someone
  cancels. A question that [another agent answers](runtime.md#when-the-agent-asks-a-question) starts no
  thread. A thread that starts later says who answered (`TestARunThatNeedsNobody`). Other
  test: `TestWhenARunGetsAThread`.
- **`none`** posts nothing, whatever happens. A task waits in the inbox and nobody hears of it in
  Slack. If nobody looks there, the run waits until the policy's `deadline` or the step's `timeout`
  passes. So use `whenNeeded` for a Workflow that asks a person anything, or give the
  policy a `deadline` and a [`remind`](runtime.md#reminders). The Workflow's
  [`conversation.agent`](#an-agent-that-answers) then answers only [messages](runtime.md#messages-to-a-run)
  sent through the inbox API.
- **Asking in Slack.** A run with `whenNeeded` that someone [asks for](#ask-for-a-run) shows its checklist
  in their thread at once, because they wait for it (`TestAnAskedRunHasOneThread`). The compiler refuses
  `none` together with `allowedStarters.requests`.
- **`channel`** starts the run's place at once. A run that somebody asked for in a thread gets a channel of
  its own, and any other run gets a thread, as the entry "A code channel" under [Limits](#limits) says. The
  compiler refuses `channel` without `allowedStarters.requests`.
- **`/kw`.** `/kw start` says in its answer when the run gets no thread, or gets one only if it needs a
  person or fails (`TestACommandStartsOneRun`). `/kw runs` lists these runs like any other.

### Runs that another run called

Each run that [another run called](runtime.md#calling-another-workflow) gets a thread of its
own, so people can steer it and answer its tasks there. The thread goes to the channel for the
called Workflow's name. An item without `name` takes these runs too, so give a Workflow that is
called many times an item and a channel of its own. The calling run's thread shows only its own
stages.


### The line of the work

The first message is far above the end of a long thread. So while the run works, my newest message in the thread has a
small line of its own, under everything else in it, whatever the message says. It needs no setting and works for every
Workflow. Under an approval it comes under the note, so the decision is first:

```text
Go ahead?
@alice approved. I'm on it.
Write the fix · started at 10:24 AM · 17 tool calls, the latest at 10:41 AM
```

The line has the words of the first message's row, so a step with `parallel` or `forEach` shows its parts too
(`TestTheLineOfTheWorkShows`, `TestTheLineOfAStepWithPartsShowsTheirProgress`). It follows the step that the run works on,
also when the step starts again or the next step has no post (`TestTheLineOfAStepThatStartsAgain`,
`TestTheLineOfANextStepThatNeedsNoPost`). A newer message of mine takes the line from the older one, so no two messages have
it (`TestTheLineOfTheWorkMovesToTheNewestMessage`). That includes my answer to a person who writes in the thread.

The thread changes the message and posts none, so nobody gets a notification. A new step, or a change of what goes on, such
as a retry, a stop or a question, shows at once (`TestTheLineOfARetryShowsAtOnce`). A new count, a time or a part done
changes it at most once a minute, and a change that waited goes out when the minute is over
(`TestTheLineOfTheWorkChangesOnceAMinute`, `TestTheLineOfTheWorkShowsAHeldChangeWhenTheMinuteIsOver`).

When the run waits for a person or an event, or ends, the line says how long the last step took and its tool calls, as in
"Write the fix · took 13 minutes · 17 tool calls" (`TestTheLineOfTheWorkStopsSayingItGoesOn`,
`TestTheLineOfTheWorkFollowsPastAWait`). A step with parts has no count there
(`TestTheLineOfAnEndWithPartsHasNoCount`). A post of several messages has no line, and the message before it loses its
own (`TestTheLineOfAPostThatCannotChange`). With [`conversation.detail: full`](#the-agents-work) the agent's own messages
show the work, so no message has a line (`TestNoProgressWithFullDetail`).

When the thread can't read the run for a minute, or at once when no read can work, the line says the step and the last
count and no more, and a new message gets no line until a read works
(`TestTheLineOfARunThatNobodyCanRead`, `TestTheLineOfTheWorkStaysBlankWhileNobodyCanReadTheRun`). A read that fails for a few
seconds keeps it (`TestTheLineOfARunThatRefusesForASecond`). A failed read of a conversation with the
agent doesn't count (`TestTheLineOfTheWorkIgnoresAFailedReadOfTheConversation`).

### The status line

While an agent works, Slack shows a line such as "kworkflow is working: Write the fix" at the
bottom of the run's thread. It starts with the app's name and has the description of the stage or
step that the run is in, or its name. The text after the app's name is at most 50 characters, so
the bridge cuts a description over 38 characters and ends it with "…". It shows `<` and `>` as `‹`
and `›`, so that no description can mention anyone (`TestWhatTheStatusSays`). The first message has all
of it.
While the agents of a `parallel` or a `forEach` work, the line describes that step and not the
steps inside it. In a conversation it says "kworkflow is working on a reply...", from the message
to the reply.

With [`conversation.detail: full`](#the-agents-work) each message about the agent's work takes the line away, and the
thread sets it again after the message.

The line goes away when no agent works: the agent asks a person something, or the run reaches
an approval, waits for an event or ends. An agent that waits for a person takes the line away
even when the channel's reader can't see its question. In a `parallel` or a `forEach`, the
line stays while another agent works. A run that
[calls another Workflow](#runs-that-another-run-called) shows no line for the called run's
agents. The called run's own thread does, if it has one. Tests:
`TestWhatTheStatusSays`, `TestTheStatusOfATalk` and `TestGetRunCountsTheAgentsAtWork`.

Slack removes a status
two minutes after the app set it, and when the app posts in the thread. The thread sets it
again each minute (`TestTheStatusStays`). When it can't read a run
for about a minute, it takes the line away (`TestNoStatusWithoutARead`). A bridge that stops leaves
its lines to Slack, which removes them within two minutes.

No post or answer waits for a status call. After a failed call the thread tries again,
and after a 429 it makes no status call for as long as Slack asks. Tests:
`TestAStuckStatus`, `TestARefusedStatus` and `TestTheStatusStays`.

The thread's workflow sets the line, through the bridge:

- In a run's thread, the line says "kworkflow is working on a reply..." while the agent answers a
  message (`TestWhatTheStatusSays`).
- It changes when the run [tells its thread](runtime.md#how-a-run-tells-its-chat-thread) that
  something changed. It goes away when no agent works (`TestWhatTheStatusSays`,
  `TestTheStatusOfATalk`). When nothing tells the thread that the run ended, the line can stay for
  up to 5 minutes, until the thread next reads the run. The thread takes the line away once a read has
  failed for a minute, so within 6 minutes of the start of an outage. The line comes back after a read that works
  (`TestNoStatusWithoutARead`).
- After a failed call the thread tries again a minute later, or as long after as Slack asks
  (`TestTheStatusStays`). A text that Slack refuses isn't tried again until the text changes
  (`TestARefusedStatus` in `internal/chat/thread`). A stuck call holds up no message and no answer
  (`TestAStuckStatus`).

## Talk to an agent

`slack.agents` says which kagent Agent answers where. Nothing answers until you set it, and
no agent answers in a channel it doesn't name:

```yaml
slack:
  agents:
    C0789IJKL: {namespace: payments, name: coder}
    directMessages: {namespace: payments, name: coder, context: none}
```

`context` says whether the agent also gets [what the thread says](#what-the-agent-knows-of-a-thread)
around a message. It is `thread` by default. With `none`, the agent gets only the messages
sent to it.

Each person also needs a Person record with their Slack account, and the verbs `create` and `get` on the
agent's conversations ([who may talk to an agent](auth.md#who-may-talk-to-an-agent)).
With `create` alone, a person can send a message and the bridge can't read the reply as them.

Everyone in a channel can read the agent's replies, its questions, and the arguments of the
tools it asks to run. Don't name a Slack Connect channel in `slack.agents`, or a channel with
people who shouldn't see those.

- **In a channel,** mention the bot in a message outside a thread. That message starts a
  conversation in its thread. To go on, reply in the thread. You don't need to mention the bot
  again.
  - The agent answers every reply from a person whom kworkflow knows, not only from the one who
    started the conversation. Each sender needs their own grant. Each reply is a turn and costs
    model time, even a "thanks" from one person to another.
  - The agent doesn't answer a reply that mentions someone else and not the bot. A mention of a
    user group, `@here`, `@channel` or `@everyone` counts too. The agent still reads that
    reply at its next turn, so side talk in the thread isn't private from it. Talk outside the
    thread, or set `context: none`, to keep something from the agent.
  - In a thread that started without a mention of the bot, the agent answers only the messages
    that mention it. People can ask it something partway and keep talking without a model
    call. With its first answer the agent reads what the thread said before.
  - The thread's first message decides, as it reads now. Take the mention out of it, and the
    agent answers only the replies that mention the bot. The same goes when you delete it. Add a
    mention, and the agent answers the replies from then on, but not the edited message. A bot's
    message never starts a conversation. Tests: `TestWhichMessagesTheAgentGets`,
    `TestAChangedFirstMessage`.
- **In direct messages,** write to the bot without a mention. Each message outside a thread
  starts a new conversation, and the agent answers in that message's thread. Reply in the
  thread to go on. So a person can keep two requests apart, or start afresh.

The first reply in a thread says how to go on. What people see:

| When | In Slack |
|---|---|
| The agent has the message | The reaction :eyes: on it, until the reply comes, and the [status line](#the-status-line) while the agent works |
| The turn finishes | The reply in the thread, with its [Markdown rendered](#markdown-in-a-reply). The agent's text can't mention anyone, hide a URL behind other words or show a link preview. The bridge splits a reply over about 3,500 characters or 47 paragraphs, lists and other parts, and cuts it after 10 posts |
| The agent asks a question, or needs an approval for a tool | The task in the thread, as for a run, with "Only @alice can answer this". Everyone in the thread sees the question and the tool's arguments. The inbox refuses anyone but the sender of that message |
| Slack can't show all of a task, for a run or an agent | The part that fits, no buttons, and a line that says to answer in the inbox, which has all of it (`TestNobodyAnswersWhatTheyCannotSee`). Slack's limits are 3,000 characters of text and 75 for a choice |
| The turn fails | A sentence chosen by the failure's type. The thread never shows the error itself (`TestATurnWithoutAReply`) |
| The agent's session was gone | "I lost track of this conversation, so I know only what I could read here." above the reply. With `context: none`, the line ends "so I no longer know what was said before" |
| A message links to a message in another channel | A note that only the sender sees. It says that the bot didn't get what the link says |

### Markdown in a reply

The bridge reads the agent's Markdown and builds Slack's
[rich text](https://docs.slack.dev/reference/block-kit/blocks/rich-text-block) and
[table](https://docs.slack.dev/reference/block-kit/blocks/table-block) blocks from it. The
agent's text goes only into text elements, so `<!here>` and `@channel` stay text. The bridge
never writes a mention (`FuzzAgentTextStaysHarmless`). What people see:

| In Markdown | In Slack |
|---|---|
| A heading | A bold line. All levels look the same |
| Bold, italic, struck out, `code`, quotes, lists, task lists, code blocks, rules | The same. A list goes six levels deep, and deeper ones stay at the sixth |
| A link or an image | Its text, then its host as the link, such as "the docs (example.com)". The whole address stands there when the text could pass for an address itself, such as "acme/shop#7" or "example.com". Only `http`, `https` and `mailto` addresses become links. One with a user name in it, such as `https://bank.example@evil.example`, shows as text (`TestLinksShowTheirAddress`) |
| Code | Each character as the agent wrote it, so it is safe to copy (`TestCodeStaysAsWritten`). The language after the opening fence doesn't show |
| A table | A Slack table, up to 20 columns. A wider one, or one with a row too long for a post, becomes lines with " \| " between the cells |
| HTML | As typed, except that `<br>` starts a new line |

- **Direction marks.** The Unicode characters that reverse the text after them could make an
  address or a line of code read as another. They show as `\u202e` and the like, in code too.
- **Long replies.** The bridge cuts between paragraphs, lists and other top-level parts, and
  inside one only when it doesn't fit a post by itself. The rest of a code block is a code block in
  the next post, and a table has its header again (`TestSplit`).
- **When Slack refuses a post,** the bridge posts the same text without formatting
  (`TestAPostWhoseBlocksSlackRefuses`). [That holds for runs too](#when-slack-refuses-what-a-message-holds). When Slack asks it to wait, or may have stored the post, the
  bridge tries again with the formatting (`TestWhatSlacksAnswersMean`).
- **Emoji codes.** A code such as `:tada:` shows as typed.
- **Extreme replies.** A reply with hundreds of lists or quotes in one another shows as typed. So
  do the tables of a reply that has more cells than ten posts can show.

Notifications have the text without formatting. The bridge doesn't render tasks, because an
approver has to see exactly what the tool gets.

When a message doesn't reach the agent, the bridge says why in a note that only its sender
sees. It says nothing about a reply that isn't for the agent, or when it can't read the
thread's first message to tell. The [trace](#find-out-why-in-tempo) says why.

| When | The note says |
|---|---|
| kworkflow doesn't know the person, who mentions the bot or writes to it directly | An operator must write a Person record with their Slack account |
| The message has no text besides the mention, or only a file | The bot can only read text |
| The person's [record refuses them](auth.md#what-a-suspension-stops) | An operator must check their kworkflow account. The bot may not have kept the message. If nothing comes of it, they try again once their account works |
| The inbox answers another 403 | They don't have access to the bot here |
| 404 | The bot isn't set up for this conversation, or they don't have access to it. The agent doesn't exist, or they may not reach it |
| 413 | The message is over 4 KiB. The bridge doesn't split it, because each part would be a turn of its own |
| 429 | Too many messages wait in this conversation |
| The first message of the thread is deleted, and nothing in the thread says whose it is | To start a new thread |
| Slack leaves the metadata out of the bridge's own posts | An operator must check the app's scopes. See [Limits](#limits) |
| 503, or no answer, three times | The bot doesn't know whether it got the message. If the agent has it, its reply still comes |

Bots' messages, edits, deletions and the bridge's own posts start no turn. The agent reads an
edited message again at its next turn, and never hears of a deletion. A message with text and
a file sends the text and the file's name. The thread sends its messages one at
a time, in the order of the chat (`TestMessagesOfOneMoment`). A message that the inbox can't take
holds up the ones after it (`TestAMessageWhoseHandlingFailed`).

**Runs and conversations.** A thread belongs to a run or to a conversation. A conversation's
thread becomes a run's when someone [asks for a run](#ask-for-a-run) in it. In a run's thread
replies go to the run, even one that mentions the bot, but not
[one to someone else](#talk-to-each-other-in-a-runs-thread). The bridge can't yet link a run that the agent starts to the conversation it
came from. The run opens its own thread when `slack.channels` takes it. Ask the agent to name
the run in its reply.

**The conversation's key.** The key is `<channel ID>:<timestamp of the thread's first message>`,
both from Slack's event. A person can't choose it by typing. Each message has its channel and
timestamp as its `id`, so a message that Slack delivers twice reaches the agent once.
[Conversations with an agent](runtime.md#conversations-with-an-agent) says how long a
conversation lasts and what the agent gets.

#### When Slack refuses what a message holds

Slack can refuse a message because of its buttons, its formatting or its length. The bridge then posts
the message without blocks. When Slack refuses a change to a message, the bridge does the same.

| Message | What people see |
|---|---|
| A run's first message | What the run is about, what it does, its checklist and its ID. Times are in UTC. In place of the button, a line says to write `stop` |
| A task | Its title and body, and "Answer this in the inbox." It has no buttons, because it doesn't show all that a person would approve |
| How a task ended | The task's title, its body and how it ended |
| A card for a [request](#ask-for-a-run) | No card. The person who asked gets a private note with the `/kw start` line that starts the same |
| An agent's reply, what a run did, or how it ended | The same text without formatting |

Tests: `TestAPostWhoseBlocksSlackRefuses`, `TestATaskWhoseMessageCannotChange` and
`TestACardThatTheServiceRefuses`.

For each message or change that people see this way, the bridge logs `post without formatting` once. The
line has Slack's error and the places in the message that Slack names, such as
`invalid_blocks at /1/elements/0/text/text`, and none of the message's text
(`TestARefusalIsLoggedWithoutItsText`). `kw_slack_calls_total` counts the refusals.

After any other error, such as for an archived channel or a missing scope, the bridge tries the message
again as it was (`TestWhatSlacksAnswersMean`). When Slack may have stored the message, the bridge
looks for it in the thread first.

## What the agent knows of a thread

The agent knows what it has been told: the thread it is in, and messages in the same channel
that a person links to. The bridge gives it no search and no way to look anything up. The
agent's own tools are a separate matter, as [Let an agent search
Slack](#let-an-agent-search-slack) describes.

Before each turn, the bridge reads the thread from Slack and sends what the agent hasn't had.
On the first turn that is everything before the message, so an agent asked partway through
knows how the thread began. Later it is what was said since the last turn it finished. After
the agent's session is gone, or the conversation has ended, the agent gets the whole thread
again on the same turn. After a lost session, the next turn brings it once more. This needs no scope beyond the ones in the manifest.

The agent gets one line of JSON per turn, after a paragraph that explains it. Here an alert
started the thread, and Alice asks partway:

```json
{"from":"alice@example.com","via":"system:serviceaccount:kworkflow:kworkflow-slack","text":"why?","context":{"omitted":0,"messages":[{"author":"B0ALERTS","kind":"bot","at":"2026-12-23T10:00:00.0001Z","text":"Disk full on n1"},{"author":"bob@example.com","kind":"person","at":"2026-12-23T10:01:00.0002Z","text":"I cleaned it yesterday"},{"author":"U0456EFGH","kind":"unmapped","at":"2026-12-23T10:02:00.0003Z","text":"same on n2","files":["graph.png"]}]}}
```

Only `text`, from `from`, asks the agent for something. The paragraph says that `context` is
background, and that nobody in it asks for anything. `requests` in `context` lists the phrases by
which that person can [ask for a run](#ask-for-a-run), at most 20 of them. The agent that answers in
a run's thread doesn't get them, because the bridge answers such a request there itself. It also tells the agent to say what it
doesn't see when an answer depends on it, and not to guess.

- **Who said it.** The bridge takes `author` and `kind` from Slack's IDs. `person` is someone
  whose [Person record](auth.md#a-slack-account-and-its-record) lists the Slack account, by the
  record's `user`. `unmapped` is anyone else, also a
  person whom their record refuses, such as a suspended one. `bot` is an app. Both go by Slack ID.
  `agent` is an agent's reply that the bridge posted. Typed text can't change these (`TestWhoSaysWhat`).
- **Names in place of mentions.** In the person's own message and in kworkflow's posts, a mention becomes a
  name when it is of someone who wrote in the thread or behind a link, or whom a post of the bridge there
  mentions, such as whoever answered a task, and whom kworkflow knows. Anyone else stays a Slack ID there, also with a
  Person record, so nobody can learn whose account an ID is by asking the agent. In what others wrote, every mention
  stays a Slack ID.
- **How the bridge knows the names.** For each message to an agent, it asks the server once about each
  account that wrote in the thread or in a thread behind one of the message's links. It also asks about the people
  whom its own posts there mention and who wrote nothing, at most the first 20 by ID, and about nobody else. So the
  number of questions is the number of different writers in at most 4 threads, plus 20, and has no other limit. It asks ten
  at a time, for at most 10 seconds in all. If an answer about one writer is missing then, the message waits. The next
  try asks about all of them again, so no known person becomes `unmapped`. With 1,000 writers, an answer
  may take a little under 100 ms on average. Someone from another workspace whom only a post of the bridge mentions
  can stay a Slack ID, because the mention doesn't say which workspace. The message also waits while the server refuses the question, because
  [the bridge lacks its grant](auth.md#a-slack-account-and-its-record), and the bridge logs an error once
  (`TestAnAgentSeesAPersonByTheirRecord`).
- **What kworkflow posted.** A `decision` is an approval or a question as Slack shows it, and
  `outcome` says how it ended, such as "alice@example.com approved.", or that nobody has answered
  yet. The text can come from an agent or an issue, so only `outcome` says what was decided. A
  `notice` is a message on what the run did, on a decision that only the inbox takes, or on a run's
  end. What the post shows under that line, such as a step's report, is in `quote`, because an agent
  or an event can have written it. Both have the author `kworkflow`. They are the same in a run's thread, in a linked one, and
  in a conversation with an agent, whose questions are decisions too. Like its own replies, an
  agent gets those of its own thread only in a new session. Tests:
  `TestWhatTheAgentReadsOfPosts`, `TestALinkToARun`.
- **Forwarded messages.** A message that someone forwards is its own item. Its `kind` is
  `forwarded`, its `author` is the person who forwarded it, and its text starts with the name
  Slack gives for whoever wrote it. When Slack sends no text for it, the item is empty and
  marked `cut` (`TestAForwardedMessageIsNotTheForwardersOwn`).
- **What it leaves out.** A run's first message, buttons, hints, notes that only one person sees,
  the bridge's fixed answers, and Slack's notices such as "joined the channel". A bot's
  blocks and attachments become text. A file is only its name.
- **Links.** When the person who sends the message links to a message in the same channel, the
  agent gets that message and its thread. `linked` marks them. The bridge follows at most 3
  links in a message, and none in a linked message, in the thread, in an agent's reply or from
  a bot or a person whom kworkflow doesn't know. It takes a link only on the workspace's own
  host, reads the message through Slack's API, and never fetches a URL
  (`TestALinkOpensOnlyThisChannel`, `TestWhoseLinksTheBridgeOpens`).
- **Edits.** The agent gets a message it already had again when someone edits it, with
  `edited`. It gets it at the next turn, not at once.
- **What it doesn't see.** `omitted` counts the messages that the bridge left out for length.
  After the first turn the count can include some that the agent had before. It is 0 only when
  the bridge left out nothing new. `cut` marks a message that has more than the agent sees.
  `files` holds names only. `missing` lists what the bridge couldn't give: earlier messages in
  the `thread`, a `link` or a `file`.

A context takes at most 32 KiB as JSON, and one message in it 4 KiB. When a thread is longer,
the bridge keeps the linked messages, then the thread's first message, then the newest ones.
The rest of the linked threads takes at most half of the room. Half of what is left goes first
to people and bots, so a long reply of the agent or an old plan doesn't push out what they said.
The other half goes to the newest decision before anything else (`TestTheNewestDecisionStays`). The person's own message keeps
its separate limit of 4 KiB, and the bridge never cuts it.

**When Slack can't be read.** If the bridge can't read a thread it is following, or a link, it
sends the message anyway, and `missing` tells the agent. The person gets an answer, and the
next turn brings the part of the thread that this one lacked. For a thread it isn't following,
the bridge can't tell whether the thread belongs to a run, so it refuses the message with a
note, whatever `context` is.

### Let an agent search Slack

The bridge doesn't search. If you want an agent that does, attach
[Slack's MCP server](https://docs.slack.dev/ai/slack-mcp-server/) to the agent in kagent, as a
`RemoteMCPServer` that sends a Slack user token from a Secret. Everyone who talks to the agent
then searches as that one account. Anyone in the channel can ask for whatever the account can
read, and the answer appears in the thread. Use an account that is only in channels everyone
here may read, and grant its token `search:read.public` alone. Text in a thread or in a search
result can also lead the agent to search, so require an approval for the tool.

### Leave kagent's memory off

Don't turn on kagent's memory (`spec.kagent.memory` on the Harness) for an agent in Slack.
kagent keys memory by the agent and its caller. The caller is kworkflow for every person and
every channel, so what the agent saves in one thread can come up in any other, for anyone.
Memory outlives the thread's session too. kagent keeps an entry for 15 days by default, and
longer when it is found often.

## Who the bridge acts as

The bridge signs in to the inbox with a projected token for its ServiceAccount, with the
audience in `server.inboxTokenReview.audience`. The kubelet rotates the token, and the bridge
reads it again on every call. A ServiceAccount may act in the inbox only for a person. The bridge
names the person's Slack account, and [their record](auth.md#a-slack-account-and-its-record) says who that is.

- **Reading runs.** For each channel, the bridge lists and reads runs as the channel's
  `reader`. So the channel shows the runs in namespaces the reader may read, and only the
  tasks assigned to the reader or one of the reader's groups. Put the reader in the groups
  your Workflows' `humanPolicies` assign, or no buttons appear. Everyone in the channel sees
  what the reader sees. The inbox doesn't show a reader who decided a task or their reason,
  because both are step output, so the thread says only that a task was approved or rejected in
  the inbox. It names the person who clicks in the thread. For the same reason the thread
  never shows the run's `output`. With tenancy on (`tenancy.invokerServiceAccount` set), the inbox
  shows a person only the runs in namespaces where Kubernetes RBAC lets them `get`
  Workflows, so give each channel's reader that permission in the namespace it reads
  ([who sees runs](auth.md#who-sees-run-data)).
- **Acting.** A reply, a click or a `/kw` command runs as the person whose
  [Person record](auth.md#a-slack-account-and-its-record) lists the Slack account, with the
  record's groups and accounts. Without such a record nobody acts, and
  `/kw whoami` shows the person the account to give an operator. The account's team is the user's own
  workspace, which Slack sends as `user_team` in a reply and `user.team_id` in a click.
  Only members of the workspace that installed the app can run a command, so a command's
  `team_id` is theirs. A Slack Connect user from another workspace is unmapped unless
  a Person record lists their account in their own workspace. With
  [`people.connect.byEmail`](#connect-people-by-their-address), the first message of a member of the
  workspace without a record may connect their account to the pushed person with their address, and with
  [`people.connect.byLink`](#connect-people-with-a-link) gets a private button that connects it with their sign-in.
- **Talking to an agent.** The bridge sends each message as the person who wrote it. It reads
  the turns as one person in the thread, and as a turn's sender while that turn runs, because
  the inbox shows a task only to that person. It reads each conversation as the person who sent the message of
  its last turn. If that person lacks `get`, the bridge posts no reply (`TestTheBridgeOnlyReadsAsAReader`,
  `TestAPersonWhoMayNotRead`).
- **The grant.** The chart renders a ClusterRole that grants `impersonate` in `inbox.kworkflow.dev` on
  `chataccounts` named `slack`, which lets the bridge act for the people whose records list a Slack
  account. It also grants the channels' readers and their groups on `readers` and
  `readergroups`, [for reading](auth.md#a-grant-for-reading) alone, each by its name.
  It grants nothing in the cluster.

A task that sets `excludeInitiator` refuses the answer of a person whose record has no GitHub ID when the
run came from GitHub. Give the record their GitHub ID, and they can answer a
task of a run that someone else started. [Answering for someone](auth.md#who-sees-and-answers-a-task) explains why.

## Find out why in Tempo

With [tracing on](operations.md#traces), each thing the bridge does or refuses is in a trace. In
Grafana, open Explore, pick the Tempo data source, and run the query for what you saw.

To get a message's timestamp, copy its link in Slack. The link ends in `p` and 16 digits. Put a
dot before the last six, so `p1700000000123456` is `1700000000.123456`. The part after
`/archives/` is the channel. For a reply in a thread, `thread_ts` in the link is the thread's
timestamp.

| What you saw in Slack | Query |
|---|---|
| Any message, yours or the bridge's: what happened to it, or why it was posted | `{ span.slack.message = "<timestamp>" }` |
| Everything in a thread | `{ span.slack.thread = "<timestamp>" }` |
| The agent didn't answer a reply that doesn't mention the bot | `{ span.slack.message = "<timestamp>" }`. `slack.reason` is one of those in [Traces](operations.md#traces) |
| What became of a reply that was written while the bridge was down or had no connection | `{ name = "slack missed messages" }`, and the thread's `slack event` or `chat event` for the reply by its `span.slack.message` |
| No answer to a message or a click | `{ name =~ "slack event\|slack interaction" && span.slack.channel = "<channel>" && span.slack.outcome != "accepted" }` |
| A run's first message is out of date, or its thread lacks a task or its end | `{ name =~ "slack post\|slack update\|slack give up" && span.kworkflow.run = "<run ID>" }` |
| No :eyes: on a message that a run took, or one that stayed | `{ name = "chat mark" && status = error && span.chat.thread = "<timestamp>" }`. `chat.message` is the message's timestamp. The bridge's log has the cause, under `a thread's call` with the call `mark` |
| No status line while an agent works | `{ name = "slack status" && span.slack.thread = "<timestamp>" }`. `slack.status` is the text, empty when the bridge cleared it. A later try that failed is `{ name = "chat thread status" && status = error }` |
| Why a comment on a pull request did or didn't [show in the thread](runtime.md#waiting-for-events) | `{ name = "show event" && span.kworkflow.run = "<run ID>" }`. `kworkflow.shown.outcome` says why |
| A task: who shows it, and each click on it | `{ span.kworkflow.task = "<task ID>" }` |
| A task's buttons stay after it ended | `{ name =~ "slack update\|slack give up" && span.kworkflow.task = "<task ID>" }` |
| A click worked, but the run didn't move | `{ span.temporalWorkflowID = "<kworkflow.task of the click>" }` |
| No reply from the agent | `{ name =~ "chat thread status\|slack post\|slack give up\|chat give up" && (span.slack.thread = "<timestamp>" \|\| span.chat.thread = "<timestamp>") }` |
| A message has no formatting or buttons | `{ span.slack.plain_text != nil }`. `slack.plain_text` says why. For a change to a message, `{ name = "slack update" && span.error.type = "invalid_blocks" }` |
| A run failed | `{ span.kworkflow.run = "<run ID>" && span.kworkflow.failure.type != nil }`. `kworkflow.failure.type` says why. [Traces](operations.md#traces) says how to open what the agent did |
| Asking for a run started nothing, or a card's button did nothing | `{ name =~ "slack event\|slack interaction" && span.slack.message = "<timestamp>" }`. `slack.reason` says why |
| `/kw` failed or gave no answer | `{ name = "slack command" && span.slack.channel = "<channel>" }` |
| Slack refuses the bridge's calls | `{ span.error.type = "channel_not_found" }`, or another of Slack's error codes |
| The bridge reacts to nothing | `{ name =~ "slack connect\|slack disconnect\|slack envelope" }`. In [webhook mode](#webhook-mode), `{ name = "slack request" && status = error }` |
| The bridge stopped trying something | `{ name =~ "slack give up\|chat give up" }`. `slack.gave_up` or `chat.gave_up` is [what](operations.md#slack-alerts) |
| The bridge crashed | `{ name = "slack panic" }` |

In the trace, `slack.outcome` and `slack.reason` on the first span say how it ended.
[Traces](operations.md#traces) lists the spans and what each value means. Three things leave no
trace of their own:

- A run whose Workflow sets [`conversation.place`](#runs-that-start-without-a-thread) and that needed
  nobody so far.
- A run that no channel in `slack.channels` takes. The bridge never reads it.
- An event, a click or a command that Slack didn't deliver.

### Get an alert when the bridge fails

The chart has alerts for a bridge that lost Slack or the inbox, that Slack refuses, that hangs, or that
gave up on something a person needed. [Load the alerts and
dashboards](operations.md#load-the-alerts-and-dashboards) says how to turn them on. [Slack
alerts](operations.md#slack-alerts) says what to do for each. "kworkflow / Slack" is the dashboard.

Don't deliver these alerts only through Slack. When the bridge can't reach Slack, an alert there may not
arrive either.

## Limits

- **What the agent has of a thread.**
  - The bridge stores nothing of a thread. Each turn's context is copied into Temporal and
    kagent, as [auth.md](auth.md#what-a-conversation-keeps-of-a-thread) describes. Deleting a
    message in Slack doesn't delete a copy, and the agent isn't told.
  - The bridge reads the whole thread for each message to an agent. That is one
    `conversations.replies` call for each 1,000 messages in the thread, and the same for each
    linked thread. Posting the reply reads the thread once more, whatever `context` is. Slack
    allows an app made for one workspace at least 50 such calls a minute, so a thread of 5,000
    messages uses 10 of them for a turn. After a 429, the bridge reads no context for as long
    as Slack asks, and still sends and posts messages.
  - An edit to a message that no longer fits in the context counts in `omitted`, and its text
    doesn't reach the agent.
  - After a turn fails, the next one repeats its context, because the agent may not have had it.
  - When the session goes while two or more messages wait, the last reply of the old session
    may not reach the new one.
  - Slack's preview of a link is not in the context.
  - A forwarded message starts no turn unless the person adds text of their own. The bridge
    tells them so in a note. With `context: none`, the agent gets their text alone.
- **Requests for a run.** The bridge reads one page of the thread before it posts a card or starts a
  run in it, and one when someone presses a button. It also reads the thread when someone edits or
  deletes a message that can have a card. If the message that asked is deleted before the run's first
  message is posted, the run opens its own thread (`TestAnAskedRunHasOneThread`).
- **Restarts.** The thread is a workflow in Temporal, so a restart of the bridge or of the worker
  repeats no post and loses no message (`TestARestartRepeatsNothing`, `TestAKilledWorker`). The chart
  restarts the bridge when its config changes.
  - Each message the bridge posts in a thread carries
    [message metadata](https://docs.slack.dev/messaging/message-metadata) of type `kworkflow_post`
    that names the run and what the message is. The bridge reads only its own bot's messages, so another
    app can't take over a run's thread.
  - An app made from the manifest of 0.27.0 or older lacks the `metadata.message:read` scope.
    Add the scope and reinstall the app. Slack documents the scope as the one that reads
    message metadata, but its pages on reading history don't say whether they need it. Without it,
    Slack returns the bridge's own posts without metadata, and the thread can't tell them from other
    messages (`TestPostsWithoutTheirMarks`).
- **Tasks of the channel's reader.** The thread shows the tasks of the channel's reader. When a config
  change gives the channel a reader who isn't assigned a task the thread shows, the thread says the task
  can't be answered there any more and drops its buttons. The people it's assigned to can still answer it
  in the inbox.
- **Replies without a connection.** Slack may send no event for a message that someone writes while the
  bridge has no connection. The bridge has the server's threads read for what came in the meantime, after
  each new connection (`TestAReplyThatNoEventBrings`) and once the server is back after an event that
  nobody stored (`TestAReplyWhileTheServerIsDown`). If Slack sends the event later, the thread takes the
  message once (`TestAMessageComesTwice`).
  - When the server can't ask a thread, the bridge asks again for that one alone
    (`TestAFullThreadHoldsUpNoOther`), and for all of them again after a new connection
    (`TestTheBridgeAsksAgainForWhatIsLeft`).
  - A thread reads what came since its last read, from 10 minutes before that on, and also finds edits. It
    tries again for a day, and also when its run is over, but not after a refusal
    (`TestWhatNobodyDelivered`). A thread whose run is over and that nobody wrote in for a day isn't read
    (`TestAThreadThatEndedIsReadForADay`).
  - After a 429, the bridge makes no such read for any thread for as long as Slack asks
    (`TestThreadsShareSlacksWait`).
  - A read that is cut short leaves the threads it had no time for, and the next one asks each of them
    once (`TestALookThatIsCutShort`).
  - In a run that ended in the meantime, the reply gets the answer that the run is over
    (`TestAReplyAfterTheEnd`).
  - No read finds a click, or a message to the bot in a thread where the bot hasn't written yet. When the server is
    down, the bridge tells the writer of such a message that it can't take the message now, and to send it again if no
    answer comes in ten minutes. Slack sends the event three more times, over about six minutes. When the server takes
    none of them, the message counts in `kw_slack_gave_up_total` as an `event`. A stranger gets the note too, and
    their message counts, because nobody can say then whether a record lists them
    (`TestAMentionWhileTheServerIsDown`). The same holds while the server can't tell who is suspended and answers 503. When the bridge itself has no
    connection, nobody hears of it.
  - The bridge doesn't look for messages outside these threads. A request for a run or a first message to an
    agent that gets no answer has to be sent again. A click, an edit or a deletion that Slack
    doesn't send has no effect either.
- **Conversations and restarts.** A worker that dies at any step of a talk repeats nothing
  (`TestAKilledWorker`), and a long reply goes out once (`TestALongReply`). Test: `TestATalkOnTheDevServer`.
  - A reply that finishes after a config change that gives the channel another agent, or none, isn't
    posted.
  - When someone deletes a part of a reply, the thread doesn't post it again
    (`TestADeletedPartStaysDeleted`).
  - The thread keeps trying a post that Slack refuses or limits, and a read that the inbox can't answer.
    When nothing can help, it gives up and counts that in `kw_chat_gave_up_total`
    (`TestAThreadGivesUp`). When Slack answers 429, the thread waits as long as `Retry-After` says
    (`TestThreadsShareSlacksWait`).
- **Slack's limits for reading history.** An app made from the [manifest](slack-app-manifest.yaml) for one
  workspace gets 50 or more calls a minute and 999 messages a call. Slack gives an app distributed outside its
  Marketplace 1 call a minute and 15 messages a call. The bridge reads a thread a page at a time and waits as long as
  Slack asks after a refused call, so with such an app a long thread takes many minutes to read. Use the manifest's
  app for one workspace.
- **A code channel.** A Workflow with `conversation.place: channel` shows a run that somebody asked for in a Slack thread in a channel of its own. The bridge opens it from that thread with `agents.conversations.create`, and only from a public channel of this workspace alone, which it checks with `conversations.info`. Both need scopes that the manifests have: `code_channels:manage` and `channels:read`. Slack's refusal doesn't fire `KworkflowSlackAccessRefused`, because the run goes on in the thread. A run keeps the ID of the person who asked for it, so that the questions in its channel can mention them. For a person from another workspace, the ID names that workspace too. A link to a channel shows the channel's name. The thread where somebody asked for such a run says where it shows, points whoever writes there to the channel, and says how the run ended. When the bridge can't open a channel within 5 minutes, or the app lacks a scope, the run shows in the thread, and `kw_chat_gave_up_total{kind="channel"}` counts it. [Slack alerts](operations.md#slack-alerts) says how to find the cause. When somebody archives the channel while the run works, or Slack refuses a post there, that thread says once that the bot can't write in the channel. When the bridge misses the archive, it notices only at the next post that Slack refuses. A run that nobody asked for in a chat, such as one that `/kw start` or an event starts, gets a thread as with `place: thread`. A channel of its own suits `conversation.detail: full`, which posts what the agent writes and the tools it calls, and which a Workflow sets for itself. When Slack made a channel but its answer got lost, and every later try failed or the run ended or stopped before the next one, that channel stays behind with nobody in it, and the run shows in the thread.
- **A whole channel.** No release opens one yet. When a channel has a thread for the whole channel, the server gives
  that thread every event of the channel. The bridge reads and writes there like this:
  - The bot takes every message at the top of the channel, as in a thread that began with a mention. It doesn't answer
    a message that mentions only other people, but reads it with the next message that it answers.
  - When its first event comes, the thread reads the channel once from its oldest message. So it has what people
    wrote before the thread began.
  - For each message that it answers, the agent reads one page of the channel: up to 999 of the newest messages, up
    to the one it answers. Slack's copy of the message that the channel was made for is one of them until newer
    messages fill the page.
  - In a thread inside the channel, the bot takes a reply under its own message and a reply that mentions it. It
    answers in the channel.
  - The bot ignores a reply without a mention under a person's message. It also ignores one under Slack's copy of the
    message that the channel was made for, because Slack names that person as the copy's writer.
  - The bot doesn't take Slack's copy of that message as a message from a person.
  - Posts and private notes go into the channel. Only the answers and notes for a click on a message in a thread
    inside the channel go into that thread.
  - The bot shows no status line in a whole channel.
  - When the bridge was down, the thread finds what was written at the top of the channel. It doesn't find a reply
    that was written in a thread inside the channel then.
- **Reading a thread's first message.** For a reply that doesn't mention the bot, the thread's first
  message is read from Slack, one call for one message. When the call fails, the thread keeps the reply, up to 50 of them, and takes it
  when a later read of the first message works. After a 429, no such call is made for as long as Slack asks. Clicks and
  other threads don't wait for it.
- **Plain text in titles.** The bridge shows a task's title and questions as typed,
  so `**bold**` keeps its asterisks. An approval's `body` is [rendered](#markdown-in-a-reply).
- **Slack's agent view.** The app doesn't use the `agent_view` setting, so it has none of Slack's
  own stop button and agent sessions. The [Stop button](#stop-a-run) is the bridge's. The setting needs the `assistant:write` scope, and
  an app can't go back once it has it. The [status line](#the-status-line) doesn't need it. The
  bridge sets it with
  [`assistant.threads.setStatus`](https://docs.slack.dev/reference/methods/assistant.threads.setStatus),
  which takes the `chat:write` scope the app has. The newer
  [`agents.sessions.setStatus`](https://docs.slack.dev/reference/methods/agents.sessions.setStatus)
  is only for apps with the setting, and can't say what the agent works on.
- **One bridge over Socket Mode.** The chart runs one, and stops the old pod before it starts a new
  one. [Webhook mode](#webhook-mode) runs two or more.
- **Changing a message.** The bridge changes its own messages with
  [`chat.update`](https://docs.slack.dev/reference/methods/chat.update), which needs only the
  `chat:write` scope the app has. Slack allows at least 50 changes a minute for the whole app. The bridge
  makes one for each task that ends, and one for a first message when its text changes. For
  [tool calls](#the-first-message) that is about once a minute for each run whose agent makes some. So 20 busy runs take
  up to 20 changes a minute, and from about 50 on Slack can answer 429. The threads don't share a pace. After a 429, a
  thread changes nothing for as long as Slack asks, and then shows the newest text, so a task that ended can keep its
  buttons for that long (`TestALimitedChangeWaits`). With `conversation.detail: full`, a run whose agents work adds up to
  6 changes a minute for each of up to five agents that work, at most 10 seconds apart, and one new message a minute for each of them.
  - No post or answer waits for that change (`TestAChangeWhileOneIsOnItsWay`). When Slack refuses
    only the blocks, the message changes to [text](#when-slack-refuses-what-a-message-holds). While Slack refuses
    that too, the thread tries again and still gets its posts (`TestWhatHappensMeanwhileMakesOnePost`).
    `kw_slack_calls_total` counts the changes under `chat.update`.
  - A thread that opens late shows what the run did before only in the first message's checklist
    (`TestAThreadThatOpensLate`).
  - After a 429, the thread whose change Slack limited changes no message for as long as Slack asks. It
    still posts, and an agent's reply doesn't wait for the change. Test: `TestALimitedChangeWaits`.
  - When Slack can't change a task's message, such as for a deleted one, the thread posts the
    line as a message of its own, with the task's title (`TestATaskWhoseMessageCannotChange`).
  - Someone can still click a button that their Slack hasn't replaced yet. The first answer counts, and
    a later click gets "I couldn't take your answer" and the inbox's reason, which names who decided
    (`TestALateClickNamesWhoDecided`). Any other click gets the inbox's refusal the same way.
- **Many open tasks.** A run's page in the inbox lists at most 20 of the reader's open
  tasks. While a run has more, the thread can't tell which tasks closed, so a task that
  ended with no click in the thread keeps its buttons until then (`TestATaskThatAReadLeavesOut`).
- **Lost answers from Slack.** The bridge ends a call to Slack or the inbox after 30
  seconds, so one call that hangs doesn't hold up every thread (`TestACallThatIsOver`). It counts a
  post as failed when Slack's answer to it is lost, such as on a timeout, even if Slack stored the
  message. The thread then waits until the post can't show up any more and looks for it before it
  posts again, so a lost answer opens no second thread and doubles no post (`TestALostAnswerToAPost`,
  `TestALostAnswerBeginsOneThread`). A task whose post failed still counts as shown, because
  someone may click it. So when it ends, the thread says how, even if Slack never showed the task
  (`TestATaskNobodySaw`).
- **Mentions.** A mention reaches the run in Slack's form, such as `<@U0456EFGH>`.

Test: `TestWhatPeopleDoInSlackIsNotLost` in `internal/slackbridge` goes from Slack through the bridge and
the server to a thread's workflow, and back through the worker. `TestARestartRepeatsNothing` and
`TestAKilledWorker` in `internal/chat/thread` cover the restart limits above.
