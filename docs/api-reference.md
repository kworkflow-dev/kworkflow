# API Reference

## Packages
- [kworkflow.dev/v1alpha1](#kworkflowdevv1alpha1)


## kworkflow.dev/v1alpha1

Package v1alpha1 holds the kworkflow CRD types.


### Resource Types
- [EventSource](#eventsource)
- [EventSourceList](#eventsourcelist)
- [Group](#group)
- [GroupList](#grouplist)
- [Person](#person)
- [PersonList](#personlist)
- [Workflow](#workflow)
- [WorkflowList](#workflowlist)
- [WorkflowTrigger](#workflowtrigger)
- [WorkflowTriggerList](#workflowtriggerlist)



#### Account



Account is a person's account in another system.



_Appears in:_
- [PersonSpec](#personspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `system` _[AccountSystem](#accountsystem)_ | System is slack, github or oidc. |  | Enum: [slack github oidc] <br />Required: \{\} <br /> |
| `id` _string_ | ID is the account in that system. For slack it is the team and user as "T0123/U0456".<br />The team is the ID of the person's own workspace, which starts with T or E. The user is<br />their member ID, which starts with U or W.<br />For github it is the numeric user ID, which stays when the person renames their login.<br />For oidc it is the sign-in at an identity provider, as the issuer, # and the ID token's<br />sub claim, such as "https://id.example.com#a1b2c3". Whoever signs in with it is this person. |  | MaxLength: 512 <br />MinLength: 1 <br />Required: \{\} <br /> |


#### AccountSystem

_Underlying type:_ _string_

AccountSystem is a system outside kworkflow in which a person has an account.

_Validation:_
- Enum: [slack github oidc]

_Appears in:_
- [Account](#account)

| Field | Description |
| --- | --- |
| `slack` |  |
| `github` |  |
| `oidc` |  |


#### AgentStep



AgentStep runs one kagent agent task in its own session.



_Appears in:_
- [LeafBody](#leafbody)
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `agentRef` _[LocalRef](#localref)_ | AgentRef names an Agent in the workflow's namespace. Cross-namespace references are not allowed. |  | Required: \{\} <br /> |
| `message` _string_ | Message is the prompt. May contain $\{\{ \}\} expressions. A blank message doesn't<br />compile, and a message that renders blank fails the step. |  | Required: \{\} <br /> |
| `data` _object (keys:string, values:string)_ | Data is sent after the message as a fenced JSON block labelled as content rather<br />than instructions. Put untrusted content here. When the worker sends a kagent token,<br />an agent on a kagent Harness gets it in a second text part. Any other agent gets it<br />in the message's text part. |  | Optional: \{\} <br /> |
| `policy` _string_ | Policy answers the agent's questions and tool approvals. Without one, a pause fails the step. |  | Optional: \{\} <br /> |
| `continueFrom` _string_ | ContinueFrom names an agent stage that runs before this one, whose kagent session<br />this step continues. The agent gets the message as a new turn, with the earlier turns<br />in context. Only a stage's own agent step may set it, and only for a stage with the<br />same agentRef. The step continues the session of the named stage's latest successful<br />visit, and opens a new session when there is none or when it retries. The worker must<br />send as the identity that opened the session. |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Optional: \{\} <br /> |
| `onMissing` _[OnMissing](#onmissing)_ | OnMissing is what the step does when the session ContinueFrom names is gone, or<br />belongs to another identity. fresh, the default, opens a new session, and fail fails<br />the step with ConversationLost. Only a step with continueFrom may set it. |  | Enum: [fresh fail] <br />Optional: \{\} <br /> |
| `askFirst` _[AskFirst](#askfirst)_ | AskFirst asks the agent of an earlier step before a person when this step's agent pauses<br />with a question. Only a step with a policy may set it. A tool approval always goes to a<br />person. |  | Optional: \{\} <br /> |


#### ApprovalStep



ApprovalStep waits for a human decision with no agent involved.



_Appears in:_
- [LeafBody](#leafbody)
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `policy` _string_ |  |  | Required: \{\} <br /> |
| `title` _string_ | Title is shown to the approver. May contain $\{\{ \}\} expressions. |  | Required: \{\} <br /> |
| `body` _string_ | Body is Markdown shown under the title, such as the summary of a plan. May contain<br />$\{\{ \}\} expressions. A chat thread shows the start of a long one, and the inbox all of it. |  | Optional: \{\} <br /> |
| `onReject` _[OnReject](#onreject)_ | OnReject decides whether a rejection fails the run or lets it continue. |  | Enum: [fail continue] <br />Optional: \{\} <br /> |


#### AskFirst



AskFirst names the agent that a question goes to before a person.



_Appears in:_
- [AgentStep](#agentstep)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `step` _string_ | Step names an agent step that can have finished before this one. The question goes to the<br />session of that step's latest successful visit, and the step's result stays as it was. A<br />person gets the question when the step has not succeeded in this run, when its agent<br />fails, asks something itself or gives no answer, and after three questions in one attempt. |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Required: \{\} <br /> |
| `timeout` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Timeout is how long the question waits for that agent before a person gets it, as a Go<br />duration. It ends earlier when half of the time that this step has left has passed.<br />Defaults to 5m. |  | Optional: \{\} <br /> |


#### Branch



Branch is one list of steps in a parallel, run in order.



_Appears in:_
- [ParallelStep](#parallelstep)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `steps` _[LeafStep](#leafstep) array_ |  |  | MinItems: 1 <br />items:XValidation: \{(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) == 1 set exactly one of agent, approval, waitEvent or workflow    <nil>\} <br />Required: \{\} <br /> |


#### ConcurrencyPolicy

_Underlying type:_ _string_

ConcurrencyPolicy says what an event does while a run with the same concurrency key
is running.

_Validation:_
- Enum: [queue skip replace]

_Appears in:_
- [TriggerConcurrency](#triggerconcurrency)

| Field | Description |
| --- | --- |
| `queue` | ConcurrencyQueue starts the event's run when the running one ends. Only the newest<br />waiting event per key is kept.<br /> |
| `skip` | ConcurrencySkip drops the event.<br /> |
| `replace` | ConcurrencyReplace cancels the running run and starts the event's run once it has<br />closed.<br /> |


#### Conversation



Conversation configures a run's thread and the messages people send to the run.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `place` _[ConversationPlace](#conversationplace)_ | Place says where people see the run's work. thread, the default, gives the run a thread when it<br />starts. whenNeeded gives it one when it first waits for a person, or when it fails, and none if it<br />ends well before that. none gives it no thread, so its human tasks show only in the inbox. When<br />someone asks for the run in a chat, whenNeeded uses their thread at once, and none can't go with<br />allowedStarters.requests. channel shows a run that someone asked for in a Slack thread in a channel of<br />its own, which the bridge opens from that thread, and needs allowedStarters.requests. Such a run stays<br />in the thread where it was asked when the bridge can't open the channel within 5 minutes, and a run that<br />nobody asked for in a chat gets a thread as with thread. With none, conversation.agent answers only<br />messages sent through the inbox API. |  | Enum: [thread whenNeeded none channel] <br />Optional: \{\} <br /> |
| `detail` _[ConversationDetail](#conversationdetail)_ | Detail says how much of an agent's work the run's Slack thread shows. short, the default, shows<br />none of it: the first message counts the agent's tool calls and says when the latest was. full<br />also posts what the agent writes between tool calls, and for each tool call its name, whether<br />it failed, and one line of one input (command, file_path, pattern, query, path or url) that is<br />cut to 150 characters. Never a result, reasoning or another input. The same people read the<br />run's thread, so with full they read the commands that an agent runs. kworkflow hides secrets<br />of known shapes, such as tokens, keys, passwords in a URL and Authorization headers, in the<br />words, the tool names and the inputs. It can't hide a secret that looks like any other word,<br />and may not hide one that the agent spreads over two texts, so don't use full with agents<br />whose commands or words can hold one. |  | Enum: [short full] <br />Optional: \{\} <br /> |
| `title` _string_ | Title says what a run is about, such as "issue #12: Fix the login page". The run's Slack<br />thread opens with it. May contain $\{\{ \}\} expressions over input, run and event, evaluated<br />once when the run starts. The engine drops invisible format characters, folds the title to<br />one line and cuts it to 200 characters. Everyone who may read the run sees it. When it<br />fails to evaluate, the run goes on without a title. |  | Optional: \{\} <br /> |
| `about` _string_ | About says in a sentence or two what the run is about, such as a summary of the issue it works<br />on. It is Markdown, and the first message of the run's Slack thread quotes it under the title.<br />May contain $\{\{ \}\} expressions over input, run, event and any step. The engine evaluates it<br />each time that a top-level step it reads has succeeded, and at the start when it reads none. A<br />step that hasn't run yet has the status pending, so check steps.<name>.status before you read<br />the output of a later one. When the text fails to evaluate or comes out empty, the thread shows<br />what it had before, and the run goes on. A text over 500 characters is cut to 350 or fewer.<br />Everyone who may read the run and everyone in its Slack channel sees it. |  | Optional: \{\} <br /> |
| `checklist` _string array_ | Checklist names the top-level steps or stages that the checklist in the run's Slack thread<br />shows, in the order it shows them. Put a stage after the stages that lead to it, because<br />when the run returns to a stage, the ones listed after it are to do again. A step left out<br />has no row, and its questions and failures are still posted. When it is unset, the<br />checklist shows every step, each after the ones that lead to it. |  | MaxItems: 50 <br />MinItems: 1 <br />items:MaxLength: 63 <br />Optional: \{\} <br /> |
| `agent` _[LocalRef](#localref)_ | Agent names an Agent in the Workflow's namespace that answers in the run's Slack thread.<br />Everyone who may send the run a message may talk to it. With each message it gets where the<br />run is: its title, what it is about, what each step does, did and waits for, the steps' reports and the run's<br />result. It also gets what the thread shows, such as the title of each approval, and nothing<br />else of what a step produced.<br />The message still goes to the run. When it ends an approval or a waitEvent, as messagesTo says,<br />the agent there gets the message, and this one doesn't answer it. Name an agent without tools,<br />because it does what the people in the thread ask of it. When it is unset, or doesn't answer<br />within a minute, the thread gets a fixed answer. |  | Optional: \{\} <br /> |
| `result` _[ConversationResult](#conversationresult)_ | Result is what the last message in the run's Slack thread adds to how the run ended. |  | MinProperties: 1 <br />Optional: \{\} <br /> |
| `messagesTo` _string array_ | MessagesTo names the agent stages that take the run's messages, such as the one that writes the<br />change. No other agent gets one. A message goes to the listed stage that started last. While<br />that stage works, its agent gets the message when it finishes its turn. A stage that is one<br />approval or one waitEvent ends at once with the status replied, and the run goes to the listed<br />stage whatever next says. Any other stage ends first, and the run goes to the listed stage<br />before the next stage starts or the run ends. The visits that<br />a message causes on the way back count toward no maxVisits. Once the run's history is half full, messages<br />wait until a listed stage starts again. When it is unset, the next agent step<br />to start gets the messages, and they end nothing. Only a Workflow with stages may set it. |  | MaxItems: 50 <br />MinItems: 1 <br />items:MaxLength: 63 <br />Optional: \{\} <br /> |
| `allowedSenders` _[Senders](#senders)_ | AllowedSenders says who may send a run a message. When it is unset, the run's<br />initiator and the users and groups of every humanPolicy a step uses may. |  | Optional: \{\} <br /> |


#### ConversationDetail

_Underlying type:_ _string_

ConversationDetail is how much of an agent's work a run's thread shows.

_Validation:_
- Enum: [short full]

_Appears in:_
- [Conversation](#conversation)

| Field | Description |
| --- | --- |
| `short` |  |
| `full` |  |


#### ConversationPlace

_Underlying type:_ _string_

ConversationPlace is where people see a run's work.

_Validation:_
- Enum: [thread whenNeeded none channel]

_Appears in:_
- [Conversation](#conversation)

| Field | Description |
| --- | --- |
| `thread` |  |
| `whenNeeded` |  |
| `none` |  |
| `channel` |  |


#### ConversationResult



ConversationResult says what a run leaves for a person. The engine evaluates it once, after the
last step, also when the run failed or was cancelled. A step that never ran has the status pending
there. Everyone who may read the run and everyone in its Slack channel sees it, and Temporal
stores it. A template that fails to evaluate is left out, and the run ends as it would have.

_Validation:_
- MinProperties: 1

_Appears in:_
- [Conversation](#conversation)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `text` _string_ | Text says what there is now and what the person can do next, such as "Pull request 45 is<br />ready to merge." It follows a sentence from kworkflow that says how the run ended. May<br />contain $\{\{ \}\} expressions over input, run and steps. The engine cleans it as it cleans a<br />step's report. |  | Optional: \{\} <br /> |
| `links` _[ResultLink](#resultlink) array_ | Links are buttons that open a page, such as the pull request. |  | MaxItems: 5 <br />MinItems: 1 <br />Optional: \{\} <br /> |
| `quote` _string_ | Quote names a top-level step or a stage whose latest report the message quotes, such as the<br />agent step that wrote the fix. The message leaves the quote out when the thread has shown that<br />report already. |  | MaxLength: 63 <br />MinLength: 1 <br />Optional: \{\} <br /> |


#### Correlation



Correlation routes a source's events to the runs that wait on them.



_Appears in:_
- [EventSourceSpec](#eventsourcespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `keys` _object (keys:string, values:string)_ | Keys maps a key name to a template over event. A list result gives one value per<br />element, and a failed or empty result gives no key. |  | MaxProperties: 64 <br />MinProperties: 1 <br />Required: \{\} <br /> |
| `retention` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Retention is how long an event no run has subscribed to is kept. Default and maximum<br />24h. 0s means the default, as a typed client sends it when the field is unset. A<br />change applies to events that arrive after it. |  | Optional: \{\} <br /> |


#### DirectSource



DirectSource accepts structured CloudEvents authenticated by bearer token: one of the
Secret's keys, or a token the cluster's ServiceAccount issuer signed for an identity
allowed to create eventsources/events on this source.



_Appears in:_
- [EventSourceSpec](#eventsourcespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `secretRef` _[SecretRef](#secretref)_ | SecretRef holds shared bearer tokens. The Secret's kworkflow.dev/event-sources<br />annotation must list this source. Without one, only Kubernetes identities may send. |  | Optional: \{\} <br /> |


#### Document



Document is the text that an agent step makes for people, such as a plan. The run counts a
version each time the text changes, and an approval that discusses the step shows it.



_Appears in:_
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | Name says what the text is, such as "Plan". It is one line of at most 40 characters, and<br />unique in the Workflow. |  | MaxLength: 40 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Required: \{\} <br /> |
| `text` _string_ | Text is a template for the document's text, such as $\{\{ steps.plan.output.data.?plan.orValue('') \}\}.<br />It reads what the step's report reads. The run evaluates it after each visit of the step that<br />succeeds, and counts a new version when the text differs from the last version, even when only an<br />indent or a line break does. Spaces at the ends of lines, extra blank lines and white space<br />around the whole text don't count. An empty text, or one that fails to evaluate, keeps the last<br />version, and the run goes on. The run keeps up to 64 KiB of a text and ends a longer one with a line<br />that says so. Temporal's history holds every version, and expressions read the latest. The text may<br />read its own document as it was before the visit.<br />Read the latest as steps.<name>.document.text and its number as steps.<name>.document.version,<br />which are empty and 0 before the first version. An approval can show the text and Temporal<br />stores it, so leave out secrets. |  | Required: \{\} <br /> |


#### EventSource



EventSource is an ingress for events, shared by any number of triggers.



_Appears in:_
- [EventSourceList](#eventsourcelist)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `EventSource` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[EventSourceSpec](#eventsourcespec)_ |  |  | Optional: \{\} <br /> |
| `status` _[EventSourceStatus](#eventsourcestatus)_ |  |  | Optional: \{\} <br /> |


#### EventSourceList



EventSourceList is a list of EventSources.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `EventSourceList` | | |
| `metadata` _[ListMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#listmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `items` _[EventSource](#eventsource) array_ |  |  |  |


#### EventSourceSpec



EventSourceSpec defines one shared ingress. Exactly one of webhook, direct, nats or kafka is set.



_Appears in:_
- [EventSource](#eventsource)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `webhook` _[WebhookSource](#webhooksource)_ |  |  | Optional: \{\} <br /> |
| `direct` _[DirectSource](#directsource)_ |  |  | Optional: \{\} <br /> |
| `nats` _[NATSSource](#natssource)_ |  |  | Optional: \{\} <br /> |
| `kafka` _[KafkaSource](#kafkasource)_ |  |  | Optional: \{\} <br /> |
| `correlation` _[Correlation](#correlation)_ |  |  | Optional: \{\} <br /> |


#### EventSourceStatus



EventSourceStatus reports whether the server consumes a nats or kafka source.



_Appears in:_
- [EventSource](#eventsource)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) array_ | Conditions holds Ready on a nats or kafka source: True once the server consumes it,<br />False with the reason it could not start. |  | Optional: \{\} <br /> |


#### ForEachStep



ForEachStep runs its steps once per element of a list, read in them as item and index.



_Appears in:_
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `items` _string_ | Items is a template that returns a list of at most 200 elements, evaluated when the step starts. |  | Required: \{\} <br /> |
| `concurrency` _integer_ | Concurrency is how many items run at once. Defaults to 5. |  | Maximum: 50 <br />Minimum: 1 <br />Optional: \{\} <br /> |
| `steps` _[LeafStep](#leafstep) array_ |  |  | MinItems: 1 <br />items:XValidation: \{(has(self.agent) ? 1 : 0) + (has(self.approval) ? 1 : 0) + (has(self.waitEvent) ? 1 : 0) + (has(self.workflow) ? 1 : 0) == 1 set exactly one of agent, approval, waitEvent or workflow    <nil>\} <br />Required: \{\} <br /> |
| `onFailure` _[OnFailure](#onfailure)_ | OnFailure set to fail cancels the other items when one fails, and fails the step when<br />it times out. Set to continue, it lets the others finish, and a timeout ends the step<br />as timed_out with every item in its output. Defaults to fail. |  | Enum: [fail continue] <br />Optional: \{\} <br /> |


#### Group



Group is a group of people. An operator writes one by hand with users, and then the name of the
object is the group's name, which every listed person in good order has. An identity provider
pushes one with scim, and a member has the group <source>:<displayName>. Both count beside the
groups of the record. The name of a pushed Group must be g- and the first 32 hex digits of the SHA-256
of the source, a NUL byte and the externalID. The API server can't hash, so it accepts any g- name
of the right shape, and the server ignores a pushed Group with another name without a sign.



_Appears in:_
- [GroupList](#grouplist)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `Group` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[GroupSpec](#groupspec)_ |  |  | Required: \{\} <br /> |


#### GroupList



GroupList is a list of Groups.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `GroupList` | | |
| `metadata` _[ListMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#listmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `items` _[Group](#group) array_ |  |  |  |


#### GroupSCIM



GroupSCIM is one group of an identity provider.



_Appears in:_
- [GroupSpec](#groupspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `source` _string_ | Source names the identity provider that the group comes from, as the source of a Person's<br />scim block does. Only a Person with the same source counts as a member. It is a short name,<br />not system, kworkflow, machine, oidc or kubeadm, and it can't change. |  | MaxLength: 63 <br />Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` <br />Required: \{\} <br /> |
| `externalID` _string_ | ExternalID is the provider's ID of the group. It can't change. |  | MaxLength: 256 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `displayName` _string_ | DisplayName is the group's name at the provider. A member has the group <source>:<displayName>.<br />Two Groups with one source and displayName stand for nobody. |  | MaxLength: 256 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `members` _[UID](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#uid-types-pkg) array_ | Members are the UIDs of the Persons in the group, at most 10,000. A UID that no Person has,<br />or that a Person with another source has, counts for nobody. |  | MaxItems: 10000 <br />Optional: \{\} <br /> |


#### GroupSpec



GroupSpec is a group of people. It has users, a group that an operator wrote by hand, or
scim, a group that an identity provider pushed.



_Appears in:_
- [Group](#group)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `users` _[PrincipalName](#principalname) array_ | Users are the people in a group that an operator wrote by hand, each the spec.user of a<br />Person, at most 10,000. The group's name is the name of the Group object. Each listed Person in<br />good order has that group (TestAHandMadeGroupGivesItsNameToAListedPerson), and a name that no<br />Person has gets nothing. On the web the group reaches only a person whose Person lists their<br />oidc sign-in. Write an empty list for a group that nobody is in yet. |  | MaxItems: 10000 <br />MaxLength: 1024 <br />MinLength: 1 <br />items:XValidation: \{self == self.trim() a user can't start or end with white space    <nil>\} <br />Optional: \{\} <br /> |
| `scim` _[GroupSCIM](#groupscim)_ | SCIM is what an identity provider pushed about the group. With SCIM on, the server keeps the<br />Groups that have this block and leaves the others alone. |  | Optional: \{\} <br /> |


#### HumanPolicy



HumanPolicy says who may answer a human task and what happens if nobody does.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `users` _string array_ | Users who may respond. |  | Optional: \{\} <br /> |
| `groups` _string array_ | Groups whose members may respond. |  | Optional: \{\} <br /> |
| `separationOfDuties` _[SeparationOfDuties](#separationofduties)_ | SeparationOfDuties set to excludeInitiator stops the run's initiator responding. The<br />inbox matches the initiator by each responder's account in the initiator's system. For<br />GitHub it compares the numeric user IDs, or the logins when one side has no ID. A step<br />whose run has an initiator the inbox can't map fails when its task would open. |  | Enum: [none excludeInitiator] <br />Optional: \{\} <br /> |
| `deadline` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Deadline for a response, as a Go duration. On an agent step it may not exceed the engine's session idle budget. |  | Optional: \{\} <br /> |
| `onDeadline` _[OnDeadline](#ondeadline)_ | OnDeadline says what a missed deadline does. With reject, it denies an agent's tool call and<br />rejects an approval with onReject set to continue. Any other task fails its step. With fail,<br />every task does. |  | Enum: [reject fail] <br />Optional: \{\} <br /> |
| `remind` _[Remind](#remind)_ | Remind starts a notifier agent on an interval while the task is open. |  | Optional: \{\} <br /> |


#### InputType

_Underlying type:_ _string_

InputType is what an input holds. Nothing checks what is inside a list or an object.

_Validation:_
- Enum: [string number boolean list object]

_Appears in:_
- [WorkflowInput](#workflowinput)

| Field | Description |
| --- | --- |
| `string` |  |
| `number` |  |
| `boolean` |  |
| `list` |  |
| `object` |  |


#### KafkaSource



KafkaSource consumes a topic as a consumer group, and commits a message's offset once
the message is settled.



_Appears in:_
- [EventSourceSpec](#eventsourcespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `brokers` _string array_ | Brokers to bootstrap from, as host:port. |  | MinItems: 1 <br />Required: \{\} <br /> |
| `topic` _string_ |  |  | Pattern: `^[A-Za-z0-9._-]+$` <br />Required: \{\} <br /> |
| `group` _string_ | Group names the consumer group. A new group starts at the earliest offset. |  | MinLength: 1 <br />Required: \{\} <br /> |
| `credentialsRef` _[LocalRef](#localref)_ | CredentialsRef names a Secret with keys username and password for SASL. |  | Optional: \{\} <br /> |
| `saslMechanism` _[SASLMechanism](#saslmechanism)_ | SASLMechanism applies with CredentialsRef. Defaults to SCRAM-SHA-512. |  | Enum: [SCRAM-SHA-512 SCRAM-SHA-256 PLAIN] <br />Optional: \{\} <br /> |
| `tls` _boolean_ | TLS connects to the brokers over TLS, verified against the system roots. |  | Optional: \{\} <br /> |
| `maxDeliver` _integer_ | MaxDeliver is how many failed attempts a message gets before it is dead-lettered.<br />A malformed message is dead-lettered at once. When the server can't reach Temporal or<br />Kubernetes, it retries the message for an hour first. Defaults to 5. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `deadLetterTopic` _string_ | DeadLetterTopic receives malformed messages and messages out of attempts, with a<br />kw-error header. Without one, those messages are dropped. |  | Pattern: `^[A-Za-z0-9._-]+$` <br />Optional: \{\} <br /> |


#### LeafBody



LeafBody is a LeafStep without its name. A Stage embeds it, because a stage's name is
its key in stages.



_Appears in:_
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `description` _string_ | Description says what the step does, such as "Write the fix". A run's Slack thread shows<br />it wherever it would show the step's name. It is one line of plain text and can't hold a<br />$\{\{ \}\} expression. A run keeps the descriptions it started with. |  | MaxLength: 80 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Optional: \{\} <br /> |
| `if` _string_ | If is a CEL condition. The step is skipped when it is false. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Timeout bounds the whole step attempt, as a Go duration. |  | Optional: \{\} <br /> |
| `retry` _[RetryPolicy](#retrypolicy)_ |  |  | Optional: \{\} <br /> |
| `agent` _[AgentStep](#agentstep)_ |  |  | Optional: \{\} <br /> |
| `approval` _[ApprovalStep](#approvalstep)_ |  |  | Optional: \{\} <br /> |
| `waitEvent` _[WaitEventStep](#waiteventstep)_ |  |  | Optional: \{\} <br /> |
| `workflow` _[WorkflowStep](#workflowstep)_ |  |  | Optional: \{\} <br /> |


#### LeafStep



LeafStep is a step that holds no other steps, the only kind inside a parallel or forEach.
Exactly one of agent, approval, waitEvent or workflow is set. The rule is on the lists that
hold LeafSteps, because a rule on this type would also apply to Step, which embeds it.



_Appears in:_
- [Branch](#branch)
- [ForEachStep](#foreachstep)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ |  |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Required: \{\} <br /> |
| `description` _string_ | Description says what the step does, such as "Write the fix". A run's Slack thread shows<br />it wherever it would show the step's name. It is one line of plain text and can't hold a<br />$\{\{ \}\} expression. A run keeps the descriptions it started with. |  | MaxLength: 80 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Optional: \{\} <br /> |
| `if` _string_ | If is a CEL condition. The step is skipped when it is false. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Timeout bounds the whole step attempt, as a Go duration. |  | Optional: \{\} <br /> |
| `retry` _[RetryPolicy](#retrypolicy)_ |  |  | Optional: \{\} <br /> |
| `agent` _[AgentStep](#agentstep)_ |  |  | Optional: \{\} <br /> |
| `approval` _[ApprovalStep](#approvalstep)_ |  |  | Optional: \{\} <br /> |
| `waitEvent` _[WaitEventStep](#waiteventstep)_ |  |  | Optional: \{\} <br /> |
| `workflow` _[WorkflowStep](#workflowstep)_ |  |  | Optional: \{\} <br /> |


#### LocalRef



LocalRef names an object in the same namespace.



_Appears in:_
- [AgentStep](#agentstep)
- [Conversation](#conversation)
- [KafkaSource](#kafkasource)
- [NATSSource](#natssource)
- [Remind](#remind)
- [TriggerSource](#triggersource)
- [WaitEventStep](#waiteventstep)
- [WorkflowStep](#workflowstep)
- [WorkflowTriggerSpec](#workflowtriggerspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ |  |  | Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$` <br />Required: \{\} <br /> |


#### NATSSource



NATSSource consumes a JetStream stream through a durable pull consumer with explicit
acks. Core NATS subjects have no acks or redelivery, so a stream is required.



_Appears in:_
- [EventSourceSpec](#eventsourcespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `url` _string_ | URL of the NATS server, such as nats://nats.nats.svc:4222. |  | Pattern: `^(nats\|tls\|wss?)://` <br />Required: \{\} <br /> |
| `stream` _string_ |  |  | Pattern: `^[A-Za-z0-9_-]+$` <br />Required: \{\} <br /> |
| `consumer` _string_ | Consumer names the durable consumer. The server creates it, or updates it to match. |  | Pattern: `^[A-Za-z0-9_-]+$` <br />Required: \{\} <br /> |
| `filterSubject` _string_ | FilterSubject limits the consumer to the stream's messages on matching subjects. |  | Optional: \{\} <br /> |
| `credentialsRef` _[LocalRef](#localref)_ | CredentialsRef names a Secret with key creds holding a .creds file, or keys<br />username and password. |  | Optional: \{\} <br /> |
| `maxDeliver` _integer_ | MaxDeliver is how many failed deliveries a message gets before it is dead-lettered.<br />A malformed message is dead-lettered at once. When the server can't reach Temporal or<br />Kubernetes, it redelivers the message for an hour and at least MaxDeliver times. With<br />a DeadLetterSubject, it dead-letters such a message sooner if its next delivery would<br />come after the message is half the stream's MaxAge old. It reads MaxAge from the<br />stream's info. When the login may not read it, the server dead-letters the message on<br />delivery MaxDeliver. Defaults to 5. |  | Minimum: 1 <br />Optional: \{\} <br /> |
| `deadLetterSubject` _string_ | DeadLetterSubject receives malformed messages and messages out of deliveries, with a<br />Kw-Error header. A stream must capture it. Without one, those messages are dropped. |  | Optional: \{\} <br /> |


#### OnDeadline

_Underlying type:_ _string_

OnDeadline is what a missed deadline does.

_Validation:_
- Enum: [reject fail]

_Appears in:_
- [HumanPolicy](#humanpolicy)

| Field | Description |
| --- | --- |
| `reject` |  |
| `fail` |  |


#### OnFailure

_Underlying type:_ _string_

OnFailure is what a failed branch, item or called run does to the rest of the run.

_Validation:_
- Enum: [fail continue]

_Appears in:_
- [ForEachStep](#foreachstep)
- [ParallelStep](#parallelstep)
- [WorkflowStep](#workflowstep)

| Field | Description |
| --- | --- |
| `fail` |  |
| `continue` |  |


#### OnMissing

_Underlying type:_ _string_

OnMissing is what a continueFrom step does when its session is gone.

_Validation:_
- Enum: [fresh fail]

_Appears in:_
- [AgentStep](#agentstep)

| Field | Description |
| --- | --- |
| `fresh` |  |
| `fail` |  |


#### OnReject

_Underlying type:_ _string_

OnReject is what a rejection does to the run.

_Validation:_
- Enum: [fail continue]

_Appears in:_
- [ApprovalStep](#approvalstep)

| Field | Description |
| --- | --- |
| `fail` |  |
| `continue` |  |


#### OnTimeout

_Underlying type:_ _string_

OnTimeout is what a timed-out wait does to the run.

_Validation:_
- Enum: [fail continue]

_Appears in:_
- [WaitEventStep](#waiteventstep)

| Field | Description |
| --- | --- |
| `fail` |  |
| `continue` |  |


#### ParallelStep



ParallelStep runs its branches at the same time.



_Appears in:_
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `branches` _[Branch](#branch) array_ |  |  | MaxItems: 50 <br />MinItems: 2 <br />Required: \{\} <br /> |
| `onFailure` _[OnFailure](#onfailure)_ | OnFailure set to fail cancels the other branches when one fails, and fails the step<br />when it times out. Set to continue, it lets the others finish, and a timeout ends the<br />step as timed_out with the results so far. Defaults to fail. |  | Enum: [fail continue] <br />Optional: \{\} <br /> |


#### Person



Person is the record of one person: their name, groups and accounts in other systems.
The server reads the Persons in its own namespace.



_Appears in:_
- [PersonList](#personlist)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `Person` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[PersonSpec](#personspec)_ |  |  | Required: \{\} <br /> |
| `status` _[PersonStatus](#personstatus)_ |  |  | Optional: \{\} <br /> |


#### PersonInactive

_Underlying type:_ _string_

PersonInactive says why an identity provider made a person inactive.

_Validation:_
- Enum: [Disabled Removed]

_Appears in:_
- [PersonSCIM](#personscim)

| Field | Description |
| --- | --- |
| `Disabled` | InactiveDisabled means the provider disabled the person.<br /> |
| `Removed` | InactiveRemoved means the provider removed the person.<br /> |


#### PersonList



PersonList is a list of Persons.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `PersonList` | | |
| `metadata` _[ListMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#listmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `items` _[Person](#person) array_ |  |  |  |


#### PersonSCIM



PersonSCIM is what one identity provider said of a person.



_Appears in:_
- [PersonSpec](#personspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `source` _string_ | Source names the provider, as the token that pushes for it does. It is a short name,<br />not system, kworkflow, machine, oidc or kubeadm, and it can't change. |  | MaxLength: 63 <br />Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` <br />Required: \{\} <br /> |
| `externalID` _string_ | ExternalID is the provider's ID of the person. It can't change. |  | MaxLength: 256 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `inactive` _[PersonInactive](#personinactive)_ | Inactive refuses the person where suspended does, and a push can't lift suspended. Without it<br />the provider has the person active. Disabled means the provider disabled them, and Removed<br />that it removed them. |  | Enum: [Disabled Removed] <br />Optional: \{\} <br /> |
| `email` _string_ | Email is the person's address at the provider. |  | MaxLength: 320 <br />Optional: \{\} <br /> |
| `userName` _string_ | UserName is the person's user name at the provider. |  | MaxLength: 256 <br />Optional: \{\} <br /> |
| `displayName` _string_ | DisplayName is the name that the provider shows for the person. |  | MaxLength: 256 <br />Optional: \{\} <br /> |
| `givenName` _string_ | GivenName is the person's given name at the provider. |  | MaxLength: 256 <br />Optional: \{\} <br /> |
| `familyName` _string_ | FamilyName is the person's family name at the provider. |  | MaxLength: 256 <br />Optional: \{\} <br /> |


#### PersonSpec



PersonSpec says who a person is.



_Appears in:_
- [Person](#person)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `user` _[PrincipalName](#principalname)_ | User is the person's name, as Workflows, policies and the audit log use it. It can't<br />change. The server matches it exactly, with no case folding, and it can't start or end<br />with white space. The object's name is this name when it is a valid object name, and u-<br />plus the first 32 hex digits of its SHA-256 otherwise. |  | MaxLength: 1024 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `groups` _[PrincipalName](#principalname) array_ | Groups are the person's groups, at most 32. They count for a person who signs in or acts<br />in Slack from an account in accounts. A sign-in keeps the token's groups too. |  | MaxItems: 32 <br />MaxLength: 1024 <br />MinLength: 1 <br />Optional: \{\} <br /> |
| `accounts` _[Account](#account) array_ | Accounts are the person's accounts in other systems. An account belongs to one person.<br />When two Persons list the same account, it stands for neither and both get the<br />Conflict condition. List one github account. The server refuses a person whose Slack<br />account or sign-in is in a record with two. |  | MaxItems: 16 <br />Optional: \{\} <br /> |
| `suspended` _boolean_ | Suspended refuses the person at every sign-in, with a static token, and for every bridge<br />that acts for them. |  | Optional: \{\} <br /> |
| `scim` _[PersonSCIM](#personscim)_ | SCIM is what an identity provider pushed about the person. A push writes this block and<br />nothing else in the record. A record made by hand has none, and an operator may add the<br />block to such a record, with source and externalID, to hand it to a push. Once there, the<br />block can't be taken out, and source and externalID can't change. Delete the record instead. |  | Optional: \{\} <br /> |


#### PersonStatus



PersonStatus reports what the server found wrong with the record.



_Appears in:_
- [Person](#person)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) array_ | Conditions holds NameMismatch, True when the object's name isn't the one its user gives,<br />and Conflict, True when another Person lists one of its accounts or has its scim source and externalID. |  | Optional: \{\} <br /> |


#### PrincipalName

_Underlying type:_ _string_

PrincipalName is the name of a person or a group, as policies and RBAC use it. The
prefixes system:, kworkflow: and machine: are reserved.

_Validation:_
- MaxLength: 1024
- MinLength: 1

_Appears in:_
- [GroupSpec](#groupspec)
- [PersonSpec](#personspec)



#### Remind



Remind starts a notifier agent every interval while a human task is open. The agent
decides who to tell; who may respond is still only the policy's users and groups.



_Appears in:_
- [HumanPolicy](#humanpolicy)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `every` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Every is the interval between reminders, as a Go duration of at least 1m. |  | Required: \{\} <br /> |
| `agentRef` _[LocalRef](#localref)_ | AgentRef names an Agent in the workflow's namespace. Cross-namespace references are not allowed. |  | Required: \{\} <br /> |


#### ResultLink



ResultLink is a button that opens a page.



_Appears in:_
- [ConversationResult](#conversationresult)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `text` _string_ | Text is what the button says, such as "View the pull request". It is plain text and can't<br />hold a $\{\{ \}\} expression. The button also shows the host that the link goes to. |  | MaxLength: 40 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Required: \{\} <br /> |
| `url` _string_ | URL is the page's address. May contain $\{\{ \}\} expressions over input, run and steps. The<br />button is left out when the URL is empty or over 1,000 characters, is no http or https<br />address, has a user name or a host with other characters than letters, digits, dots and<br />hyphens, or has a space, a * or another character that an address must escape. |  | MinLength: 1 <br />Required: \{\} <br /> |


#### RetryPolicy



RetryPolicy retries a failed agent step in a new session.



_Appears in:_
- [LeafBody](#leafbody)
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `maxAttempts` _integer_ | MaxAttempts is how many attempts the step has in all. The step waits before each new one,<br />about 10 seconds after the first failure and up to 5 minutes after later ones. Defaults to 1. |  | Minimum: 1 <br />Optional: \{\} <br /> |


#### SASLMechanism

_Underlying type:_ _string_

SASLMechanism selects how a Kafka source authenticates with its credentials.

_Validation:_
- Enum: [SCRAM-SHA-512 SCRAM-SHA-256 PLAIN]

_Appears in:_
- [KafkaSource](#kafkasource)

| Field | Description |
| --- | --- |
| `SCRAM-SHA-512` |  |
| `SCRAM-SHA-256` |  |
| `PLAIN` |  |


#### ScheduleOverlap

_Underlying type:_ _string_

ScheduleOverlap says what a tick does while the previous run is still running.

_Validation:_
- Enum: [skip allow]

_Appears in:_
- [ScheduleSource](#schedulesource)

| Field | Description |
| --- | --- |
| `skip` |  |
| `allow` |  |


#### ScheduleSource



ScheduleSource starts a run on a cron schedule, or once at a time, fired by Temporal.
The run's event is {type: schedule.tick, source: <trigger>, data: {cron: <cron>}} or
data: {at: <at>}, fixed when the trigger is reconciled, so input expressions can't read
the fire time; a step reads run.scheduledTime instead. The trigger's filter doesn't
apply to ticks. Two schedule sources on one trigger can't share an at, or a cron and
timeZone.



_Appears in:_
- [TriggerSource](#triggersource)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `cron` _string_ | Cron in the 5-field form: minute, hour, day of month, month, day of week (0-6). |  | Optional: \{\} <br /> |
| `at` _[Time](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#time-v1-meta)_ | At is an RFC 3339 time with an offset. The schedule fires once then. It never fires<br />if it is created after that time or Temporal can't fire it within a minute of it. |  | Optional: \{\} <br /> |
| `overlap` _[ScheduleOverlap](#scheduleoverlap)_ | Overlap set to skip drops a tick while the previous run is running. | skip | Enum: [skip allow] <br />Optional: \{\} <br /> |
| `timeZone` _string_ | TimeZone is an IANA name for cron. Empty means UTC. |  | Optional: \{\} <br /> |


#### SecretRef



SecretRef names a Secret in the source's namespace and the keys to accept, for rotation.



_Appears in:_
- [DirectSource](#directsource)
- [WebhookSource](#webhooksource)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ |  |  | Required: \{\} <br /> |
| `keys` _string array_ |  |  | MinItems: 1 <br />Required: \{\} <br /> |


#### Senders



Senders are the people who may send a run a message. A person may send when any field
names them. The compiler refuses a Senders with no field set.



_Appears in:_
- [Conversation](#conversation)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `starter` _boolean_ | Starter lets the run's initiator send, when a system such as GitHub or Kubernetes<br />verified them. It matches the sender's account in that system exactly, ignoring case<br />only for GitHub. An initiator named only in the event's body never matches. |  | Optional: \{\} <br /> |
| `policies` _string array_ | Policies names humanPolicies whose users and groups may send. |  | Optional: \{\} <br /> |
| `users` _string array_ | Users who may send. |  | Optional: \{\} <br /> |
| `groups` _string array_ | Groups whose members may send. |  | Optional: \{\} <br /> |


#### SeparationOfDuties

_Underlying type:_ _string_

SeparationOfDuties says whether the run's initiator may respond.

_Validation:_
- Enum: [none excludeInitiator]

_Appears in:_
- [HumanPolicy](#humanpolicy)

| Field | Description |
| --- | --- |
| `none` |  |
| `excludeInitiator` |  |


#### ShowEvent



ShowEvent is what the run's chat thread shows of an event. It is evaluated for each event with
the wait's correlation value, soon after the event arrives, also while another step runs. It
reads what the wait's filter reads. The thread says which events the run didn't pass on. No
agent gets a shown event as a message or as a part of the thread. Everyone who can read the
thread or the run sees it.



_Appears in:_
- [WaitEventStep](#waiteventstep)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `filter` _string_ | Filter is a CEL condition over the event. An event that it refuses isn't shown. Leave out<br />your agents' own accounts and other bots here. Unset shows every event. |  | Optional: \{\} <br /> |
| `author` _string_ | Author is a template for who caused the event. At most 40 characters show. It can come<br />out empty, as with $\{\{ '' \}\}, for an event that no person wrote, such as a failed CI run.<br />The thread then names only the site. |  | MinLength: 1 <br />Required: \{\} <br /> |
| `text` _string_ | Text is a template for what they said. With an author it shows as Markdown in a quote, up to<br />about 2,000 characters, or 500 when it joins another comment's post, and fewer for many short lines. Without an author, or when<br />the wait refuses the event, it shows on one line, as plain text, up to 250 characters. An event<br />with an empty text isn't shown. |  | MinLength: 1 <br />Required: \{\} <br /> |
| `link` _string_ | Link is a template for the http or https address where people read all of it. A later event<br />with the same link replaces the one before it in its post, such as an edited comment. So give<br />each comment its own address, and not the pull request's. |  | Optional: \{\} <br /> |
| `group` _string_ | Group is a template for what belongs together, such as the ID of a review. Events with the<br />same group show in one post. An event with an empty group gets a post of its own. |  | Optional: \{\} <br /> |


#### Stage



Stage is one step of a workflow that runs as a graph, and the transitions after it. Its
name is its key in stages. Exactly one of agent, approval, waitEvent, workflow, parallel or
forEach is set.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `description` _string_ | Description says what the step does, such as "Write the fix". A run's Slack thread shows<br />it wherever it would show the step's name. It is one line of plain text and can't hold a<br />$\{\{ \}\} expression. A run keeps the descriptions it started with. |  | MaxLength: 80 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Optional: \{\} <br /> |
| `if` _string_ | If is a CEL condition. The step is skipped when it is false. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Timeout bounds the whole step attempt, as a Go duration. |  | Optional: \{\} <br /> |
| `retry` _[RetryPolicy](#retrypolicy)_ |  |  | Optional: \{\} <br /> |
| `agent` _[AgentStep](#agentstep)_ |  |  | Optional: \{\} <br /> |
| `approval` _[ApprovalStep](#approvalstep)_ |  |  | Optional: \{\} <br /> |
| `waitEvent` _[WaitEventStep](#waiteventstep)_ |  |  | Optional: \{\} <br /> |
| `workflow` _[WorkflowStep](#workflowstep)_ |  |  | Optional: \{\} <br /> |
| `report` _string_ | Report says what came out of the step, such as $\{\{ steps.review.output.data.verdict \}\}. May<br />contain $\{\{ \}\} expressions over input, run and steps, evaluated each time the step ends, except<br />when it was skipped or its failure ends the run. The report can be Markdown. The engine drops<br />invisible format characters, and cuts a report of over 500 characters to its first paragraphs<br />or sentences, 350 characters at most. The run's Slack thread shows<br />it in a message when the step ends, if conversation.checklist has the step. When<br />people send messages while the step's agent works, the thread also shows the report on each of<br />its replies to them alone, unless the reply is blank or changes nothing in the report. Everyone<br />who may read the run and everyone in its Slack channel sees it, and Temporal stores it. When a<br />report fails to evaluate or comes out empty, the run goes on without it. But when the agent<br />answered a person's message, the prose in its reply shows in place of the report. So a<br />typo here can show the agent's words. To prevent that, set conversation.checklist and leave the<br />step out of it. Without a checklist, every step counts as listed. |  | Optional: \{\} <br /> |
| `document` _[Document](#document)_ | Document is the text that the step makes for people. Only an agent step may have one, and a<br />Workflow at most 8. |  | Optional: \{\} <br /> |
| `parallel` _[ParallelStep](#parallelstep)_ |  |  | Optional: \{\} <br /> |
| `forEach` _[ForEachStep](#foreachstep)_ |  |  | Optional: \{\} <br /> |
| `next` _[Transition](#transition) array_ | Next lists the transitions after the stage, tried in order. The last has no when. |  | MaxItems: 50 <br />MinItems: 1 <br />Required: \{\} <br /> |
| `maxVisits` _integer_ | MaxVisits is how many times the stage may run in one run. Defaults to 10. A<br />transition into a stage that has run maxVisits times fails the run. |  | Maximum: 50 <br />Minimum: 1 <br />Optional: \{\} <br /> |


#### StartRequest



StartRequest is a way to ask for a run, and the input that the run gets.



_Appears in:_
- [Starters](#starters)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `text` _string_ | Text is the phrase, such as "fix issue <issue:number>". It starts with a word. Each value<br />in angle brackets becomes a key of the run's input. <name> takes one word, <name:number> a<br />whole number with or without a # before it, or a link that ends in one, and <name:text> the rest of the message, so it<br />goes last. Case doesn't matter. |  | MaxLength: 200 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `input` _object (keys:string, values:string)_ | Input is the rest of the run's input: a fixed text for each key that no value in text sets.<br />It can't hold a $\{\{ \}\} expression. |  | Optional: \{\} <br /> |
| `threadInput` _string_ | ThreadInput names the key of the run's input that gets what the Slack thread said, where the<br />person wrote the phrase. In a channel without a thread, it gets that message alone. The value<br />is an object with a list of messages, each with its author, kind, time and text, oldest first,<br />and the number that the bridge left out when the thread is too long. It holds what people and bots<br />wrote there, up to the click on the card, and the messages of the same channel that they linked,<br />at most 32 KiB in all. A forwarded message can carry text from another channel. The run<br />starts only when the bridge can read the thread. Everyone who can read the run can read it.<br />The key can't be one that text or input sets. |  | MaxLength: 63 <br />Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Optional: \{\} <br /> |
| `button` _string_ | Button is the text of a button that the bot shows under its newest reply in a Slack conversation<br />where nobody has started a run. Whoever presses it asks for this run as if they had written the<br />phrase in that thread, by the same checks, and it takes the same input and threadInput. Only a<br />phrase without values can have one. At most three buttons show under a reply. It has at<br />least one visible character, no line break and at most 75 characters. |  | MaxLength: 75 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Optional: \{\} <br /> |


#### Starters



Starters are the people, agents and Workflows that may start a run. A person may start one
through the inbox when policies, users or groups name them. An agent may start one through
the authoring server's startRun tool only when agents names it. A Workflow may start one with
a workflow step only when workflows names it. The compiler refuses a Starters with no field
set.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `policies` _string array_ | Policies names humanPolicies whose users and groups may start a run. |  | Optional: \{\} <br /> |
| `users` _string array_ | Users who may start a run. |  | Optional: \{\} <br /> |
| `groups` _string array_ | Groups whose members may start a run. |  | Optional: \{\} <br /> |
| `agents` _string array_ | Agents in the Workflow's namespace that may start a run with the authoring server's<br />startRun tool. |  | Optional: \{\} <br /> |
| `workflows` _string array_ | Workflows in this Workflow's namespace that may call it with a workflow step. Naming one<br />trusts everyone who can edit it, start it, answer its tasks, send it messages or send the<br />events it reads, and the same for each Workflow that calls it. Such a call isn't checked<br />against policies, users, groups or agents. |  | items:Pattern: `^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$` <br />Optional: \{\} <br /> |
| `requests` _[StartRequest](#startrequest) array_ | Requests are the phrases by which the people in policies, users and groups ask for a run<br />in Slack, in the channel that shows this Workflow's runs. A message that is one of them<br />and nothing more starts a run at once. A message that begins with one and says more, or that<br />has a question mark, a strikethrough, quotes, parentheses or a link in place of a number, gets a<br />card to confirm. No model reads them. |  | MaxItems: 10 <br />MinItems: 1 <br />Optional: \{\} <br /> |
| `concurrencyKey` _string_ | ConcurrencyKey is a template over input, such as<br />$\{\{ input.repo + '#' + string(input.issue) \}\}. While a run with the same key is running, a<br />person or an agent who asks for another gets that run instead of a new one. A trigger shares the<br />keys only when its concurrency group is this Workflow's name, which is the default for a<br />trigger with that name, and both have the same kworkflow.dev/authored-by label or none. A call<br />from another Workflow has no key. |  | MaxLength: 1024 <br />Optional: \{\} <br /> |


#### Step



Step is one workflow step. Exactly one of agent, approval, waitEvent, workflow, parallel or
forEach is set. Steps inside a parallel or forEach are LeafSteps, so nesting is one level.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ |  |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Required: \{\} <br /> |
| `description` _string_ | Description says what the step does, such as "Write the fix". A run's Slack thread shows<br />it wherever it would show the step's name. It is one line of plain text and can't hold a<br />$\{\{ \}\} expression. A run keeps the descriptions it started with. |  | MaxLength: 80 <br />Pattern: `^\S([^\r\n]*\S)?$` <br />Optional: \{\} <br /> |
| `if` _string_ | If is a CEL condition. The step is skipped when it is false. |  | Optional: \{\} <br /> |
| `timeout` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | Timeout bounds the whole step attempt, as a Go duration. |  | Optional: \{\} <br /> |
| `retry` _[RetryPolicy](#retrypolicy)_ |  |  | Optional: \{\} <br /> |
| `agent` _[AgentStep](#agentstep)_ |  |  | Optional: \{\} <br /> |
| `approval` _[ApprovalStep](#approvalstep)_ |  |  | Optional: \{\} <br /> |
| `waitEvent` _[WaitEventStep](#waiteventstep)_ |  |  | Optional: \{\} <br /> |
| `workflow` _[WorkflowStep](#workflowstep)_ |  |  | Optional: \{\} <br /> |
| `report` _string_ | Report says what came out of the step, such as $\{\{ steps.review.output.data.verdict \}\}. May<br />contain $\{\{ \}\} expressions over input, run and steps, evaluated each time the step ends, except<br />when it was skipped or its failure ends the run. The report can be Markdown. The engine drops<br />invisible format characters, and cuts a report of over 500 characters to its first paragraphs<br />or sentences, 350 characters at most. The run's Slack thread shows<br />it in a message when the step ends, if conversation.checklist has the step. When<br />people send messages while the step's agent works, the thread also shows the report on each of<br />its replies to them alone, unless the reply is blank or changes nothing in the report. Everyone<br />who may read the run and everyone in its Slack channel sees it, and Temporal stores it. When a<br />report fails to evaluate or comes out empty, the run goes on without it. But when the agent<br />answered a person's message, the prose in its reply shows in place of the report. So a<br />typo here can show the agent's words. To prevent that, set conversation.checklist and leave the<br />step out of it. Without a checklist, every step counts as listed. |  | Optional: \{\} <br /> |
| `document` _[Document](#document)_ | Document is the text that the step makes for people. Only an agent step may have one, and a<br />Workflow at most 8. |  | Optional: \{\} <br /> |
| `parallel` _[ParallelStep](#parallelstep)_ |  |  | Optional: \{\} <br /> |
| `forEach` _[ForEachStep](#foreachstep)_ |  |  | Optional: \{\} <br /> |


#### Transition



Transition is one way out of a stage.



_Appears in:_
- [Stage](#stage)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `when` _string_ | When is a CEL condition. The first transition whose condition is true is taken. The<br />last transition leaves it out, and only the last. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `to` _string_ | To names the next stage, or is end to end the run. |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Required: \{\} <br /> |


#### TriggerConcurrency



TriggerConcurrency keeps runs about the same thing from overlapping. Events whose keys
are equal, in one namespace and group, share one lane that runs them one at a time.



_Appears in:_
- [WorkflowTriggerSpec](#workflowtriggerspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `key` _string_ | Key is a template over event, such as<br />$\{\{ event.data.repository.full_name + '#' + string(event.data.number) \}\}. An event<br />whose key fails to evaluate or is empty starts no run. |  | MaxLength: 1024 <br />MinLength: 1 <br />Required: \{\} <br /> |
| `group` _string_ | Group names the key space. Triggers in one namespace that name the same group<br />share keys, so their runs take turns. Empty means a group derived from the<br />trigger's name: the name itself when it is a DNS label, and otherwise the name's<br />label characters cut short plus a hash of the name. A trigger with the<br />kworkflow.dev/authored-by label shares keys only with objects of the same author. |  | MaxLength: 63 <br />Pattern: `^$\|^[a-z0-9]([-a-z0-9]*[a-z0-9])?$` <br />Optional: \{\} <br /> |
| `policy` _[ConcurrencyPolicy](#concurrencypolicy)_ | Policy is what an event does while a run with its key is running: queue, skip or<br />replace. | queue | Enum: [queue skip replace] <br />Optional: \{\} <br /> |


#### TriggerSource



TriggerSource names an EventSource or a schedule. Exactly one is set.



_Appears in:_
- [WorkflowTriggerSpec](#workflowtriggerspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `eventSourceRef` _[LocalRef](#localref)_ |  |  | Optional: \{\} <br /> |
| `schedule` _[ScheduleSource](#schedulesource)_ |  |  | Optional: \{\} <br /> |


#### WaitCorrelation



WaitCorrelation names the mailbox a wait listens on.



_Appears in:_
- [WaitEventStep](#waiteventstep)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `key` _string_ | Key is a key name from the source's correlation.keys. |  | Required: \{\} <br /> |
| `value` _string_ | Value is a template over input, run and earlier steps. It cannot read event. |  | Required: \{\} <br /> |


#### WaitEventStep



WaitEventStep pauses the run until a correlated event arrives. Its output has every matching
event that arrived by then as events, and the first as event. In a stage, an event that comes
between two visits is there at the next.



_Appears in:_
- [LeafBody](#leafbody)
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `sourceRef` _[LocalRef](#localref)_ | SourceRef names an EventSource in the workflow's namespace. |  | Required: \{\} <br /> |
| `correlation` _[WaitCorrelation](#waitcorrelation)_ |  |  | Required: \{\} <br /> |
| `filter` _string_ | Filter is a CEL condition over each incoming event, read as event. |  | Optional: \{\} <br /> |
| `collectFor` _[Duration](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#duration-v1-meta)_ | CollectFor is how long the wait goes on after its first matching event, to return what comes<br />close behind it too, such as the comments of one review. At most 10m, and never past the<br />step's timeout. A message that ends the wait ends it at once. Defaults to 0s. |  | Optional: \{\} <br /> |
| `asks` _string_ | Asks says what a person can do while the run waits, such as Review pull request<br />#$\{\{ steps.opened.output.event.data.pull_request.number \}\}, or merge it. The run's chat thread<br />then says "Your turn: " and this text, and shows it in the checklist instead of the<br />description. It is a template that reads what correlation.value reads, and arrived, as now<br />does. It shows on one line, as plain text, up to 120 characters. When it is empty<br />or fails to evaluate, the thread shows the description and the run goes on. Everyone who can<br />read the thread or the run sees it. Only a top-level step or a stage can have it. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `now` _string_ | Now says what the run waits for at the moment, such as Waiting for a green CI. While it has a<br />text, the run's chat thread shows it instead of the description and of asks. Give it an empty<br />text once people can act. It is a template like asks. Both can read arrived, a list of every<br />event that has come for the wait's key value, oldest first, also those that the filter refused<br />and those that an earlier visit returned. The run evaluates a text that reads arrived when the<br />wait begins and again when events come. It shows on one line, as plain text, up to 120<br />characters. While it fails to evaluate, the thread shows the description and not asks, and<br />the run goes on. Only a top-level step or a stage can have it. |  | MinLength: 1 <br />Optional: \{\} <br /> |
| `onTimeout` _[OnTimeout](#ontimeout)_ | OnTimeout decides whether a timeout fails the step or lets the run continue. |  | Enum: [fail continue] <br />Optional: \{\} <br /> |
| `show` _[ShowEvent](#showevent)_ | Show has the run's chat thread show events, also those that the filter refuses. |  | Optional: \{\} <br /> |


#### WebhookProfile

_Underlying type:_ _string_

WebhookProfile selects a sender's conventions: how a delivery is authenticated, and how
it becomes an event. github deliveries carry an HMAC-SHA256 signature of the body.
genericHMAC deliveries are signed as Standard Webhooks specifies, over the delivery ID,
a timestamp and the body. alertmanager deliveries carry a bearer token, checked as a
direct source's is.

_Validation:_
- Enum: [github genericHMAC alertmanager]

_Appears in:_
- [WebhookSource](#webhooksource)

| Field | Description |
| --- | --- |
| `github` |  |
| `genericHMAC` |  |
| `alertmanager` |  |


#### WebhookSource



WebhookSource receives HTTP deliveries in a sender's own format.



_Appears in:_
- [EventSourceSpec](#eventsourcespec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `profile` _[WebhookProfile](#webhookprofile)_ |  |  | Enum: [github genericHMAC alertmanager] <br />Required: \{\} <br /> |
| `secretRef` _[SecretRef](#secretref)_ | SecretRef holds the signing keys, or for alertmanager the shared bearer tokens. The<br />Secret's kworkflow.dev/event-sources annotation must list this source. Without one,<br />an alertmanager source takes only Kubernetes identities. |  | Optional: \{\} <br /> |
| `maxBodyBytes` _integer_ | MaxBodyBytes defaults to 1 MiB. It is at most 25 MiB, as GitHub sends no payload over<br />25 MB. An event whose durable start is over 2 MiB needs external storage. |  | Maximum: 2.62144e+07 <br />Optional: \{\} <br /> |


#### Workflow



Workflow is a declarative multi-step workflow across agents and humans.



_Appears in:_
- [WorkflowList](#workflowlist)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `Workflow` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[WorkflowSpec](#workflowspec)_ |  |  | Optional: \{\} <br /> |
| `status` _[WorkflowStatus](#workflowstatus)_ |  |  | Optional: \{\} <br /> |


#### WorkflowInput



WorkflowInput is a value that a run takes.



_Appears in:_
- [WorkflowSpec](#workflowspec)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `name` _string_ | Name is how expressions read the value, as input.<name>. |  | MaxLength: 63 <br />Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Required: \{\} <br /> |
| `type` _[InputType](#inputtype)_ | Type defaults to string. A value of another type is refused and never converted. |  | Enum: [string number boolean list object] <br />Optional: \{\} <br /> |
| `default` _[JSON](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#json-v1-apiextensions-k8s-io)_ | Default is the value for a run that gets none or null. It has to be of the input's type. An input<br />without a default is required. |  | Optional: \{\} <br /> |
| `description` _string_ | Description says what the input is for, for the people and agents that start runs. |  | MaxLength: 500 <br />Optional: \{\} <br /> |


#### WorkflowList



WorkflowList is a list of Workflows.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `WorkflowList` | | |
| `metadata` _[ListMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#listmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `items` _[Workflow](#workflow) array_ |  |  |  |


#### WorkflowSpec



WorkflowSpec defines a workflow. It sets steps, which run in order, or stages, which run
as a graph from start.



_Appears in:_
- [Workflow](#workflow)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `inputs` _[WorkflowInput](#workflowinput) array_ | Inputs are the values that a run takes, which expressions read as input.<name>. When it is set, a<br />run starts only with these, each of its type, and the compiler refuses an input.<name> that<br />isn't here. When it is unset, a run takes any input and nothing checks it. |  | MaxItems: 50 <br />MinItems: 1 <br />Optional: \{\} <br /> |
| `humanPolicies` _object (keys:string, values:[HumanPolicy](#humanpolicy))_ | HumanPolicies names the policies that approval and agent steps refer to. |  | Optional: \{\} <br /> |
| `steps` _[Step](#step) array_ |  |  | MinItems: 1 <br />Optional: \{\} <br /> |
| `start` _string_ | Start names the first stage. |  | Pattern: `^[a-zA-Z][a-zA-Z0-9_]*$` <br />Optional: \{\} <br /> |
| `stages` _object (keys:string, values:[Stage](#stage))_ | Stages are the workflow's steps as a graph, keyed by name. A run starts at start and<br />runs one stage at a time, then follows the stage's next. |  | MaxProperties: 200 <br />MinProperties: 1 <br />Optional: \{\} <br /> |
| `output` _object (keys:string, values:string)_ | Output maps result names to expressions. |  | Optional: \{\} <br /> |
| `conversation` _[Conversation](#conversation)_ | Conversation says what a run is about and who may send it messages. The agent of a running<br />agent step receives them in the data of another turn when it finishes its own. Otherwise<br />the next agent step to start receives them in its data. |  | Optional: \{\} <br /> |
| `allowedStarters` _[Starters](#starters)_ | AllowedStarters says who may start a run. People start one through the inbox, with<br />POST /v1/runs/\{namespace\}/\{workflow\}, and agents through the authoring server's<br />startRun tool. Another Workflow starts one with a workflow step. When it is unset, nobody<br />may. Such a run has no event, so with this set, expressions may read event only in a<br />waitEvent's filter. |  | Optional: \{\} <br /> |


#### WorkflowStatus



WorkflowStatus reports compilation results.



_Appears in:_
- [Workflow](#workflow)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `latestRevision` _string_ | LatestRevision is the digest of the compiled definition. Runs carry their own copy. |  | Optional: \{\} <br /> |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) array_ |  |  | Optional: \{\} <br /> |


#### WorkflowStep



WorkflowStep starts a run of another Workflow and waits for it to end. The run has its own
ID, history, tasks and messages, and it keeps the calling run's initiator. The step's
timeout bounds it. The step takes no retry, because a second run would repeat what the
first one did.



_Appears in:_
- [LeafBody](#leafbody)
- [LeafStep](#leafstep)
- [Stage](#stage)
- [Step](#step)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `workflowRef` _[LocalRef](#localref)_ | WorkflowRef names a Workflow in this Workflow's namespace. Its allowedStarters.workflows<br />must list this Workflow, and an agent may have written neither. The run reads it when the<br />run starts, so an edit reaches the calls that start after it. |  | Required: \{\} <br /> |
| `input` _object (keys:string, values:string)_ | Input maps names to templates. The run reads them as input. |  | Optional: \{\} <br /> |
| `onFailure` _[OnFailure](#onfailure)_ | OnFailure set to fail fails the step when the run fails, times out, is cancelled or is<br />refused. Set to continue, the step ends as failed or timed_out, with the reason in<br />output.failure.type, and the calling run goes on. Defaults to fail. |  | Enum: [fail continue] <br />Optional: \{\} <br /> |


#### WorkflowTrigger



WorkflowTrigger starts a workflow when matching events arrive.



_Appears in:_
- [WorkflowTriggerList](#workflowtriggerlist)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `WorkflowTrigger` | | |
| `metadata` _[ObjectMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#objectmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  | Optional: \{\} <br /> |
| `spec` _[WorkflowTriggerSpec](#workflowtriggerspec)_ |  |  | Optional: \{\} <br /> |
| `status` _[WorkflowTriggerStatus](#workflowtriggerstatus)_ |  |  | Optional: \{\} <br /> |


#### WorkflowTriggerList



WorkflowTriggerList is a list of WorkflowTriggers.





| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `apiVersion` _string_ | `kworkflow.dev/v1alpha1` | | |
| `kind` _string_ | `WorkflowTriggerList` | | |
| `metadata` _[ListMeta](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#listmeta-v1-meta)_ | Refer to Kubernetes API documentation for fields of `metadata`. |  |  |
| `items` _[WorkflowTrigger](#workflowtrigger) array_ |  |  |  |


#### WorkflowTriggerSpec



WorkflowTriggerSpec connects sources to a workflow.



_Appears in:_
- [WorkflowTrigger](#workflowtrigger)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `workflowRef` _[LocalRef](#localref)_ |  |  | Required: \{\} <br /> |
| `sources` _[TriggerSource](#triggersource) array_ |  |  | MaxItems: 50 <br />MinItems: 1 <br />Required: \{\} <br /> |
| `filter` _string_ | Filter is a CEL condition over event. |  | Optional: \{\} <br /> |
| `input` _object (keys:string, values:string)_ | Input maps workflow input names to expressions over event. |  | Optional: \{\} <br /> |
| `concurrency` _[TriggerConcurrency](#triggerconcurrency)_ | Concurrency keeps the runs of events that share a key from overlapping. Without it,<br />every event starts its own run. |  | Optional: \{\} <br /> |
| `suspend` _boolean_ | Suspend stops the trigger starting runs. |  | Optional: \{\} <br /> |


#### WorkflowTriggerStatus



WorkflowTriggerStatus reports compilation results and the Temporal Schedules held.



_Appears in:_
- [WorkflowTrigger](#workflowtrigger)

| Field | Description | Default | Validation |
| --- | --- | --- | --- |
| `conditions` _[Condition](https://kubernetes.io/docs/reference/generated/kubernetes-api/v1.37/#condition-v1-meta) array_ |  |  | Optional: \{\} <br /> |
| `schedules` _string array_ | Schedules lists the IDs of the Temporal Schedules the controller holds for this<br />trigger, so it can pause and delete exactly those. |  | Optional: \{\} <br /> |


