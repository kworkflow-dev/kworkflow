# Review panel

A maintainer asks for a change. The `coder` makes it, `security-reviewer` and `test-reviewer` read
the commit at the same time, and a maintainer approves it. When a reviewer asks for changes or the
maintainer says no, the run goes back to the coder, which continues its conversation.

The coder pushes to the branch `kw/<run id>`, and the reviewers read its latest commit.

The phrase `change <repo> to <task>` has `threadInput: talk`. When a maintainer writes it in a Slack thread where people
talked the change over, `input.talk` holds what they said, and the coder gets it as `slackThread` in its data, apart from the `messages` that are its tasks.

The phrase `build this` has `button: Build this`. Where the bot talks with people in the channel and nobody has started a
run, its newest reply shows that button, and whoever presses it starts the run as they would by writing the phrase. It
reads the thread up to the press, so the coder gets the whole talk as `slackThread`.

`inputs` declares `repo` and `task`, which every run needs, and `talk`, whose default is `{}` for a run that
a call to the inbox starts. A call with `tsk` in place of `task` gets a 400 that names both
([Declared inputs](../../docs/runtime.md#declared-inputs)).

People can write to the run at any time, and `conversation.messagesTo: [implement]` says that only the
coder gets what they write:

| When the message comes | What happens |
|---|---|
| The coder works | It gets the message when its turn ends |
| The reviewers work | They finish without seeing it. Then the coder gets it, before the approval opens |
| The approval is open | The approval closes, and the coder gets the message at once |

A question at the approval needs no second review. Each reviewer says which commit it read, and the first
`next` of `implement` goes straight back to the approval when the coder's last reply names the same one.
Otherwise the reviewers look again, also when the coder answers in prose and names no commit. Messages don't
use up rounds. The approval opens as a new task with the coder's answer in its body.

After five reviews, every round ends at the approval, and its title says when the reviewers still ask for
changes. A maintainer who says no sends the coder to work again. The stages stop at 20 visits each, which
fails the run.

The run goes by the commits that the agents name. In a workflow for a real repository, take the commit from
GitHub's events, such as `workflow_run.head_sha` in a `workflow_run` event, because an agent can name an
old one or none.

[Messages in a run with stages](../../docs/stages.md#send-messages-to-one-agent) has the rules.

## Files

`workflow.yaml` holds the `Workflow`. It needs no `EventSource`, because a maintainer starts it.

## Fill in

- The `maintainers` users.
- The agents. Bring your own `coder`, `security-reviewer` and `test-reviewer`, or change each
  `agentRef`. The coder needs write access to the repository, and the reviewers only read access.
  [GitHub access](../../docs/github-access.md) covers the credentials.

## Try it

```sh
kubectl apply -f workflow.yaml
curl -sS -X POST "$SERVER/v1/runs/kagent/review-panel" \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"input": {"repo": "acme/web", "task": "add a retry"}}'
```

Then send a message with `POST /v1/runs/kagent/<id>/messages`, or reply in the run's Slack thread.
