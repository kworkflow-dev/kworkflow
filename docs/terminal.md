# Read your inbox in a terminal

`kw` shows your open tasks and the runs you may read, answers tasks, and sends messages to runs. It
is a client of [the inbox API](auth.md#the-inbox) and follows the same rules as the inbox page.

It can't start or stop a run yet.

## Install it

You need Go. Releases have no `kw` binaries yet, so Go builds it from the main branch.

```shell
go install github.com/kworkflow-dev/kworkflow/cmd/kw@main
```

## Sign in

`kw` signs you in at your OIDC provider with a code, or sends a token that you give it. Either way it
keeps a secret in `~/.config/kworkflow`. Whoever has it can act as you, so an agent that can read it
could approve its own work. Don't run `kw` as a user, or on a machine, where agents run.

### With a code

The provider needs a client for `kw`. [Sign in from a terminal](sign-in.md#sign-in-from-a-terminal)
says how to set it up.

```shell
export KWORKFLOW_OIDC_ISSUER=https://id.example.com
export KWORKFLOW_OIDC_CLIENT_ID=<the client's ID>
```

`-oidc-issuer` and `-oidc-client-id` set the same. When you start `kw`, it shows the address of a page
and a code. Open the page on any device, such as your phone, sign in and enter the code. `kw` then
goes on by itself.

Enter only a code that your own `kw` shows you now. Somebody who gets you to enter theirs is signed in
as you, and stays signed in for as long as the provider renews it. If that happened, remove `kw`'s
access at the provider at once and tell whoever runs kworkflow.
[End somebody's sign-in](sign-in.md#end-somebodys-sign-in) says what they can do.

`kw` saves the sign-in in `~/.config/kworkflow`, in a file `sign-in-…` for each provider and client,
and renews it while you use it. You need a new code when the provider ends the sign-in, for example
because you didn't use `kw` for a long time. If that happens while `kw` runs, it says so and sends
nothing. Sign in with `kw` in another terminal as the same user, and the first one goes on with what
you typed. You can also copy your text, quit and start `kw` again.

`kw` asks the provider for a new ID token each time that it starts, so it can't start while the
provider is down.

To sign out, delete the `sign-in-…` files there and remove `kw`'s access at the provider. An ID token
that `kw` already has works until it expires.

This needs Linux, macOS or another Unix system, and a terminal to run in.

### With a token

Without `-oidc-issuer`, `kw` sends the same token that you would paste into the inbox page: a static
token from `inbox-tokens`, or an ID token for a client in `server.oidc`. An ID token stops working when
it expires, and `kw` can't renew it.

1. Save the token in `~/.config/kworkflow/token`.
2. Run `chmod 600 ~/.config/kworkflow/token`. `kw` refuses a file whose mode lets other users read
   it.

`-token-file` names another file. `KWORKFLOW_TOKEN` holds the token itself, and `kw` reads it only
without `-token-file`. Both go before signing in with a code.

## Start it

```shell
kw -server https://inbox.example.com
```

`KWORKFLOW_SERVER` sets the same address. Use the address of the inbox itself. A login proxy
redirects `kw` to a page that it can't use, and `kw` says so.
[The address for `kw`](sign-in.md#the-address-for-kw) says what to use behind one.

`kw` refuses an `http` address that isn't on your machine, because it would send your token
unencrypted. Set `-allow-http` only on a network that you trust, such as inside the cluster, where
the server's Service has no TLS. With that flag, an HTTP proxy that your environment sets sees the
token too.

`kw` asks the inbox for changes 20 seconds after each answer. `-refresh 1m` changes that, and 5
seconds is the least. It needs a terminal of at least 7 lines. It draws only what changed, and
nothing on the screen depends on color, so it works on slow and monochrome displays.

## Keys

| Key | What it does |
|---|---|
| Up and Down, or `k` and `j` | Select a task or a run |
| Tab, Left and Right, or `1` and `2` | Switch between tasks and runs |
| Enter | Open the selected run, or the run of the selected task |
| Esc | Close the run, or leave the answer or message screen |
| Space and `b`, or Page Down and Page Up | Scroll the lower pane |
| `a` | Approve the selected task, or answer its questions |
| `x` | Reject the selected task |
| `m` | Write a message to the open run, or to the run of the selected task |
| `r` | Ask the inbox for changes now |
| `q` or Ctrl+C | Quit |

You can also click a tab or a line. Click a selected line to open it.

## Answer a task

`a` approves and `x` rejects. Type `yes` to confirm and press Enter. Tab moves to an optional
reason. An approval counts as given by the person that `kw` is signed in as, and nobody can take it back.

`a` works only once every line of the task was on the screen. Until then the last line says how many
pages are left, and Space shows the next one. When the window gets another width before that, you
start at the top, because the lines wrap elsewhere. When the task's text changes, you also read it
again. A rejection doesn't wait for that. `kw` knows only what it wrote to the terminal, not what a
slow display has drawn.

For an agent's questions, `a` shows one question at a time. Pick a choice with its number, or with
Up, Down and Space, and press Enter. A question without choices takes text. `kw` then shows all
answers, and Enter sends them. Esc goes back one question, and from the first one to the list.

An answer goes to the task that was on the screen when you pressed the key, even if the list changed
since. When the task's text changed, `kw` says so and sends nothing. When the inbox refuses the answer, for
example because somebody else decided first, `kw` says why. When the inbox doesn't confirm it, press
Enter to send it again. The same answer counts once.

A task also leaves the list while an agent reads a message about it. That doesn't mean that somebody
answered it. When the task comes back with the same text, you don't have to read it again, even with
another deadline. If you answered it before, it needs a new answer.

## Send a message

An agent gets your message when it ends its turn, or when the next agent step starts.
[Messages to a run](runtime.md#messages-to-a-run) says more. When the Workflow
[lists the agents that take messages](stages.md#send-messages-to-one-agent), a message can close an
open approval or wait without a decision. `kw` tells you so before you send it. It checks again when
you press Enter. If something opened while you typed, `kw` sends nothing, names it, and waits for
another Enter. An approval that opens in the moment after that check can still close.

Enter sends the message, and the screen stays open for the next one. Ctrl+U clears the text, and Esc
leaves the screen and discards it. When the inbox doesn't confirm a message, `kw` keeps the text.
Press Enter to send it again. The run gets it once, even if the first try arrived. That also holds
when you write the same text to the same run again before you quit `kw`. If you mean a second
message then, change the text.

## Limits

- The lists have what the inbox returns. When there are more runs than that, `kw` says so.
- Agents write much of what `kw` shows. `kw` writes a character that a terminal hides or acts on as
  its number, such as `<U+202E>`. It puts `|` before the texts that it quotes, so that they can't
  look like a line of `kw`. In a tool's arguments, `>` starts each line of a text that has several,
  and `…` starts the rest of a line that is too long.
