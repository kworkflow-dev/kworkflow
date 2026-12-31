# Read your inbox in a terminal

`kw` shows your open tasks and the runs you may read, and sends messages to runs. It is a client of
[the inbox API](auth.md#the-inbox) and follows the same rules as the inbox page.

It can't answer a task yet. Answer on the inbox page or in the run's Slack thread.

## Install it

You need Go. Releases have no `kw` binaries yet, so Go builds it from the main branch.

```shell
go install github.com/kworkflow-dev/kworkflow/cmd/kw@main
```

## Give it a token

`kw` sends the same token that you would paste into the inbox page: a static token from
`inbox-tokens`, or an ID token for the client in `server.oidc.clientID`. An ID token stops working
when it expires, and `kw` can't renew it.

Whoever has the token can act as you, so an agent that can read it could approve its own work. Don't
run `kw` as a user, or on a machine, where agents run.

1. Save the token in `~/.config/kworkflow/token`.
2. Run `chmod 600 ~/.config/kworkflow/token`. `kw` refuses a file
   whose mode lets other users read it.

`-token-file` names another file. `KWORKFLOW_TOKEN` holds the token itself, and `kw` reads it only
without `-token-file`.

## Start it

```shell
kw -server https://inbox.example.com
```

`KWORKFLOW_SERVER` sets the same address. Use the address of the inbox itself. A login proxy
redirects `kw` to a page that it can't use, and `kw` says so.

`kw` refuses an `http` address that isn't on your machine, because it would send your token
unencrypted. Set `-allow-http` only on a network that you trust, such as inside the cluster, where
the server's Service has no TLS. With that flag, an
HTTP proxy that your environment sets sees the token too.

`kw` asks the inbox for changes 20 seconds after each answer. `-refresh 1m` changes that, and 5
seconds is the least. It needs a terminal of at least 7 lines. It draws only what changed, and nothing on the screen depends on color, so it works on slow
and monochrome displays.

## Keys

| Key | What it does |
|---|---|
| Up and Down, or `k` and `j` | Select a task or a run |
| Tab, Left and Right, or `1` and `2` | Switch between tasks and runs |
| Enter | Open the selected run, or the run of the selected task |
| Esc | Close the run |
| Space and `b`, or Page Down and Page Up | Scroll the lower pane |
| `m` | Write a message to the open run, or to the run of the selected task |
| `r` | Ask the inbox for changes now |
| `q` or Ctrl+C | Quit |

You can also click a tab or a line. Click a selected line to open it.

## Send a message

An agent gets your message when it ends its turn, or when the next agent step starts.
[Messages to a run](runtime.md#messages-to-a-run) says more. When the Workflow
[lists the agents that take messages](stages.md#send-messages-to-one-agent), a message can close an
open approval or wait without a decision. `kw` tells you so before you send it. It checks again when
you press Enter. If something opened while you typed, `kw` sends nothing, names it, and waits for
another Enter. An approval that opens in the moment after that check can still close.

Enter sends the message, Ctrl+U clears it, and Esc discards it. When the inbox doesn't confirm a
message, `kw` keeps the text. Press Enter to send it again. The run gets it once, even if the first
try arrived. That also holds when you write the same text to the same run again before you quit `kw`. If you mean a
second message then, change the text.

## Limits

- The lists have what the inbox returns. When there are more runs than that, `kw` says so.
- Agents write much of what `kw` shows. `kw` removes the control characters from it, and puts `|`
  before the texts that it quotes, so that they can't look like a line of `kw`.
