# slackkit

Go packages for a Slack app that sends each post at most once and
catches up on messages its socket missed, and a fake Slack to test that
with.

## Why this exists

When Slack takes a post but its answer is lost, retrying the call posts
it twice: slack-go's opt-in connection retry made 2 messages of 1 call.
When a Socket Mode socket still answers pings but has stopped delivering,
its client gets 0 of the messages sent. Neither failure shows up in tests
unless a fake Slack can cause it.

We ran both through slack-go/slack v0.36.0 and through slackkit, using
the fake in this repo (`compare/`; run it with `cd compare && go run .`):

- **Answer lost.** slack-go's opt-in connection retry
  (`AllBuiltinRetryHandlers`) retried on the EOF and **posted twice**.
  By default slack-go posts once and returns the transport error; telling
  a lost answer (`EOF`) from a call that never left (`dial … connection
  refused`) is up to you.
  `CallOnce` posted once and reported "maybe sent".
- **Missed messages.** slack-go's `socketmode` never saw a message the
  socket didn't deliver (we waited 10 s), whether it was posted during a
  reconnect or while the open socket was deaf. `stream` plus `CatchUp`
  handed on the first 1.0 s after the disconnect, and the second 1.5 s
  after it was posted (the quiet limit, `WithTimings`' third argument,
  set to 0.5 s for the test; the default is 12 min). The fake doesn't
  model Slack's redelivery of un-acked events, so against real Slack a
  short reconnect may be covered by that redelivery. Catch-up covers
  what it misses: longer outages, and a deaf socket nobody noticed.

## Packages

- **api** calls the Web API.
  - `Call` is for calls that are safe to repeat: it retries network
    errors and waits out `Retry-After` (60 s at most). `Pages` walks
    cursor pages.
  - `CallOnce` sends a write at most once. It tells "maybe sent" apart
    from `ErrNotSent` (safe to retry).
  - It caps response size, and a `Signer` lets one client sign each call
    with a different token.
- **stream** keeps a Socket Mode connection live.
  - It acks envelopes, pings, and reconnects with backoff.
  - It notices a socket that is up but delivers nothing: after a quiet
    spell (12 min by default; see `WithTimings`), it asks a `GapSource`
    (such as `HistoryGaps`) whether the workspace moved, and reconnects
    if it did.
  - `CatchUp` replays what came after a stored cursor, oldest first;
    `HistoryReader` reads it from `conversations.history`. The cursor
    only moves forward, once a message is handled. `compare/main.go`
    wires all of it together.
  - For thread-following bots: `FollowQueue`, `Reactions` (one
    user's reactions, each add handed on once) and `Threads` (a thread
    cache). State goes through a small `KV` interface; `MemKV` is
    included.
- **mrkdwn** lays out messages.
  - Slack mrkdwn text becomes Block Kit: sections within Slack's
    3000-character limit, a pipe table as a `table` block, and a title
    line over two or more `[x] step` lines (no bullets) as a plan block.
    Other Markdown (`**bold**`, `# headings`) is not converted.
  - mrkdwn also becomes `rich_text`, and `<@U…>`/`<#C…>`/`<url|label>`
    entities are parsed and rewritten.
- **slacktest** is a fake Slack: the Web API and Socket Mode over HTTP,
  with one in-memory workspace.
  - Tests post, edit, delete and react as people, then read what your
    code wrote.
  - `Lose`, `Hold`, `Defer`, `ReplyNext`, `ReplyMissed`, `Disconnect` and
    `Advance` drop, stop, delay or refuse single calls, hide a message
    from the socket, or move the clock.
  - It also serves slack-go clients: point `slack.OptionAPIURL` at
    `URL()+"/"`.

## Install

```sh
go get github.com/pratikgajjar/slackkit@latest
```

Requires Go 1.26.0 or later. `stream` over Socket Mode needs an app-level
token with `connections:write`; reading history needs the `history` scope
of each conversation type (`channels:history` and so on).

## Example

This is `example_test.go`; `go test .` checks its output. It needs no
Slack token.

```go
fake := slacktest.New(slacktest.Workspace{Team: "example", TeamID: "T1",
	Self: "UBOT", SelfDM: "DBOT", Token: "xoxb-test"})
defer fake.Close()
c := api.New(api.WithBaseURL(fake.URL()), api.WithSigner(api.Bearer("xoxb-test")))
ctx := context.Background()
post := url.Values{"channel": {"C1"}, "text": {"deploy done"}}

fake.Lose("chat.postMessage", nil) // process the next post, then drop the connection
_, sent, err := c.CallOnce(ctx, "chat.postMessage", post)
fmt.Println("lost answer: maybe sent:", sent, "| safe to retry:", errors.Is(err, api.ErrNotSent))
fmt.Println("posts in the channel:", len(fake.Posts()))

down := api.New(api.WithBaseURL("http://127.0.0.1:1/api"), api.WithSigner(api.Bearer("xoxb-test")))
_, sent, err = down.CallOnce(ctx, "chat.postMessage", post)
fmt.Println("server down: maybe sent:", sent, "| safe to retry:", errors.Is(err, api.ErrNotSent))
```

```
lost answer: maybe sent: true | safe to retry: false
posts in the channel: 1
server down: maybe sent: false | safe to retry: true
```

Against real Slack, drop `WithBaseURL` and sign with your bot token:
`api.New(api.WithSigner(api.Bearer(os.Getenv("SLACK_BOT_TOKEN"))))`.

## Compared with slack-go/slack

slack-go is the standard Go Slack client, with typed methods for the
whole API. slackkit doesn't replace it. Use slackkit beside it for the
failure handling below, or test a slack-go app against `slacktest`. We
tested each row against slack-go v0.36.0:

| | slackkit | slack-go |
|---|---|---|
| Post whose answer was lost | posted once, "maybe sent" | posted once, and the transport error is yours to interpret; its opt-in connection retry posts twice |
| Write that never reached Slack | typed: `ErrNotSent` when no connection was made (DNS, dial, connect timeout, proxy, TLS), safe to retry | the transport error; telling it from a lost answer is up to you |
| 429 with `Retry-After` | waited, posted once | waits only with the opt-in `OptionRetry` or `OptionRetryConfig` |
| Message the socket never delivered | replayed by `CatchUp` on the next connection if the conversation has a cursor and no later message there was handled (see Limits) | not delivered (on the fake, which has no redelivery; real Slack redelivers un-acked events a few times) |
| Socket up but delivering nothing | noticed and caught up | not noticed |
| Fake Slack | Socket Mode, history, fault injection | `slacktest`: no `conversations.history`; its socket frames give `socketmode` `error_bad_message` |
| Typed API methods | no: `Call(method, url.Values)` | yes |

## Limits

- The Web API is untyped: you decode `Response.Body` yourself.
- Your handler can get a message twice: one posted while `CatchUp` runs,
  or redelivered by Slack, may come both from history and from the
  socket. Dedupe by channel and `ts`.
- `CatchUp` reads what is newer than the last message handled. If the
  socket drops one message and then delivers a later one in the same
  conversation, the dropped one is not replayed.
- A conversation with no stored cursor starts at now: what came before
  its first catch-up, such as a new DM's first message, is not replayed.
  Keep cursors in a durable `KV`; `MemKV` forgets them on restart.
- `stream` hands on Events API events and button clicks (`WithClicks`).
  Slash commands, modals and shortcuts are acknowledged and dropped, with
  a warning to `WithLogger`'s logger.
- The deaf-socket check runs only when the whole socket is silent: a
  message or reaction anywhere restarts its timer. It compares Slack's
  time with your clock, so it can also reconnect once for nothing, and a
  clock ahead of Slack's hides a message missed just after the last event
  until one newer than that clock's time arrives.
- Frames are handled one at a time, and pongs are read between them. A
  `Frame` that runs past the pong timeout (15 s) can lose its
  connection: hand slow work to your own goroutine or queue.
- Catch-up covers top-level messages per conversation. Thread replies
  are read through `FollowQueue`/`Threads`, which you drive.
- `HistoryGaps` costs one `conversations.history` call per watched
  conversation on each check. Checks start once the socket has been
  silent for the quiet limit (12 min by default), then repeat on every
  ping (30 s) until something arrives. A nil `GapSource` turns the
  deaf-socket check off.
- `HistoryReader` reads at most 100 pages of 200 messages per
  conversation; a longer backlog is an error, not a partial replay.
  Slack allows some apps distributed outside its Marketplace far less (1
  call a minute, 15 messages each), which slows both down.
- `mrkdwn.Blocks` draws one table (Slack shows one per message) and the
  first plan as blocks; a later table stays text. It doesn't enforce
  Slack's 50-block limit, table cells are plain text, and text over
  3000 characters can be split inside a code fence.
- The fake models one workspace and a subset of methods and events. A
  method it doesn't know is listed by `Unknown()`; `Method` adds one. It
  sends no WebSocket pings, so an idle slack-go `socketmode` client
  reconnects to it every 30 s.
- v0: the API may change before v1.

## License

MIT
