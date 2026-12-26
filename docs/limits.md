# What slackkit does not do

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
