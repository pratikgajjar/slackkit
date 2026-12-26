# What slackkit does not do

- The Web API is untyped: you decode `Response.Body` yourself.
- `Search` lists what was written, not what you missed: remember the
  channel and `ts` of what you handled and skip those. The socket can
  bring one of them later too.
- `Search` needs a user token with `search:read`: Slack refuses
  `search.messages` to a bot token. It finds what that user can see, public
  channels they are not in included.
- Slack's search can show a message late, sometimes after newer ones. Start
  each `Search` some time before the last one; we use an hour, and a day
  every half hour.
- Slack ends a search at 100 pages of 100. `Search` goes on from the day it
  got to; two days running with more than 10,000 messages between them are an
  error, not a short list.
- `Found.Text` is empty for a post an app laid out in blocks. Read the
  message for the whole of it, reactions and edits.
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
- `Search` finds messages, not reactions.
- The deaf-socket check asks your `GapSource` once the socket has been
  silent for the quiet limit (12 min by default), then on every ping (30 s)
  until something arrives. A nil `GapSource` turns it off.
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
| Message the socket never delivered | found by `Search`, with a user token | not delivered (on the fake, which has no redelivery; real Slack redelivers un-acked events a few times) |
| Socket up but delivering nothing | noticed and caught up | not noticed |
| Fake Slack | Socket Mode, history, search, fault injection | `slacktest`: no `conversations.history`; its socket frames give `socketmode` `error_bad_message` |
| Typed API methods | no: `Call(method, url.Values)` | yes |
