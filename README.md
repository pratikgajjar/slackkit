# slackkit

Three things go wrong in a Slack bot, and tests rarely show them:

- **A post goes out twice.** Slack took it, the answer got lost, your client retried.
- **A message never arrives.** The socket was down, or open and silent.
- **You can't test either**, because real Slack won't fail on demand.

![Terminal demo of slackkit CallOnce showing one post after a lost reply and a safe retry when the server is down](https://raw.githubusercontent.com/pratikgajjar/slackkit/main/assets/demo.gif)

slackkit is three small Go packages for exactly that:

| Package | What it does |
|---|---|
| `api` | `CallOnce` posts at most once and says whether a failed post may have gone out |
| `stream` | Reconnects, notices a silent socket, and finds what you missed with one search |
| `slacktest` | A fake Slack that loses answers, drops sockets and hides messages when you ask |

A fourth, `mrkdwn`, turns Slack text into Block Kit.

```go
fake := slacktest.New(slacktest.Workspace{Team: "example", TeamID: "T1", Self: "UBOT", SelfDM: "DBOT", Token: "xoxb-test"})
defer fake.Close()
c := api.New(api.WithBaseURL(fake.URL()), api.WithSigner(api.Bearer("xoxb-test")))

fake.Lose("chat.postMessage", nil) // Slack takes the post, the answer is lost
_, maybeSent, err := c.CallOnce(ctx, "chat.postMessage", url.Values{"channel": {"C1"}, "text": {"deploy done"}})
// maybeSent is true and err is not api.ErrNotSent: don't retry. The channel has one post, not two.
```

```sh
go get github.com/pratikgajjar/slackkit@latest
```

It works beside [slack-go](https://github.com/slack-go/slack), which has typed methods for the whole API; slackkit has none. `cd compare && go run .` runs both through the same failures.

[Limits and the full comparison](docs/limits.md) · v0, the API may change · MIT
