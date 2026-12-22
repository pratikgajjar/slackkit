package slackkit_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/pratikgajjar/slackkit/api"
	"github.com/pratikgajjar/slackkit/slacktest"
)

// A post whose answer is lost: Slack took it, the connection dropped before
// the reply. CallOnce reports it as maybe sent and does not send it again.
// A write that never left is reported as not sent, which is safe to retry.
func Example() {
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
	// Output:
	// lost answer: maybe sent: true | safe to retry: false
	// posts in the channel: 1
	// server down: maybe sent: false | safe to retry: true
}
