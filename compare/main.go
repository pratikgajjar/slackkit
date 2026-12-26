// Command compare runs the same Slack failures through slackkit and
// slack-go, against slackkit's fake workspace (slacktest), and prints what
// the workspace ends up with as a markdown table: go run . (from compare/).
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/pratikgajjar/slackkit/api"
	"github.com/pratikgajjar/slackkit/slacktest"
	"github.com/pratikgajjar/slackkit/stream"
	"github.com/slack-go/slack"
	"github.com/slack-go/slack/slackevents"
	sgtest "github.com/slack-go/slack/slacktest"
	"github.com/slack-go/slack/socketmode"
)

var ws = slacktest.Workspace{Team: "example", TeamID: "TEXAMPLE", Self: "UBOT", SelfDM: "DBOT",
	Token: "xoxb-test", AppToken: "xapp-test", Users: map[string]string{"UBOT": "bot"}}

func ours(s *slacktest.Server) *api.Client {
	return api.New(api.WithBaseURL(s.URL()), api.WithSigner(api.Bearer(ws.Token)))
}

func theirs(s *slacktest.Server, opts ...slack.Option) *slack.Client {
	return slack.New(ws.Token, append([]slack.Option{slack.OptionAPIURL(s.URL() + "/")}, opts...)...)
}

func posts(s *slacktest.Server, text string) int {
	n := 0
	for _, m := range s.Posts() {
		if m.Text == text {
			n++
		}
	}
	return n
}

var post = url.Values{"channel": {"CGENERAL"}, "text": {"deploy done"}}

func row(scn, who, result string) { fmt.Printf("| %s | %s | %s |\n", scn, who, result) }

func lostAnswer() {
	const scn = "1. chat.postMessage processed, answer lost"
	ctx := context.Background()
	{
		s := slacktest.New(ws)
		s.Lose("chat.postMessage", nil)
		_, sent, err := ours(s).CallOnce(ctx, "chat.postMessage", post)
		row(scn, "slackkit CallOnce", fmt.Sprintf("sent=%v ErrNotSent=%v; posts=%d", sent, errors.Is(err, api.ErrNotSent), posts(s, "deploy done")))
		s.Close()
	}
	{
		s := slacktest.New(ws)
		s.Lose("chat.postMessage", nil)
		_, _, err := theirs(s).PostMessageContext(ctx, "CGENERAL", slack.MsgOptionText("deploy done", false))
		row(scn, "slack-go default", fmt.Sprintf("err=%q (no sent/not-sent signal); posts=%d", short(err), posts(s, "deploy done")))
		s.Close()
	}
	{
		s := slacktest.New(ws)
		s.Lose("chat.postMessage", nil)
		cfg := slack.DefaultRetryConfig()
		cfg.Handlers = slack.AllBuiltinRetryHandlers(cfg)
		_, _, err := theirs(s, slack.OptionRetryConfig(cfg)).PostMessageContext(ctx, "CGENERAL", slack.MsgOptionText("deploy done", false))
		row(scn, "slack-go OptionRetryConfig(AllBuiltinRetryHandlers)", fmt.Sprintf("err=%v; posts=%d", err, posts(s, "deploy done")))
		s.Close()
	}
}

func refused() {
	const scn = "2. nothing reached Slack (server down)"
	ctx := context.Background()
	s := slacktest.New(ws)
	u := s.URL()
	s.Close()
	c := api.New(api.WithBaseURL(u), api.WithSigner(api.Bearer(ws.Token)))
	_, sent, err := c.CallOnce(ctx, "chat.postMessage", post)
	row(scn, "slackkit CallOnce", fmt.Sprintf("sent=%v ErrNotSent=%v (safe to retry)", sent, errors.Is(err, api.ErrNotSent)))
	_, _, err = slack.New(ws.Token, slack.OptionAPIURL(u+"/")).PostMessageContext(ctx, "CGENERAL", slack.MsgOptionText("deploy done", false))
	row(scn, "slack-go default", fmt.Sprintf("err=%q (a transport error, as in case 1: the caller tells them apart)", short(err)))
}

func rateLimited() {
	const scn = "3. 429 Retry-After: 1"
	ctx := context.Background()
	h := http.Header{"Retry-After": {"1"}}
	body := map[string]any{"ok": false, "error": "ratelimited"}
	{
		s := slacktest.New(ws)
		s.ReplyNext("chat.postMessage", 429, h, body)
		t := time.Now()
		_, _, err := ours(s).CallOnce(ctx, "chat.postMessage", post)
		row(scn, "slackkit CallOnce", fmt.Sprintf("err=%v; posts=%d after %.1fs", err, posts(s, "deploy done"), time.Since(t).Seconds()))
		s.Close()
	}
	{
		s := slacktest.New(ws)
		s.ReplyNext("chat.postMessage", 429, h, body)
		_, _, err := theirs(s).PostMessageContext(ctx, "CGENERAL", slack.MsgOptionText("deploy done", false))
		row(scn, "slack-go default", fmt.Sprintf("err=%q; posts=%d", short(err), posts(s, "deploy done")))
		s.Close()
	}
	{
		s := slacktest.New(ws)
		s.ReplyNext("chat.postMessage", 429, h, body)
		t := time.Now()
		_, _, err := theirs(s, slack.OptionRetry(3)).PostMessageContext(ctx, "CGENERAL", slack.MsgOptionText("deploy done", false))
		row(scn, "slack-go OptionRetry(3)", fmt.Sprintf("err=%v; posts=%d after %.1fs", err, posts(s, "deploy done"), time.Since(t).Seconds()))
		s.Close()
	}
}

// seen collects message texts a client received, by any path.
type seen struct {
	mu sync.Mutex
	m  map[string]int
}

func (s *seen) add(t string) { s.mu.Lock(); s.m[t]++; s.mu.Unlock() }
func (s *seen) has(t string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.m[t] > 0
}
func until(f func() bool, d time.Duration) bool {
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if f() {
			return true
		}
	}
	return f()
}

// handler hands on live messages, and on each connection what a search finds
// that it has not heard.
type handler struct {
	c    *api.Client
	from string
	got  *seen
	conn chan struct{}
}

// search lists what was written since the start. Slack gives search.messages
// to a user's token only.
func (h *handler) search(ctx context.Context, f func(stream.Found)) error {
	return (&stream.Search{From: h.from}).Each(ctx, h.c, f)
}

func (h *handler) Connected(ctx context.Context, _ stream.Conn) (func(), error) {
	err := h.search(ctx, func(m stream.Found) {
		if !h.got.has(m.Text) {
			h.got.add(m.Text)
		}
	})
	select {
	case h.conn <- struct{}{}:
	default:
	}
	return nil, err
}

// Latest tells the stream that messages came which its socket did not bring.
func (h *handler) Latest(ctx context.Context) (map[string]string, error) {
	latest := map[string]string{}
	err := h.search(ctx, func(m stream.Found) { latest[m.Channel] = cmp.Or(latest[m.Channel], m.TS) })
	return latest, err
}

func (h *handler) Frame(_ context.Context, raw []byte) error {
	var ev struct{ Type, Text string }
	_ = json.Unmarshal(raw, &ev)
	if ev.Type == "message" {
		h.got.add(ev.Text)
	}
	return nil
}
func (h *handler) Disconnected(error, time.Duration) {}

func runOurs(s *slacktest.Server, staleAfter time.Duration) (*seen, func()) {
	got := &seen{m: map[string]int{}}
	h := &handler{c: ours(s), from: s.Post("CGENERAL", "UALICE", "heard before"), got: got, conn: make(chan struct{}, 1)}
	dial := stream.DialerFunc(func(ctx context.Context) (stream.Conn, error) {
		u, err := api.New(api.WithBaseURL(s.URL())).OpenSocket(ctx, ws.AppToken)
		if err != nil {
			return stream.Conn{}, err
		}
		return stream.DialSocket(ctx, u)
	})
	st := stream.New(dial, h, stream.WithTimings(100*time.Millisecond, time.Second, staleAfter))
	ctx, cancel := context.WithCancel(context.Background())
	go st.Run(ctx, h)
	<-h.conn
	return got, cancel
}

func runTheirs(s *slacktest.Server) (*seen, func()) {
	got := &seen{m: map[string]int{}}
	sm := socketmode.New(slack.New(ws.Token, slack.OptionAPIURL(s.URL()+"/"), slack.OptionAppLevelToken(ws.AppToken)))
	ctx, cancel := context.WithCancel(context.Background())
	hello := make(chan struct{}, 1)
	go func() {
		for e := range sm.Events {
			if e.Type == socketmode.EventTypeHello {
				select {
				case hello <- struct{}{}:
				default:
				}
			}
			if e.Type != socketmode.EventTypeEventsAPI {
				continue
			}
			if e.Request != nil {
				sm.Ack(*e.Request)
			}
			if ea, ok := e.Data.(slackevents.EventsAPIEvent); ok {
				if m, ok := ea.InnerEvent.Data.(*slackevents.MessageEvent); ok {
					got.add(m.Text)
				}
			}
		}
	}()
	go sm.RunContext(ctx)
	<-hello
	return got, cancel
}

func missed() {
	for _, c := range []struct {
		scn  string
		drop bool
	}{
		{"4. message sent while the socket was down", true},
		{"5. socket stays up but stops delivering", false},
	} {
		for _, who := range []string{"slackkit stream+Search", "slack-go socketmode"} {
			s := slacktest.New(ws)
			var got *seen
			var stop func()
			if who == "slack-go socketmode" {
				got, stop = runTheirs(s)
			} else {
				got, stop = runOurs(s, 500*time.Millisecond)
			}
			s.Advance(time.Second)
			s.Post("CGENERAL", "UALICE", "live")
			live := until(func() bool { return got.has("live") }, 5*time.Second)
			s.Advance(time.Second)
			s.ReplyMissed("CGENERAL", "", "UALICE", "missed")
			if c.drop {
				s.Disconnect()
			}
			t := time.Now()
			ok := until(func() bool { return got.has("missed") }, 10*time.Second)
			res := fmt.Sprintf("live delivered=%v; missed delivered=%v", live, ok)
			if ok {
				res += fmt.Sprintf(" after %.1fs", time.Since(t).Seconds())
			} else {
				res += " (waited 10s)"
			}
			row(c.scn, who, res)
			stop()
			s.Close()
		}
	}
}

// theirFake: what slack-go's own fake offers a Socket Mode app.
func theirFake() {
	const scn = "6. slack-go's own fake (slacktest)"
	s := sgtest.NewTestServer()
	s.Start()
	defer s.Stop()
	c := slack.New("xoxb-test", slack.OptionAPIURL(s.GetAPIURL()), slack.OptionAppLevelToken("xapp-test"))
	_, err := c.GetConversationHistory(&slack.GetConversationHistoryParameters{ChannelID: "C1"})
	row(scn, "conversations.history", fmt.Sprintf("err=%q", short(err)))
	sm := socketmode.New(c)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go sm.RunContext(ctx)
	go func() { time.Sleep(time.Second); s.SendMessageToChannel("C1", "from a person") }()
	types := map[string]int{}
	for {
		select {
		case e := <-sm.Events:
			types[string(e.Type)]++
		case <-ctx.Done():
			row(scn, "socketmode events in 5s", fmt.Sprint(types))
			return
		}
	}
}

func short(err error) string {
	if err == nil {
		return "<nil>"
	}
	s := err.Error()
	s = strings.ReplaceAll(s, "|", "/")
	if i := strings.Index(s, "http://127.0.0.1"); i >= 0 {
		s = s[:i] + "…" + s[strings.IndexAny(s[i:], "\": ")+i:]
	}
	return s
}

func main() {
	fmt.Println("| scenario | client | result |")
	fmt.Println("|---|---|---|")
	lostAnswer()
	refused()
	rateLimited()
	if len(os.Args) < 2 || os.Args[1] != "nosocket" {
		missed()
		theirFake()
	}
}
