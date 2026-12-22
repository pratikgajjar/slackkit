package stream_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/pratikgajjar/slackkit/api"
	"github.com/pratikgajjar/slackkit/slacktest"
	"github.com/pratikgajjar/slackkit/stream"
)

var ws = slacktest.Workspace{Team: "example", TeamID: "TEXAMPLE", Self: "UBOT", SelfDM: "DBOT",
	Token: "xoxb-test", AppToken: "xapp-test", Users: map[string]string{"UBOT": "bot"}}

type session struct{}

func (session) Sign(_ context.Context, _ string, _ url.Values, header http.Header, _ []api.Identity) (api.Identity, error) {
	header.Set("Authorization", "Bearer "+ws.Token)
	return 0, nil
}

func (session) Answered(api.Identity, string, url.Values, string) bool { return false }

// socket dials the workspace's Socket Mode connection.
func socket(s *slacktest.Server) stream.Dialer {
	c := api.New(api.WithBaseURL(s.URL()), api.WithSigner(session{}))
	return stream.DialerFunc(func(ctx context.Context) (stream.Conn, error) {
		u, err := c.OpenSocket(ctx, ws.AppToken)
		if err != nil {
			return stream.Conn{}, err
		}
		return stream.DialSocket(ctx, u)
	})
}

// handler records what the stream does.
type handler struct {
	mu         sync.Mutex
	connects   int
	frames     []string // each frame's type and text
	disconnect []error
	connected  chan struct{}
	framed     chan struct{}
}

func newHandler() *handler {
	return &handler{connected: make(chan struct{}, 10), framed: make(chan struct{}, 100)}
}

func (h *handler) Connected(context.Context, stream.Conn) (func(), error) {
	h.mu.Lock()
	h.connects++
	h.mu.Unlock()
	h.connected <- struct{}{}
	return nil, nil
}

func (h *handler) Frame(_ context.Context, raw []byte) error {
	var ev struct{ Type, Text string }
	_ = json.Unmarshal(raw, &ev)
	h.mu.Lock()
	h.frames = append(h.frames, ev.Type+" "+ev.Text)
	h.mu.Unlock()
	h.framed <- struct{}{}
	return nil
}

func (h *handler) Disconnected(err error, _ time.Duration) {
	h.mu.Lock()
	h.disconnect = append(h.disconnect, err)
	h.mu.Unlock()
}

func wait(t *testing.T, c chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// clock is a test clock: Now moves only by Advance, and the heartbeat
// ticks only when Tick is sent.
type clock struct {
	mu   sync.Mutex
	now  time.Time
	tick chan time.Time
}

func newClock() *clock { return &clock{now: time.Now(), tick: make(chan time.Time)} }

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}
func (c *clock) option() stream.Option {
	return stream.WithClock(c.Now, func(time.Duration) (<-chan time.Time, func()) { return c.tick, func() {} },
		func(ctx context.Context, _ time.Duration) error { return ctx.Err() })
}

func run(t *testing.T, s *stream.Stream, h stream.Handler) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Run(ctx, h) }()
	t.Cleanup(func() { cancel(); <-done })
}

func TestFramesFollowConnected(t *testing.T) {
	fake := slacktest.New(ws)
	defer fake.Close()
	h := newHandler()
	run(t, stream.New(socket(fake), stream.GapFunc(func(context.Context) (map[string]string, error) { return nil, nil }), newClock().option()), h)
	wait(t, h.connected, "a connection")
	fake.Post("CGENERAL", "UPERSON", "hello")
	wait(t, h.framed, "the message")
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.frames) != 1 || h.frames[0] != "message hello" {
		t.Fatalf("frames %q, want the message alone, out of its envelope", h.frames)
	}
}

func TestReconnectsAfterDisconnect(t *testing.T) {
	fake := slacktest.New(ws)
	defer fake.Close()
	h := newHandler()
	run(t, stream.New(socket(fake), stream.GapFunc(func(context.Context) (map[string]string, error) { return nil, nil }), newClock().option()), h)
	wait(t, h.connected, "a connection")
	fake.Disconnect()
	wait(t, h.connected, "a second connection")
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.disconnect) != 1 || h.disconnect[0] == nil {
		t.Fatalf("disconnects %v, want one with its cause", h.disconnect)
	}
}

// A socket quiet past its stale-after time reconnects only when the workspace moved.
func TestQuietSocketReconnectsOnlyOnAGap(t *testing.T) {
	fake := slacktest.New(ws)
	defer fake.Close()
	clk := newClock()
	var mu sync.Mutex
	latest := map[string]string{}
	gaps := stream.GapFunc(func(context.Context) (map[string]string, error) {
		mu.Lock()
		defer mu.Unlock()
		return latest, nil
	})
	h := newHandler()
	run(t, stream.New(socket(fake), gaps, clk.option(), stream.WithTimings(time.Second, time.Second, time.Minute)), h)
	wait(t, h.connected, "a connection")

	clk.Advance(2 * time.Minute)
	clk.tick <- clk.Now() // quiet, but nothing moved: a ping, no reconnect
	clk.tick <- clk.Now() // the heartbeat took the first tick
	select {
	case <-h.connected:
		t.Fatal("reconnected on silence alone")
	case <-time.After(200 * time.Millisecond):
	}

	mu.Lock()
	latest = map[string]string{"CGENERAL": fmt.Sprintf("%d.000100", clk.Now().Unix())}
	mu.Unlock()
	clk.tick <- clk.Now()
	wait(t, h.connected, "a reconnect for the missed message")
}

// A nil GapSource turns the deaf-socket check off: a quiet socket is
// pinged and kept.
func TestQuietSocketWithoutAGapSource(t *testing.T) {
	fake := slacktest.New(ws)
	defer fake.Close()
	clk := newClock()
	h := newHandler()
	run(t, stream.New(socket(fake), nil, clk.option(), stream.WithTimings(time.Second, time.Second, time.Minute)), h)
	wait(t, h.connected, "a connection")
	clk.Advance(2 * time.Minute)
	clk.tick <- clk.Now()
	clk.tick <- clk.Now() // the heartbeat finished the first tick
	fake.Post("CGENERAL", "UPERSON", "still here")
	wait(t, h.framed, "a message on the same socket")
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.connects != 1 {
		t.Fatalf("%d connections, want 1", h.connects)
	}
}

func TestGapsAndMarkLive(t *testing.T) {
	clk := newClock()
	s := stream.New(nil, nil, clk.option())
	since := clk.Now().Add(-time.Hour)
	old := fmt.Sprintf("%d.000001", clk.Now().Add(-10*time.Minute).Unix())
	fresh := fmt.Sprintf("%d.000001", clk.Now().Unix())
	latest := map[string]string{"CMISSED": old, "CFRESH": fresh, "CSEEN": old}
	s.MarkLive("CSEEN", old)
	got := s.Gaps(latest, since)
	if len(got) != 1 || !got["CMISSED"] {
		t.Fatalf("gaps %v, want only CMISSED: CFRESH is inside the grace, CSEEN was delivered", got)
	}
}

// socketMode is a Socket Mode server: it sends frames and records acks.
func socketMode(t *testing.T, frames ...string) (string, chan string) {
	acks := make(chan string, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for _, f := range frames {
			if err := conn.Write(r.Context(), websocket.MessageText, []byte(f)); err != nil {
				return
			}
		}
		for {
			_, raw, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			acks <- string(raw)
		}
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http"), acks
}

func TestSocketModeAcksAndUnwraps(t *testing.T) {
	wsURL, acks := socketMode(t,
		`{"type":"hello","num_connections":1}`,
		`{"type":"events_api","envelope_id":"e1","payload":{"event":{"type":"message","channel":"CGENERAL","ts":"1.000001","text":"inside"}}}`,
		`{"type":"interactive","envelope_id":"e2","payload":{"type":"block_actions","user":{"id":"UPERSON"},"channel":{"id":"CGENERAL"},"message":{"ts":"1.000001"},"actions":[{"action_id":"approve","action_ts":"2.5"}]}}`)
	clicks := make(chan stream.Click, 1)
	h := newHandler()
	dial := stream.DialerFunc(func(ctx context.Context) (stream.Conn, error) { return stream.DialSocket(ctx, wsURL) })
	run(t, stream.New(dial, nil, newClock().option(), stream.WithClicks(func(_ context.Context, c stream.Click) { clicks <- c })), h)
	wait(t, h.framed, "the unwrapped event")
	for _, want := range []string{`{"envelope_id":"e1"}`, `{"envelope_id":"e2"}`} {
		select {
		case got := <-acks:
			if got != want {
				t.Fatalf("ack %s, want %s", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no ack %s", want)
		}
	}
	select {
	case c := <-clicks:
		if c != (stream.Click{User: "UPERSON", Channel: "CGENERAL", TS: "1.000001", Action: "approve", At: "2.5"}) {
			t.Fatalf("click %+v", c)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no click")
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.frames) != 1 || h.frames[0] != "message inside" {
		t.Fatalf("frames %q, want only the event inside its envelope", h.frames)
	}
}

func TestMemKVScanAndCursors(t *testing.T) {
	kv := &stream.MemKV{}
	for _, k := range []string{"thread/C:1:3", "thread/C:1:1", "thread/D:1:1", "meta/x"} {
		_ = kv.Set(k, []byte(`"v"`))
	}
	var keys []string
	kv.Scan("thread/C:", func(k string, _ []byte) bool { keys = append(keys, k); return true })
	if strings.Join(keys, ",") != "thread/C:1:1,thread/C:1:3" {
		t.Fatalf("scan %v", keys)
	}
	_ = kv.DeletePrefix("thread/")
	if _, ok := kv.Get("thread/D:1:1"); ok {
		t.Fatal("DeletePrefix left a key")
	}
	c := &stream.KVCursors{KV: kv}
	if err := c.Advance("C", "2.000001"); err != nil || c.Get("C") != "2.000001" || stream.GetString(kv, "meta/x") != "v" {
		t.Fatalf("cursor %q, meta %q", c.Get("C"), stream.GetString(kv, "meta/x"))
	}
}

// Slack sends some events with an object as their channel (channel_created):
// they reach the handler like any other.
func TestEventWithAChannelObjectIsHandedOn(t *testing.T) {
	fake := slacktest.New(ws)
	defer fake.Close()
	h := newHandler()
	run(t, stream.New(socket(fake), nil, newClock().option()), h)
	wait(t, h.connected, "a connection")
	fake.Frame(map[string]any{"type": "events_api", "envelope_id": "e1", "payload": map[string]any{
		"event": map[string]any{"type": "channel_created", "channel": map[string]any{"id": "CNEW", "name": "new"}}}})
	wait(t, h.framed, "channel_created")
}
