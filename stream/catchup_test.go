package stream_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/pratikgajjar/slackkit/api"
	"github.com/pratikgajjar/slackkit/slacktest"
	"github.com/pratikgajjar/slackkit/stream"
)

type msg struct {
	TS       string `json:"ts"`
	ThreadTS string `json:"thread_ts,omitempty"`
	Text     string `json:"text,omitempty"`
}

func messages(t *testing.T, resp *api.Response, err error) []msg {
	t.Helper()
	if err != nil || !resp.OK {
		t.Fatalf("call: %v %+v", err, resp)
	}
	var out struct{ Messages []msg }
	if err := json.Unmarshal(resp.Body, &out); err != nil {
		t.Fatal(err)
	}
	return out.Messages
}

func client(s *slacktest.Server) *api.Client {
	return api.New(api.WithBaseURL(s.URL()), api.WithSigner(session{}))
}

// A thread read on a live socket is served from the KV until a socket event
// on it raced the read, the socket drops, or the thread is forgotten.
func TestThreadsServeFromTheKVWhileTheSocketHolds(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	c := client(s)
	parent := s.Post("CGENERAL", "UALICE", "parent")
	s.Reply("CGENERAL", parent, "UALICE", "one")
	th := stream.NewThreads(&memKV{}, stream.ThreadsConfig[msg]{
		Fetch: func(ctx context.Context, conv, ts string) ([]msg, error) {
			resp, err := c.Call(ctx, "conversations.replies", url.Values{"channel": {conv}, "ts": {ts}})
			return messages(t, resp, err), nil
		},
		IDs: func(m msg) (string, string) { return m.TS, m.ThreadTS },
	})
	ctx := context.Background()
	reads := func() int { return len(s.Calls("conversations.replies")) }

	if _, err := th.Thread(ctx, "CGENERAL", parent); err != nil || reads() != 1 {
		t.Fatalf("no socket: %v, %d reads", err, reads())
	}
	if _, ok := th.Cached("CGENERAL", parent); ok {
		t.Fatal("complete with no socket up")
	}
	th.Connected()
	_, _ = th.Thread(ctx, "CGENERAL", parent)
	two := s.Reply("CGENERAL", parent, "UALICE", "two")
	th.Message("CGENERAL", msg{TS: two, ThreadTS: parent, Text: "two"})
	got, err := th.Thread(ctx, "CGENERAL", parent)
	if err != nil || reads() != 2 || len(got) != 3 || got[2].Text != "two" {
		t.Fatalf("after a live reply: %d reads, %+v, %v", reads(), got, err)
	}
	if m, ok := th.Find("CGENERAL", two); !ok || m.Text != "two" {
		t.Fatalf("Find = %+v %v", m, ok)
	}

	r := th.Begin("CGENERAL", parent)
	th.Message("CGENERAL", msg{TS: "9.1", ThreadTS: parent})
	r.Fill(got) // raced by the frame above
	th.Forget("CGENERAL")
	if _, ok := th.Cached("CGENERAL", parent); ok {
		t.Fatal("complete after a raced read and a forget")
	}
}

// A reaction handled live is not handed on again by the catch-up read that
// shows it; one added in the gap is, once, with the same marker; one
// removed in the gap gets a new generation, so its re-add is a new event.
func TestReactionsHandOnEachPresenceOnce(t *testing.T) {
	now := time.UnixMilli(1_000_000)
	r := stream.NewReactions(&memKV{}, func() time.Time { return now })
	var handed []string
	hand := func(name, marker string) error { handed = append(handed, name+marker); return nil }
	read := func() *stream.Read {
		now = now.Add(time.Second)
		rd := &stream.Read{Conv: "CGENERAL", StartMs: now.UnixMilli(), End: "2000.000000", Fireable: map[string]bool{"eyes": true, "pi": true}}
		now = now.Add(time.Second)
		return rd
	}

	rd := read()
	rd.Seeding, rd.Seed = true, rd.End
	if err := r.SetSeed("CGENERAL", rd.Seed); err != nil {
		t.Fatal(err)
	}
	if n, _ := r.Sync(rd, "1500.000000", "", []string{"eyes"}, hand); n != 0 {
		t.Fatal("a seeding read handed on an old reaction")
	}
	live := 0
	if err := r.Live("CGENERAL", "1500.000000", "pi", true, "2001.000000", func(m string) error { live++; return nil }, func() { t.Fatal("stale") }); err != nil || live != 1 {
		t.Fatalf("live = %d, %v", live, err)
	}
	if n, _ := r.Sync(read(), "1500.000000", "", []string{"eyes", "pi"}, hand); n != 0 {
		t.Fatalf("handed on a reaction handled live: %v", handed)
	}
	if n, _ := r.Sync(read(), "1500.000000", "", []string{"eyes"}, hand); n != 0 {
		t.Fatal("a removal was handed on")
	}
	rec, _ := r.Record("CGENERAL", "1500.000000")
	if n, _ := r.Sync(read(), "1500.000000", "", []string{"eyes", "pi"}, hand); n != 1 || handed[0] != "piv"+rec.Gen["pi"] || rec.Gen["pi"] == "" {
		t.Fatalf("re-add in a later gap = %v (gen %q)", handed, rec.Gen["pi"])
	}
	stale := false
	_ = r.Live("CGENERAL", "1500.000000", "pi", true, "1999.000000", func(string) error { t.Fatal("handed a stale frame"); return nil }, func() { stale = true })
	if !stale {
		t.Fatal("a frame older than the last read was not stale")
	}
}

// Slack sends a frame again when its ack was lost: the same event is handed
// on once, and a later add of the same reaction still is.
func TestReactionRedeliveredIsHandedOnce(t *testing.T) {
	r := stream.NewReactions(&memKV{}, nil)
	var handed []string
	stale := 0
	live := func(added bool, at string) {
		t.Helper()
		if err := r.Live("CGENERAL", "100.000000", "eyes", added, at,
			func(m string) error { handed = append(handed, m); return nil }, func() { stale++ }); err != nil {
			t.Fatal(err)
		}
	}
	live(true, "200.000001")
	live(true, "200.000001")
	if len(handed) != 1 || stale != 1 {
		t.Fatalf("handed %v, stale %d; want one of each", handed, stale)
	}
	live(false, "300.000001")
	live(true, "200.000001") // the first add, again, after its removal
	live(true, "400.000001")
	if len(handed) != 3 || stale != 2 || handed[2] == handed[0] {
		t.Fatalf("handed %v, stale %d", handed, stale)
	}
}

// A frame whose handler failed was not handled: sent again, it is handed on.
func TestReactionRetriedAfterAFailedHand(t *testing.T) {
	r := stream.NewReactions(&memKV{}, nil)
	n := 0
	for _, fail := range []error{errors.New("busy"), nil} {
		err := r.Live("CGENERAL", "100.000000", "eyes", true, "200.000001", func(string) error { n++; return fail }, func() { t.Fatal("stale") })
		if !errors.Is(err, fail) {
			t.Fatal(err)
		}
	}
	if n != 2 {
		t.Fatalf("handed %d times, want 2", n)
	}
}
