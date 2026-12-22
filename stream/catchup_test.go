package stream_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"slices"
	"strconv"
	"strings"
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

// A conversation's first catch-up only sets its cursor; the next replays
// what came after it, oldest first, and a handler error stops there so the
// next catch-up starts at the same message.
func TestCatchUpReplaysAfterTheCursor(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	c := client(s)
	kv := &stream.MemKV{}
	before := s.Post("CGENERAL", "UALICE", "before")
	whole, frac, _ := strings.Cut(before, ".")
	sec, _ := strconv.ParseInt(whole, 10, 64)
	usec, _ := strconv.ParseInt(frac, 10, 64)
	at := time.Unix(sec, usec*1000).Add(time.Millisecond) // just after "before"
	cu := stream.CatchUp[msg]{Cursors: &stream.KVCursors{KV: kv}, Now: func() time.Time { return at },
		History: func(ctx context.Context, conv, oldest string) ([]msg, error) {
			resp, err := c.Call(ctx, "conversations.history", url.Values{"channel": {conv}, "oldest": {oldest}})
			out := messages(t, resp, err)
			slices.Reverse(out) // oldest first
			return out, nil
		}}
	ctx := context.Background()
	hand := func(m msg) error { return cu.Cursors.Advance("CGENERAL", m.TS) }

	if r, err := cu.Conversation(ctx, "CGENERAL", "", false, hand); err != nil || !r.First || r.Read {
		t.Fatalf("first catch-up = %+v, %v", r, err)
	}
	s.Advance(time.Minute)
	a := s.Post("CGENERAL", "UALICE", "one")
	b := s.Post("CGENERAL", "UALICE", "two")
	var got []string
	stop := errors.New("stop")
	r, err := cu.Conversation(ctx, "CGENERAL", b, true, func(m msg) error {
		got = append(got, m.Text)
		if m.Text == "two" {
			return stop
		}
		return hand(m)
	})
	if !errors.Is(err, stop) || strings.Join(got, ",") != "one,two" || cu.Cursors.Get("CGENERAL") != a {
		t.Fatalf("replay = %v %+v %v, cursor %s", got, r, err, cu.Cursors.Get("CGENERAL"))
	}
	got = nil
	r, err = cu.Conversation(ctx, "CGENERAL", b, true, func(m msg) error { got = append(got, m.Text); return hand(m) })
	if err != nil || r.Handed != 1 || strings.Join(got, ",") != "two" {
		t.Fatalf("retry = %v %+v %v", got, r, err)
	}
	n := len(s.Calls("conversations.history"))
	if r, _ := cu.Conversation(ctx, "CGENERAL", b, true, hand); r.Read || len(s.Calls("conversations.history")) != n {
		t.Fatal("read a conversation whose latest is not past its cursor")
	}
}

// A thread read on a live socket is served from the KV until a socket event
// on it raced the read, the socket drops, or the thread is forgotten.
func TestThreadsServeFromTheKVWhileTheSocketHolds(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	c := client(s)
	parent := s.Post("CGENERAL", "UALICE", "parent")
	s.Reply("CGENERAL", parent, "UALICE", "one")
	th := stream.NewThreads(&stream.MemKV{}, stream.ThreadsConfig[msg]{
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
	r := stream.NewReactions(&stream.MemKV{}, func() time.Time { return now })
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

// Drain reads newest activity first, skips threads no longer followed,
// retries a failure once at the back, and a live reply reads its thread
// first and is held when that read already handed it on.
func TestFollowQueueDrainsNewestFirst(t *testing.T) {
	item := func(ts, activity string) *stream.FollowItem[bool] {
		return &stream.FollowItem[bool]{Conv: "CGENERAL", TS: ts, Activity: activity, Value: ts != "4.0"}
	}
	q := stream.NewFollowQueue([]*stream.FollowItem[bool]{item("1.0", "1.5"), item("2.0", "3.0"), item("3.0", "2.0"), item("4.0", "9.0")})
	hold, err := q.BeforeLive(context.Background(), "CGENERAL:3.0", "2.5", func(_ context.Context, it *stream.FollowItem[bool]) (int, error) {
		it.CaughtTo = "2.5"
		return 1, nil
	})
	if !hold || err != nil {
		t.Fatalf("a reply the inline read handed on was not held: %v %v", hold, err)
	}
	var order []string
	failed := false
	st := q.Drain(context.Background(), stream.Drain[bool]{
		Live: func(it *stream.FollowItem[bool]) bool { return it.Value },
		Read: func(_ context.Context, it *stream.FollowItem[bool]) (int, error) {
			order = append(order, it.TS)
			if it.TS == "2.0" && !failed {
				failed = true
				return 0, errors.New("ratelimited")
			}
			return 1, nil
		},
		Pace:   func(*stream.FollowItem[bool]) time.Duration { return 0 },
		Failed: func(*stream.FollowItem[bool], error) time.Duration { return 0 },
		Sleep:  func(context.Context, time.Duration) error { return nil },
	})
	if strings.Join(order, ",") != "2.0,1.0,2.0" || st != (stream.DrainStats{Read: 3, Found: 2, Skipped: 1}) {
		t.Fatalf("order %v, stats %+v", order, st)
	}
}

// A First thread is read before newer ones: something waits on its read.
func TestFollowQueueReadsFirstBeforeNewer(t *testing.T) {
	items := []*stream.FollowItem[bool]{{Conv: "CGENERAL", TS: "1.0", Activity: "1.0", First: true}}
	for _, ts := range []string{"2.0", "3.0", "4.0"} {
		items = append(items, &stream.FollowItem[bool]{Conv: "CGENERAL", TS: ts, Activity: ts})
	}
	var order []string
	stream.NewFollowQueue(items).Drain(context.Background(), stream.Drain[bool]{
		Live: func(*stream.FollowItem[bool]) bool { return true },
		Read: func(_ context.Context, it *stream.FollowItem[bool]) (int, error) {
			order = append(order, it.TS)
			return 0, nil
		},
		Pace:   func(*stream.FollowItem[bool]) time.Duration { return 0 },
		Failed: func(*stream.FollowItem[bool], error) time.Duration { return 0 },
		Sleep:  func(context.Context, time.Duration) error { return nil },
	})
	if strings.Join(order, ",") != "1.0,4.0,3.0,2.0" {
		t.Fatalf("order %v", order)
	}
}

// A First thread whose read fails (a rate limit) is read again next, after
// the failure's pause, not behind every other thread.
func TestFollowQueueRetriesFirstNext(t *testing.T) {
	items := []*stream.FollowItem[bool]{{Conv: "CGENERAL", TS: "1.0", Activity: "1.0", First: true}}
	for _, ts := range []string{"2.0", "3.0"} {
		items = append(items, &stream.FollowItem[bool]{Conv: "CGENERAL", TS: ts, Activity: ts})
	}
	var order []string
	var paused []time.Duration
	failed := false
	stream.NewFollowQueue(items).Drain(context.Background(), stream.Drain[bool]{
		Live: func(*stream.FollowItem[bool]) bool { return true },
		Read: func(_ context.Context, it *stream.FollowItem[bool]) (int, error) {
			order = append(order, it.TS)
			if it.First && !failed {
				failed = true
				return 0, errors.New("ratelimited")
			}
			return 0, nil
		},
		Pace:   func(*stream.FollowItem[bool]) time.Duration { return 0 },
		Failed: func(*stream.FollowItem[bool], error) time.Duration { return 30 * time.Second },
		Sleep:  func(_ context.Context, d time.Duration) error { paused = append(paused, d); return nil },
	})
	if strings.Join(order, ",") != "1.0,1.0,3.0,2.0" {
		t.Fatalf("order %v", order)
	}
	if len(paused) == 0 || paused[0] != 30*time.Second {
		t.Fatalf("no Retry-After pause before the retry: %v", paused)
	}
}

// With an app's token and no workspace counts, HistoryGaps tells the
// catch-up which conversations moved; one it cannot read is left out.
func TestHistoryGapsFeedTheCatchUp(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	c := client(s)
	a := s.Post("CGENERAL", "UALICE", "one")
	s.Unreadable("CCLOSED")
	s.Post("CCLOSED", "UALICE", "hidden")
	latest, err := stream.HistoryGaps(c, func() []string { return []string{"CGENERAL", "CCLOSED", "CEMPTY"} }).Latest(context.Background())
	if err != nil || len(latest) != 1 || latest["CGENERAL"] != a {
		t.Fatalf("latest = %v, %v", latest, err)
	}
}

// Slack sends a frame again when its ack was lost: the same event is handed
// on once, and a later add of the same reaction still is.
func TestReactionRedeliveredIsHandedOnce(t *testing.T) {
	r := stream.NewReactions(&stream.MemKV{}, nil)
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
	r := stream.NewReactions(&stream.MemKV{}, nil)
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

// CatchUp without a Now uses the wall clock.
func TestCatchUpNowDefaults(t *testing.T) {
	cu := stream.CatchUp[msg]{Cursors: &stream.KVCursors{KV: &stream.MemKV{}}}
	r, err := cu.Conversation(context.Background(), "CGENERAL", "", false, nil)
	if err != nil || !r.First || cu.Cursors.Get("CGENERAL") == "" {
		t.Fatalf("first catch-up = %+v, %v", r, err)
	}
}
