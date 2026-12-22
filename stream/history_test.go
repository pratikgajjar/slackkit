package stream_test

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pratikgajjar/slackkit/slacktest"
	"github.com/pratikgajjar/slackkit/stream"
)

// 450 missed messages are three pages, newest first: HistoryReader hands
// them oldest first, so a replay that stops part way has passed only what
// it handled, and the next one starts there.
func TestHistoryReaderOrdersPagesOldestFirst(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	first := s.Post("CGENERAL", "UALICE", "before")
	const missed = 450
	for i := range missed {
		s.ReplyMissed("CGENERAL", "", "UALICE", strconv.Itoa(i))
	}
	cu := stream.CatchUp[msg]{Cursors: &stream.KVCursors{KV: &stream.MemKV{}}, Now: time.Now,
		History: stream.HistoryReader[msg](client(s))}
	if err := cu.Handled("CGENERAL", first, "", ""); err != nil {
		t.Fatal(err)
	}
	next, stopAt := 0, 220
	hand := func(m msg) error {
		if next == stopAt {
			return fmt.Errorf("stopped at %s", m.Text)
		}
		if m.Text != strconv.Itoa(next) {
			t.Fatalf("message %d is %q", next, m.Text)
		}
		next++
		return cu.Handled("CGENERAL", m.TS, m.ThreadTS, "")
	}
	if _, err := cu.Conversation(context.Background(), "CGENERAL", "", false, hand); err == nil {
		t.Fatal("the stop did not end the replay")
	}
	stopAt = -1
	if _, err := cu.Conversation(context.Background(), "CGENERAL", "", false, hand); err != nil || next != missed {
		t.Fatalf("handed %d of %d: %v", next, missed, err)
	}
	if n := len(s.Calls("conversations.history")); n != 3+2 {
		t.Fatalf("%d history calls, want 3 pages then 2", n)
	}
}

// Pages that walk forward from oldest come out in the same order, and a
// page that fails returns no messages at all.
func TestHistoryReaderForwardPagesAndFailure(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	broken := false
	s.Method("conversations.history", func(p url.Values) map[string]any {
		if p.Get("cursor") == "" {
			return map[string]any{"ok": true, "messages": []any{map[string]any{"ts": "2.000000"}, map[string]any{"ts": "1.000000"}},
				"response_metadata": map[string]any{"next_cursor": "more"}}
		}
		if broken {
			return map[string]any{"ok": false, "error": "internal_error"}
		}
		return map[string]any{"ok": true, "messages": []any{map[string]any{"ts": "4.000000"}, map[string]any{"ts": "3.000000"}}}
	})
	read := stream.HistoryReader[msg](client(s))
	got, err := read(context.Background(), "CGENERAL", "0")
	var ts []string
	for _, m := range got {
		ts = append(ts, m.TS)
	}
	if err != nil || strings.Join(ts, " ") != "1.000000 2.000000 3.000000 4.000000" {
		t.Fatalf("read %v, %v", ts, err)
	}
	broken = true
	if got, err := read(context.Background(), "CGENERAL", "0"); err == nil || len(got) != 0 {
		t.Fatalf("a failed page gave %v, %v", got, err)
	}
}

// A gap source that can read nothing says so; one unreadable conversation
// among others is only left out.
func TestHistoryGapsReportsWhenNothingReads(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	at := s.Post("CGENERAL", "UALICE", "hi")
	s.Unreadable("CGONE")
	gaps := func(convs ...string) (map[string]string, error) {
		return stream.HistoryGaps(client(s), func() []string { return convs }).Latest(context.Background())
	}
	if got, err := gaps("CGONE", "CGENERAL"); err != nil || len(got) != 1 || got["CGENERAL"] != at {
		t.Fatalf("gaps = %v, %v", got, err)
	}
	if _, err := gaps("CGONE"); err == nil {
		t.Fatal("nothing read, and no error")
	}
	if got, err := gaps("CEMPTY"); err != nil || len(got) != 0 {
		t.Fatalf("an empty conversation: %v, %v", got, err)
	}
}
