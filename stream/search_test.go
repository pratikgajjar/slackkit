package stream_test

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/pratikgajjar/slackkit/slacktest"
	"github.com/pratikgajjar/slackkit/stream"
)

func texts(found []stream.Found) (out []string) {
	for _, m := range found {
		out = append(out, m.Text)
	}
	return out
}

// One search lists what no socket brought, wherever it was written, and what
// was written up to From is not in it.
func TestSearchListsWhatTheSocketMissed(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	parent := s.Post("CGENERAL", "UALICE", "heard")
	s.Advance(time.Second)
	reply := s.ReplyMissed("CGENERAL", parent, "UALICE", "a reply")
	s.ReplyMissed("DALICE", "", "UALICE", "a dm")
	var got []stream.Found
	search := stream.Search{From: parent}
	if err := search.Each(context.Background(), client(s), func(m stream.Found) { got = append(got, m) }); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(texts(got), []string{"a dm", "a reply"}) || got[1] != (stream.Found{Channel: "CGENERAL", TS: reply, Thread: parent, User: "UALICE", Text: "a reply"}) {
		t.Fatalf("found %+v", got)
	}
	if search.Newest != got[0].TS {
		t.Fatalf("Newest %s, want %s", search.Newest, got[0].TS)
	}
}

// A search that fails goes on where it stood: no page is read twice.
func TestSearchGoesOnAfterAnError(t *testing.T) {
	s := slacktest.New(ws)
	defer s.Close()
	from := s.Post("CGENERAL", "UALICE", "heard")
	for i := range 250 {
		s.ReplyMissed("CGENERAL", "", "UALICE", fmt.Sprint(i))
	}
	pages, asked := []string{}, 0
	s.Method("search.messages", func(p url.Values) map[string]any {
		pages, asked = append(pages, p.Get("page")), asked+1
		if asked == 2 {
			return map[string]any{"ok": false, "error": "internal_error"}
		}
		return s.Search(p, nil)
	})
	var got []stream.Found
	hand := func(m stream.Found) { got = append(got, m) }
	search := stream.Search{From: from}
	if err := search.Each(context.Background(), client(s), hand); err == nil || len(got) != 100 {
		t.Fatalf("err %v after %d messages, want an error after 100", err, len(got))
	}
	if err := search.Each(context.Background(), client(s), hand); err != nil || len(got) != 250 {
		t.Fatalf("err %v, %d messages, want 250", err, len(got))
	}
	if !slices.Equal(pages, []string{"1", "2", "2", "3"}) {
		t.Fatalf("pages asked %v", pages)
	}
}

// Slack shows 100 pages of one search: a longer gap goes on from the day the
// first got to, and a single day with more is an error, not a short list.
func TestSearchGoesPastItsHundredthPage(t *testing.T) {
	for name, c := range map[string]struct {
		every time.Duration
		all   bool
	}{"over days": {time.Minute, true}, "in one day": {time.Millisecond, false}} {
		t.Run(name, func(t *testing.T) {
			s := slacktest.New(ws)
			defer s.Close()
			from := s.Post("CGENERAL", "UALICE", "heard")
			const missed = 10_300
			for range missed {
				s.Advance(c.every)
				s.ReplyMissed("CGENERAL", "", "UALICE", "missed")
			}
			got := map[string]bool{}
			search := stream.Search{From: from}
			err := search.Each(context.Background(), client(s), func(m stream.Found) { got[m.TS] = true })
			if c.all && (err != nil || len(got) != missed) || !c.all && err == nil {
				t.Fatalf("err %v, found %d of %d", err, len(got), missed)
			}
		})
	}
}
