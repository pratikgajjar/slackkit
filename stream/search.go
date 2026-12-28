package stream

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"

	"github.com/pratikgajjar/slackkit/api"
)

// searchPages is where Slack ends one search.
const searchPages = 100

// Search lists every message written after From that a user's token can find,
// in any conversation, replies too, newest first. What the socket missed is
// what it lists and you did not hear: one call per 100 messages, however many
// conversations there are.
//
// It keeps its place: after an error (a rate limit, say) Each goes on with the
// page that failed. Slack can show a message late, so start the next Search
// some time before the last one, and never past Newest.
type Search struct {
	From string // a message ts
	// Newest is the newest message shown so far.
	Newest string

	query, last string
	page, pages int
}

// Found is one message as search lists it. Text is empty when an app laid the
// message out in blocks.
type Found struct {
	Channel, TS string
	Thread      string // the parent's ts, "" for a top-level message
	User, Text  string
}

// Each hands f every message found, to the end. One can come twice, when
// messages posted meanwhile shift the pages.
func (s *Search) Each(ctx context.Context, c *api.Client, f func(Found)) error {
	if s.page == 0 {
		// Slack takes whole days in the user's zone, the named one left out.
		s.page, s.pages, s.query = 1, 1, "after:"+day(s.From, -36*time.Hour)
	}
	for ; s.page <= s.pages; s.page++ {
		resp, err := c.Call(ctx, "search.messages", url.Values{"query": {s.query}, "sort": {"timestamp"}, "sort_dir": {"desc"},
			"count": {"100"}, "page": {strconv.Itoa(s.page)}})
		if err != nil {
			return err
		}
		if !resp.OK {
			return errors.New("search.messages: " + resp.Error)
		}
		var found struct {
			Messages struct {
				Matches []struct {
					TS, User, Text, Permalink string
					Channel                   struct{ ID string }
				}
				Paging struct{ Pages int }
			}
		}
		if err := json.Unmarshal(resp.Body, &found); err != nil {
			return fmt.Errorf("search.messages: %w", err)
		}
		for _, m := range found.Messages.Matches {
			s.Newest, s.last = cmp.Or(s.Newest, m.TS), m.TS
			if !After(m.TS, s.From) {
				s.pages = 0
				return nil
			}
			one := Found{Channel: m.Channel.ID, TS: m.TS, User: m.User, Text: m.Text}
			if link, err := url.Parse(m.Permalink); err == nil && link.Query().Get("thread_ts") != m.TS {
				one.Thread = link.Query().Get("thread_ts")
			}
			f(one)
		}
		if s.pages = found.Messages.Paging.Pages; s.page == searchPages && s.page < s.pages {
			// Go on from the day it got to, and the one after: its zone is not known.
			next := "after:" + day(s.From, -36*time.Hour) + " before:" + day(s.last, 48*time.Hour)
			if next == s.query {
				return errors.New("search.messages: two days hold more than Slack shows")
			}
			s.query, s.page = next, 0
		}
	}
	return nil
}

func day(ts string, off time.Duration) string {
	at, _ := strconv.ParseFloat(ts, 64)
	return time.Unix(int64(at), 0).UTC().Add(off).Format(time.DateOnly)
}
