package stream

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"

	"github.com/pratikgajjar/slackkit/api"
)

// HistoryReader is a CatchUp.History over conversations.history: every page
// after oldest, each message decoded into M, oldest first whichever way
// Slack pages. A page that fails to read fails the whole read, so a cursor
// never passes messages that were not seen; so does a conversation with
// more than api.MaxPages pages of 200 after oldest.
func HistoryReader[M any](c *api.Client) func(ctx context.Context, conv, oldest string) ([]M, error) {
	return func(ctx context.Context, conv, oldest string) ([]M, error) {
		type message struct {
			ts string
			m  M
		}
		var all []message
		err := c.Pages(ctx, "conversations.history", url.Values{"channel": {conv}, "oldest": {oldest}, "limit": {"200"}}, func(r *api.Response) error {
			var page struct {
				Messages []json.RawMessage `json:"messages"`
			}
			if err := json.Unmarshal(r.Body, &page); err != nil {
				return fmt.Errorf("conversations.history: %w", err)
			}
			for _, raw := range page.Messages {
				var at struct {
					TS string `json:"ts"`
				}
				var m M
				if err := errors.Join(json.Unmarshal(raw, &at), json.Unmarshal(raw, &m)); err != nil {
					return fmt.Errorf("conversations.history message: %w", err)
				}
				all = append(all, message{at.TS, m})
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
		slices.SortStableFunc(all, func(a, b message) int { return compareTS(a.ts, b.ts) })
		out := make([]M, len(all))
		for i, m := range all {
			out[i] = m.m
		}
		return out, nil
	}
}

// compareTS orders two Slack timestamps; one that does not parse sorts first.
func compareTS(a, b string) int {
	an, _ := strconv.ParseFloat(a, 64)
	bn, _ := strconv.ParseFloat(b, 64)
	return cmp.Compare(an, bn)
}
