package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"

	"github.com/pratikgajjar/slackkit/api"
)

// HistoryGaps is a GapSource any token can serve: each conversation's
// newest top-level message, one conversations.history (limit 1) per
// conversation convs names. A conversation that fails to read is left out,
// which a catch-up reads as unknown and reads in full; when none can be
// read, that is an error. It sees top-level messages only: a thread reply
// moves no conversation's latest here.
func HistoryGaps(c *api.Client, convs func() []string) GapSource {
	return GapFunc(func(ctx context.Context) (map[string]string, error) {
		out := map[string]string{}
		read, failed := 0, error(nil)
		for _, conv := range convs() {
			if ctx.Err() != nil {
				return out, ctx.Err()
			}
			resp, err := c.Call(ctx, "conversations.history", url.Values{"channel": {conv}, "limit": {"1"}})
			if err == nil && !resp.OK {
				err = fmt.Errorf("conversations.history %s: %s", conv, resp.Error)
			}
			if err != nil {
				failed = err
				continue
			}
			read++
			var page struct {
				Messages []struct {
					TS string `json:"ts"`
				} `json:"messages"`
			}
			if json.Unmarshal(resp.Body, &page) == nil && len(page.Messages) > 0 {
				out[conv] = page.Messages[0].TS
			}
		}
		if read == 0 && failed != nil {
			return nil, failed
		}
		return out, nil
	})
}
