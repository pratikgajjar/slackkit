package stream

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

// CatchUp replays one conversation's top-level messages after its cursor.
// A conversation with no cursor gets one at now and replays nothing rather
// than importing months; one whose latest (from a GapSource, when known)
// is not past its cursor is not read. The cursor moves only through
// Handled, after a message was handled, live or replayed.
type CatchUp[M any] struct {
	Cursors Cursors
	// History reads the top-level messages after oldest, oldest first.
	// HistoryReader is one. conversations.history answers newest first:
	// a reader of your own must reverse the whole walk, not each page.
	// Handed newest first, a replay that fails part way has already moved the cursor
	// past the older messages, and they are lost.
	History func(ctx context.Context, conv, oldest string) ([]M, error)
	// Now is the clock a new cursor starts at; time.Now when nil.
	Now func() time.Time
}

// Handled moves conv's cursor to ts once the message was handled, live or
// in catch-up. Only what conversations.history lists moves it (a
// top-level message or a reply also sent to the channel), and only
// forward: catch-up reads that history after the cursor, so a reply or an
// edit moving it would hide a top-level message the socket dropped before
// them. subtype is the event's.
func (c CatchUp[M]) Handled(conv, ts, thread, subtype string) error {
	if !Listed(ts, thread, subtype) {
		return nil
	}
	return c.Cursors.Advance(conv, ts)
}

// Result is what one conversation's catch-up did: messages handed on,
// whether History was called, and whether the cursor was new.
type Result struct {
	Handed int
	Read   bool
	First  bool
}

// Listed reports whether conversations.history lists a message event: a
// top-level message or a reply also sent to the channel, not a reply, an
// edit or a delete. Only these move a catch-up cursor or a gap check's
// live mark, as both are compared with that history.
func Listed(ts, thread, subtype string) bool {
	if _, err := strconv.ParseFloat(ts, 64); err != nil {
		return false
	}
	switch subtype {
	case "message_changed", "message_deleted", "message_replied":
		return false
	case "thread_broadcast":
		return true
	}
	return thread == "" || thread == ts
}

// Conversation catches up one conversation: hand gets each message in the
// order History returns them, and must call Handled once it is handled. Its
// error stops the replay, so the next catch-up starts at the same message.
func (c CatchUp[M]) Conversation(ctx context.Context, conv, latest string, latestKnown bool, hand func(M) error) (Result, error) {
	oldest := c.Cursors.Get(conv)
	if oldest == "" {
		now := c.Now
		if now == nil {
			now = time.Now
		}
		cursor := strconv.FormatFloat(float64(now().UnixMilli())/1000, 'f', 6, 64)
		if err := c.Cursors.Advance(conv, cursor); err != nil {
			return Result{}, fmt.Errorf("initialise cursor %s: %w", conv, err)
		}
		return Result{First: true}, nil
	}
	if latestKnown && !After(latest, oldest) {
		return Result{}, nil
	}
	messages, err := c.History(ctx, conv, oldest)
	if err != nil {
		return Result{Read: true}, fmt.Errorf("catch up %s: %w", conv, err)
	}
	for _, m := range messages {
		if err := hand(m); err != nil {
			return Result{Read: true}, err
		}
	}
	return Result{Handed: len(messages), Read: true}, nil
}
