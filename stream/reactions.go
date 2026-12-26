package stream

import (
	"encoding/json"
	"slices"
	"strconv"
	"sync"
	"time"
)

// Reactions catches up Self's reactions after a gap. A reaction event names
// its message exactly, but Slack replays none: a reaction lands on an older
// message, behind the message cursor, and moves no conversation's latest,
// so a message catch-up never sees it. Reactions keeps Self's reactions per
// message (reactions/<channel>/<ts>) from the live frames and from every
// history read, and diffs what Slack shows after a gap against it.
//
// A remove and re-add inside one gap is invisible to a history read: the
// reaction is there before and after.
type Reactions struct {
	kv  KV
	now func() time.Time
	// mu serialises each decision with its write, so a live frame and a
	// read of the same message never both hand on one reaction.
	mu sync.Mutex
}

// ReactionRecord is Self's reactions on one message as last known.
type ReactionRecord struct {
	Thread string `json:"thread,omitempty"`
	// Mine are Self's reactions on the message.
	Mine []string `json:"mine,omitempty"`
	// Gen is, per reaction, the time of the last removal seen. It belongs in
	// an event's key: the live event and the catch-up's event for one
	// presence share it, and a re-add after a removal is a new event.
	Gen map[string]string `json:"gen,omitempty"`
	// Last is, per reaction, the time of the newest live frame applied: one
	// no newer is Slack sending the same event again.
	Last map[string]string `json:"last,omitempty"`
	// ReadAt is the Slack time just after the read that last changed this
	// record: a live frame from before it is already in the read.
	ReadAt string `json:"readAt,omitempty"`
	// At is when it was last written, unix ms. A read that began before it
	// is older than the record and changes nothing.
	At int64 `json:"at"`
}

// NewReactions keeps records in kv; now is the clock (time.Now when nil).
func NewReactions(kv KV, now func() time.Time) *Reactions {
	if now == nil {
		now = time.Now
	}
	return &Reactions{kv: kv, now: now}
}

const reactionSeed = "meta/reactionSeed:"

// Seed is when a conversation's reactions were first read, "" before. A
// message from before it that was never recorded never fires: its
// reactions are old.
func (r *Reactions) Seed(conv string) string { return getString(r.kv, reactionSeed+conv) }

// SetSeed records a conversation's first read.
func (r *Reactions) SetSeed(conv, ts string) error { return setString(r.kv, reactionSeed+conv, ts) }

// Record reads one message's record; an unreadable one is absent.
func (r *Reactions) Record(conv, ts string) (ReactionRecord, bool) {
	var rec ReactionRecord
	raw, ok := r.kv.Get("reactions/" + conv + "/" + ts)
	if !ok || json.Unmarshal(raw, &rec) != nil {
		return ReactionRecord{}, false
	}
	return rec, true
}

func (r *Reactions) put(conv, ts string, rec ReactionRecord) error {
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	return r.kv.Set("reactions/"+conv+"/"+ts, raw)
}

// Read is one history read: when it began (unix ms), when it returned (as a
// Slack ts), and whether it is the first read of its conversation.
type Read struct {
	Conv    string
	StartMs int64
	End     string
	Seed    string
	Seeding bool
	// Floor, on a seeding read, is where the workspace stood at the
	// caller's last history read: a message newer than it is new, so its reactions are too.
	Floor string
	// Fireable are the reactions a difference is handed on for.
	Fireable map[string]bool
}

// Live applies one live reaction frame on a message, at the frame's time.
// A frame older than the read that last wrote the message's record is
// already in that read, and one no newer than the last applied for this
// reaction was handled before: stale runs instead of hand. Otherwise hand gets the
// event's marker ("v" + the reaction's generation) before the record is
// written. Both run under the lock.
func (r *Reactions) Live(conv, ts, name string, added bool, at string, hand func(marker string) error, stale func()) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, known := r.Record(conv, ts)
	since := rec.ReadAt
	if !known {
		since = r.Seed(conv)
	}
	if since != "" && !After(at, since) || rec.Last[name] != "" && !After(at, rec.Last[name]) {
		stale()
		return nil
	}
	if rec.Gen == nil {
		rec.Gen = map[string]string{}
	}
	if added {
		if slices.Contains(rec.Mine, name) {
			// Slack adds only what is absent, so a removal was missed: this
			// is a new presence, with a key of its own.
			rec.Gen[name] = at
		}
		if err := hand("v" + rec.Gen[name]); err != nil {
			return err
		}
		if !slices.Contains(rec.Mine, name) {
			rec.Mine = append(rec.Mine, name)
		}
	} else {
		rec.Mine = slices.DeleteFunc(rec.Mine, func(n string) bool { return n == name })
		rec.Gen[name] = at
		if err := hand("v" + rec.Gen[name]); err != nil {
			return err
		}
	}
	if rec.Last == nil {
		rec.Last = map[string]string{}
	}
	rec.Last[name] = at
	rec.At = r.now().UnixMilli()
	return r.put(conv, ts, rec)
}

// Sync diffs one message from a read against its record. A reaction of
// Self's there now and absent before is handed on, as the live frame would
// have been, with the same marker; one gone is recorded gone, so a re-add
// fires again. thread is the message's thread_ts ("" for none).
func (r *Reactions) Sync(rd *Read, ts, thread string, mine []string, hand func(name, marker string) error) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	rec, known := r.Record(rd.Conv, ts)
	if known && rec.At >= rd.StartMs {
		return 0, nil // written since the read began: the read is older
	}
	// A seeding read records every message it shows, with or without
	// reactions: a reaction added to one of them later is then a known
	// difference, not an unknown old message.
	if !known && len(mine) == 0 && !rd.Seeding {
		return 0, nil
	}
	// A message never recorded from before the conversation's seed is old.
	trusted := !rd.Seeding && (known || rd.Seed == "" || After(ts, rd.Seed))
	if rd.Seeding && rd.Floor != "" && After(ts, rd.Floor) {
		trusted = true // posted since the last history read: new, whatever the seed
	}
	if rec.Gen == nil {
		rec.Gen = map[string]string{}
	}
	changed, fired := !known, 0
	for _, name := range mine {
		if slices.Contains(rec.Mine, name) {
			continue
		}
		if trusted && rd.Fireable[name] {
			if err := hand(name, "v"+rec.Gen[name]); err != nil {
				return fired, err
			}
			fired++
		}
		rec.Mine = append(rec.Mine, name)
		changed = true
	}
	for _, name := range slices.Clone(rec.Mine) {
		if !slices.Contains(mine, name) {
			rec.Mine = slices.DeleteFunc(rec.Mine, func(n string) bool { return n == name })
			rec.Gen[name] = rd.End
			changed = true
		}
	}
	if !changed {
		return fired, nil
	}
	if thread != "" && thread != ts {
		rec.Thread = thread
	}
	rec.ReadAt, rec.At = rd.End, r.now().UnixMilli()
	return fired, r.put(rd.Conv, ts, rec)
}

// After reports whether Slack ts a is later than b. A malformed value
// counts as later, so a caller that skips work on "not later" falls back to
// doing it.
func After(a, b string) bool {
	an, aErr := strconv.ParseFloat(a, 64)
	bn, bErr := strconv.ParseFloat(b, 64)
	return aErr != nil || bErr != nil || an > bn
}
