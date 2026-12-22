package stream

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"
)

// Threads keeps whole Slack threads in a KV (thread/<channel>:<thread>:<ts>),
// current from the live socket, so a caller that reads the same thread for
// every reply pays one conversations.replies per socket instead.
//
// A thread is complete only while the socket that was up at its last full
// read stays up, no socket event raced that read, and the read is younger
// than MaxThreadAge. Anything else reads Slack and fills the cache again: a
// complete thread holds every message except frames still on their way.
//
// M is the caller's message type, stored as JSON.
type Threads[M any] struct {
	kv    KV
	fetch func(ctx context.Context, channel, ts string) ([]M, error)
	ids   func(M) (ts, thread string)
	strip func(M) M
	now   func() time.Time

	mu    sync.Mutex
	epoch uint64 // the socket in use; 0 while none is up
	next  uint64
	// complete: thread key → when its last full read on this socket ended.
	complete map[string]time.Time
	// reads in flight, by thread: a socket event on the thread spoils them.
	reads map[string][]*threadRead
}

// MaxThreadAge bounds how long a thread is read from the cache after its
// last full read: Slack has once delivered nothing for one conversation,
// and a reply missed that way is not a gap a GapSource can show.
const MaxThreadAge = time.Hour

// ThreadsConfig is what Threads needs to know of the caller's messages.
type ThreadsConfig[M any] struct {
	// Fetch reads a whole thread from Slack, parent first.
	Fetch func(ctx context.Context, channel, ts string) ([]M, error)
	// IDs are a message's ts and its thread_ts ("" on a parent with no replies).
	IDs func(M) (ts, thread string)
	// Strip drops what the socket does not keep current (reactions, reply
	// counts) before a message is stored. Optional.
	Strip func(M) M
	// Now is the clock. Optional.
	Now func() time.Time
}

type threadRead struct {
	epoch   uint64
	spoiled bool
}

// NewThreads wipes what an earlier process cached: nothing is complete
// until it is read again on this process's socket.
func NewThreads[M any](kv KV, cfg ThreadsConfig[M]) *Threads[M] {
	_ = kv.DeletePrefix("thread/")
	if cfg.Strip == nil {
		cfg.Strip = func(m M) M { return m }
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Threads[M]{kv: kv, fetch: cfg.Fetch, ids: cfg.IDs, strip: cfg.Strip, now: cfg.Now,
		complete: map[string]time.Time{}, reads: map[string][]*threadRead{}}
}

func threadKey(channel, thread string) string { return channel + ":" + thread }

// Connected starts a socket epoch: what an earlier socket made complete is
// no longer, since its frames may have been lost in the drop.
func (c *Threads[M]) Connected() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next++
	c.epoch = c.next
	c.complete = map[string]time.Time{}
}

// Disconnected ends the epoch; every read goes to Slack until the next one.
func (c *Threads[M]) Disconnected() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.epoch = 0
	c.complete = map[string]time.Time{}
}

// Begin registers a full read of a thread about to start. Hand its result
// to Fill, or call Abandon.
func (c *Threads[M]) Begin(channel, thread string) *ThreadRead[M] {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	r := &threadRead{epoch: c.epoch}
	k := threadKey(channel, thread)
	c.reads[k] = append(c.reads[k], r)
	return &ThreadRead[M]{c: c, key: k, thread: thread, r: r}
}

// ThreadRead is one full read of a thread in flight.
type ThreadRead[M any] struct {
	c           *Threads[M]
	key, thread string
	r           *threadRead
}

func (r *ThreadRead[M]) done() {
	reads := r.c.reads[r.key]
	for i, x := range reads {
		if x == r.r {
			reads = append(reads[:i], reads[i+1:]...)
			break
		}
	}
	if len(reads) == 0 {
		delete(r.c.reads, r.key)
	} else {
		r.c.reads[r.key] = reads
	}
}

// Abandon ends a read that failed.
func (r *ThreadRead[M]) Abandon() {
	if r == nil {
		return
	}
	r.c.mu.Lock()
	defer r.c.mu.Unlock()
	r.done()
}

// Fill stores what a full read returned and marks the thread complete,
// unless the socket changed or an event on the thread arrived meanwhile:
// then the read may already be behind the socket, and the next read goes to
// Slack again.
func (r *ThreadRead[M]) Fill(messages []M) {
	if r == nil {
		return
	}
	c := r.c
	c.mu.Lock()
	defer c.mu.Unlock()
	r.done()
	if r.r.spoiled || r.r.epoch == 0 || r.r.epoch != c.epoch || len(messages) == 0 {
		return
	}
	if ts, _ := c.ids(messages[0]); ts != r.thread {
		return
	}
	if err := c.kv.DeletePrefix("thread/" + r.key + ":"); err != nil {
		return
	}
	for _, m := range messages {
		if err := c.put(r.key, m); err != nil {
			return
		}
	}
	c.complete[r.key] = c.now()
}

func (c *Threads[M]) put(k string, m M) error {
	ts, _ := c.ids(m)
	raw, err := json.Marshal(c.strip(m))
	if err != nil {
		return err
	}
	return c.kv.Set("thread/"+k+":"+ts, raw)
}

// isComplete is called with c.mu held.
func (c *Threads[M]) isComplete(k string) bool {
	at, ok := c.complete[k]
	if ok && c.now().Sub(at) > MaxThreadAge {
		delete(c.complete, k)
		return false
	}
	return ok && c.epoch != 0
}

// touched spoils the reads in flight on a thread. Called with c.mu held.
func (c *Threads[M]) touched(k string) {
	for _, r := range c.reads[k] {
		r.spoiled = true
	}
}

// Message records a message the socket delivered, or one the caller
// posted: a reply goes into its thread when that thread is complete.
func (c *Threads[M]) Message(channel string, m M) {
	if c == nil {
		return
	}
	ts, thread := c.ids(m)
	if ts == "" {
		return
	}
	if thread == "" {
		thread = ts // a parent with no replies yet
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	k := threadKey(channel, thread)
	c.touched(k)
	if c.isComplete(k) {
		if err := c.put(k, m); err != nil {
			delete(c.complete, k)
		}
	}
}

// Deleted removes a deleted message. A deleted parent, or a deletion whose
// thread is unknown, ends what the cache holds for the thread or channel.
func (c *Threads[M]) Deleted(channel, thread, ts string) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if thread == "" || thread == ts {
		prefix := threadKey(channel, "")
		for k := range c.complete {
			if strings.HasPrefix(k, prefix) && (thread == "" || k == threadKey(channel, ts)) {
				delete(c.complete, k)
			}
		}
		for k := range c.reads {
			if strings.HasPrefix(k, prefix) && (thread == "" || k == threadKey(channel, ts)) {
				c.touched(k)
			}
		}
		return
	}
	k := threadKey(channel, thread)
	c.touched(k)
	if c.isComplete(k) {
		if err := c.kv.Delete("thread/" + k + ":" + ts); err != nil {
			delete(c.complete, k)
		}
	}
}

// Forget ends what the cache holds for a channel: the socket missed a
// message there.
func (c *Threads[M]) Forget(channel string) { c.Deleted(channel, "", "") }

// Thread reads a whole thread: from the cache when it is complete, else
// from Slack through Fetch, filling the cache.
func (c *Threads[M]) Thread(ctx context.Context, channel, ts string) ([]M, error) {
	if c == nil {
		return nil, nil
	}
	if messages, ok := c.cached(channel, ts); ok {
		return messages, nil
	}
	r := c.Begin(channel, ts)
	messages, err := c.fetch(ctx, channel, ts)
	if err != nil {
		r.Abandon()
		return nil, err
	}
	// Slack answers a reply's ts with that reply alone: a thread only when
	// the first message is its parent.
	if len(messages) > 0 {
		if first, thread := c.ids(messages[0]); thread == "" || thread == first {
			r.Fill(messages)
			return messages, nil
		}
	}
	r.Abandon()
	return messages, nil
}

// Cached is Thread without the Slack read: ok is false when the thread is
// not complete.
func (c *Threads[M]) Cached(channel, ts string) ([]M, bool) {
	if c == nil {
		return nil, false
	}
	return c.cached(channel, ts)
}

func (c *Threads[M]) cached(channel, ts string) ([]M, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := threadKey(channel, ts)
	if !c.isComplete(k) {
		return nil, false
	}
	var messages []M
	unreadable := false
	c.kv.Scan("thread/"+k+":", func(_ string, raw []byte) bool {
		var m M
		if json.Unmarshal(raw, &m) != nil {
			unreadable = true
			return false
		}
		messages = append(messages, m)
		return true
	})
	if unreadable || len(messages) == 0 {
		delete(c.complete, k)
		return nil, false
	}
	if first, _ := c.ids(messages[0]); first != ts {
		delete(c.complete, k)
		return nil, false
	}
	return messages, true
}

// Find reads one message from a complete thread in the channel: the parent
// or a reply. ok is false when no complete thread holds it.
func (c *Threads[M]) Find(channel, ts string) (M, bool) {
	var zero M
	if c == nil {
		return zero, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	prefix := threadKey(channel, "")
	for k := range c.complete {
		if !strings.HasPrefix(k, prefix) || !c.isComplete(k) {
			continue
		}
		raw, ok := c.kv.Get("thread/" + k + ":" + ts)
		if !ok {
			continue
		}
		var m M
		if json.Unmarshal(raw, &m) == nil {
			return m, true
		}
	}
	return zero, false
}
