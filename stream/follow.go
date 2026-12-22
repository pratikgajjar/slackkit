package stream

import (
	"context"
	"slices"
	"sort"
	"sync"
	"time"
)

// FollowQueue is one connection's read of the threads a caller follows.
// Reading hundreds of threads back to back on connect earns minutes of 429s
// and holds the socket back, so the socket goes live at once and Drain
// reads the threads behind it, newest activity first, one per pace.
//
// A live reply in a thread still queued reads that thread first, inline
// (BeforeLive), so its older missed replies go ahead of it; a reply the
// read already handed on is not handed on again. V is the caller's per
// thread data.
type FollowQueue[V any] struct {
	order []string // keys, newest activity first
	items map[string]*FollowItem[V]

	mu sync.Mutex
	// front are threads a live reply could not read inline: Drain takes
	// them before the rest.
	front []string
}

// FollowItem is one queued thread.
type FollowItem[V any] struct {
	Key  string
	Conv string
	TS   string
	// Activity is the thread's newest known reply: its place, else its parent.
	Activity string
	// First reads the thread before every one without it: a caller holds
	// something until this read.
	First bool
	Value V
	// CaughtTo is the newest reply a read on this connection handed on.
	// The read sets it.
	CaughtTo string

	// mu is held while the thread is read: Drain and the live path never
	// read one thread at the same time.
	mu   sync.Mutex
	done bool
}

// NewFollowQueue orders First items first, then newest Activity first,
// keeping the given order among equals. A key given twice keeps its first item.
func NewFollowQueue[V any](items []*FollowItem[V]) *FollowQueue[V] {
	q := &FollowQueue[V]{items: map[string]*FollowItem[V]{}}
	for _, it := range items {
		if it.Key == "" {
			it.Key = it.Conv + ":" + it.TS
		}
		if _, ok := q.items[it.Key]; ok {
			continue
		}
		q.items[it.Key] = it
		q.order = append(q.order, it.Key)
	}
	sort.SliceStable(q.order, func(i, j int) bool {
		a, b := q.items[q.order[i]], q.items[q.order[j]]
		if a.First != b.First {
			return a.First
		}
		return After(a.Activity, b.Activity)
	})
	return q
}

// Item is a queued thread, nil when none has the key.
func (q *FollowQueue[V]) Item(key string) *FollowItem[V] {
	if q == nil {
		return nil
	}
	return q.items[key]
}

// Each calls fn on every queued thread, in queue order.
func (q *FollowQueue[V]) Each(fn func(*FollowItem[V])) {
	for _, key := range q.order {
		fn(q.items[key])
	}
}

// Len is how many threads were queued.
func (q *FollowQueue[V]) Len() int { return len(q.order) }

func (q *FollowQueue[V]) pushFront(key string) {
	q.mu.Lock()
	q.front = append(q.front, key)
	q.mu.Unlock()
}

func (q *FollowQueue[V]) hasFront() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.front) > 0
}

func (q *FollowQueue[V]) popFront() (string, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.front) == 0 {
		return "", false
	}
	key := q.front[0]
	q.front = q.front[1:]
	return key, true
}

// Drain is how Drain reads.
type Drain[V any] struct {
	// Live reports whether the thread is still followed; one that is not is
	// skipped.
	Live func(*FollowItem[V]) bool
	// Read reads one thread and hands on what it finds, setting CaughtTo.
	// It runs with the item locked.
	Read func(context.Context, *FollowItem[V]) (int, error)
	// Pace is the pause after reading a thread.
	Pace func(*FollowItem[V]) time.Duration
	// Failed sees each failed read, and returns the least pause after it
	// (0 for none).
	Failed func(*FollowItem[V], error) time.Duration
	Sleep  func(context.Context, time.Duration) error
}

// DrainStats is what one Drain did.
type DrainStats struct{ Read, Found, Skipped, Failed int }

// Drain reads the queue in order, one thread per pace, taking threads a
// live reply pushed to the front first. A thread that fails is read once
// more: a First thread next, any other at the back of the queue.
func (q *FollowQueue[V]) Drain(ctx context.Context, d Drain[V]) DrainStats {
	var st DrainStats
	order := slices.Clone(q.order)
	retried := map[string]bool{}
	for i := 0; ctx.Err() == nil; i++ {
		key, urgent := q.popFront()
		if !urgent {
			if i >= len(order) {
				break
			}
			key = order[i]
		} else {
			i-- // the queued thread at i still waits its turn
		}
		item := q.items[key]
		live := d.Live(item)
		item.mu.Lock()
		if item.done {
			item.mu.Unlock()
			continue // the live path read it first
		}
		if !live {
			item.done = true
			item.mu.Unlock()
			st.Skipped++
			continue
		}
		n, err := d.Read(ctx, item)
		item.done = err == nil
		item.mu.Unlock()
		st.Read++
		st.Found += n
		pause := d.Pace(item)
		if err != nil && ctx.Err() == nil {
			if !retried[key] {
				retried[key] = true
				// A First thread is retried next, after the failure's pause:
				// at the back its caller's hold would end before its turn.
				if item.First {
					q.pushFront(key)
				} else {
					order = append(order, key)
				}
			} else {
				st.Failed++
			}
			pause = max(pause, d.Failed(item, err))
		}
		if i < len(order)-1 || q.hasFront() {
			if d.Sleep(ctx, pause) != nil {
				break
			}
		}
	}
	return st
}

// BeforeLive runs on the live path for a reply (ts) in a queued thread that
// Drain has not read yet: read reads the thread first, so the replies missed
// before it are handed on first. It reports whether the reply must not be
// handed on now: a read on this connection already did, or the read failed
// (err) and Drain reads the thread next, reply included.
func (q *FollowQueue[V]) BeforeLive(ctx context.Context, key, ts string, read func(context.Context, *FollowItem[V]) (int, error)) (hold bool, err error) {
	item := q.Item(key)
	if item == nil {
		return false, nil
	}
	item.mu.Lock()
	defer item.mu.Unlock()
	if !item.done {
		if _, err := read(ctx, item); err != nil {
			// Handing the reply on now would move the caller's cursors past
			// the older replies still unread, and they would be lost.
			q.pushFront(key)
			return true, err
		}
		item.done = true
	}
	return item.CaughtTo != "" && !After(ts, item.CaughtTo), nil
}
