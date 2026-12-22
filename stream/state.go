package stream

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"sync"
)

// KV keeps what the stream must remember across restarts: one key per
// item, JSON values, scanned in key order. Keys are namespaced:
//
//	meta/<name>               small markers (a reader's place, a seed)
//	reactions/<channel>/<ts>  Self's reactions on one message, as last known
//	thread/<channel>:<thread>:<ts>  one cached thread message
//	cursor/<channel>          a conversation's catch-up cursor (KVCursors)
//
// An implementation may give each namespace its own durability; only
// thread/ needs DeletePrefix.
type KV interface {
	Get(key string) ([]byte, bool)
	Set(key string, value []byte) error
	Delete(key string) error
	Scan(prefix string, fn func(key string, value []byte) bool)
	DeletePrefix(prefix string) error
}

// Cursors keeps each watched conversation's place: the newest top-level
// message handed on. Advance moves a cursor only forward, as one step
// against every other caller: the live socket, a history read and catch-up
// all advance the same cursor, and a check-then-write between them could
// move it back past a message.
type Cursors interface {
	Get(conv string) string
	Advance(conv, ts string) error
}

// GetString reads a JSON string kept under key, "" when absent.
func GetString(kv KV, key string) string {
	raw, ok := kv.Get(key)
	if !ok {
		return ""
	}
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}

// SetString keeps a string under key.
func SetString(kv KV, key, value string) error {
	raw, _ := json.Marshal(value)
	return kv.Set(key, raw)
}

// MemKV is a KV in memory, for tests and for callers that keep nothing.
type MemKV struct {
	mu sync.Mutex
	m  map[string][]byte
}

func (k *MemKV) Get(key string) ([]byte, bool) {
	k.mu.Lock()
	defer k.mu.Unlock()
	v, ok := k.m[key]
	return bytes.Clone(v), ok
}

func (k *MemKV) Set(key string, value []byte) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.m == nil {
		k.m = map[string][]byte{}
	}
	k.m[key] = bytes.Clone(value)
	return nil
}

func (k *MemKV) Delete(key string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	delete(k.m, key)
	return nil
}

func (k *MemKV) Scan(prefix string, fn func(key string, value []byte) bool) {
	k.mu.Lock()
	var keys []string
	for key := range k.m {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	vals := make([][]byte, len(keys))
	for i, key := range keys {
		vals[i] = bytes.Clone(k.m[key])
	}
	k.mu.Unlock()
	for i, key := range keys {
		if !fn(key, vals[i]) {
			return
		}
	}
}

func (k *MemKV) DeletePrefix(prefix string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	for key := range k.m {
		if strings.HasPrefix(key, prefix) {
			delete(k.m, key)
		}
	}
	return nil
}

// KVCursors keeps cursors in a KV under cursor/<conv>. Use one value per
// KV: its lock makes Advance a compare-and-set.
type KVCursors struct {
	KV KV
	mu sync.Mutex
}

func (c *KVCursors) Get(conv string) string { return GetString(c.KV, "cursor/"+conv) }

// Advance moves conv's cursor to ts when ts is after it.
func (c *KVCursors) Advance(conv, ts string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !After(ts, c.Get(conv)) {
		return nil
	}
	return SetString(c.KV, "cursor/"+conv, ts)
}
