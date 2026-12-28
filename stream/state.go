package stream

import "encoding/json"

// KV keeps what the stream must remember across restarts: one key per
// item, JSON values, scanned in key order. Keys are namespaced:
//
//	meta/<name>               small markers (a reader's place, a seed)
//	reactions/<channel>/<ts>  Self's reactions on one message, as last known
//	thread/<channel>:<thread>:<ts>  one cached thread message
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

// getString reads a JSON string kept under key, "" when absent.
func getString(kv KV, key string) string {
	raw, ok := kv.Get(key)
	if !ok {
		return ""
	}
	var s string
	_ = json.Unmarshal(raw, &s)
	return s
}

// setString keeps a string under key.
func setString(kv KV, key, value string) error {
	raw, _ := json.Marshal(value)
	return kv.Set(key, raw)
}
