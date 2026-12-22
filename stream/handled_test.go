package stream

import (
	"fmt"
	"sync"
	"testing"
)

// Only a handled top-level message moves the cursor, and only forward:
// catch-up reads top-level history after it, so a reply moving it would
// hide a top-level message dropped before the reply.
func TestHandledMovesOnlyOnTopLevel(t *testing.T) {
	c := CatchUp[struct{}]{Cursors: &KVCursors{KV: &MemKV{}}}
	steps := []struct{ ts, thread, subtype, want string }{
		{"100.000001", "", "", "100.000001"},
		{"100.000005", "100.000001", "", "100.000001"},
		{"100.000006", "", "message_changed", "100.000001"},
		{"100.000003", "100.000003", "", "100.000003"},
		{"100.000002", "", "", "100.000003"},
		{"100.000004", "100.000001", "thread_broadcast", "100.000004"},
		{"not-a-ts", "", "", "100.000004"},
	}
	for _, st := range steps {
		if err := c.Handled("C1", st.ts, st.thread, st.subtype); err != nil {
			t.Fatal(err)
		}
		if got := c.Cursors.Get("C1"); got != st.want {
			t.Fatalf("after %+v cursor %q, want %q", st, got, st.want)
		}
	}
}

// Advance is a compare-and-set: callers racing on one cursor leave it at
// the newest ts any of them gave, never an older one written last.
func TestAdvanceIsForwardOnlyAcrossCallers(t *testing.T) {
	c := &KVCursors{KV: &MemKV{}}
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.Advance("C1", fmt.Sprintf("100.%06d", (i*37)%200)); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got := c.Get("C1"); got != "100.000199" {
		t.Fatalf("cursor %q, want 100.000199", got)
	}
}
