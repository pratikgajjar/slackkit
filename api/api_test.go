package api_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pratikgajjar/slackkit/api"
	"github.com/pratikgajjar/slackkit/slacktest"
)

var ws = slacktest.Workspace{Team: "example", TeamID: "TEXAMPLE", Self: "UBOT", SelfDM: "DBOT",
	Token: "xoxb-test"}

// session signs with the workspace's token.
type session struct {
	// refuse names an error code a first try gets refused with, signed
	// by identity 1; the next try is signed by identity 0.
	refuse string
}

func (s session) Sign(_ context.Context, _ string, form url.Values, header http.Header, refused []api.Identity) (api.Identity, error) {
	header.Set("Authorization", "Bearer "+ws.Token)
	if s.refuse != "" && len(refused) == 0 {
		return 1, nil
	}
	return 0, nil
}

func (s session) Answered(id api.Identity, _ string, _ url.Values, code string) bool {
	return id == 1 && code == s.refuse
}

// fake starts a workspace and a client for it whose waits are recorded,
// not slept.
func fake(t *testing.T, opts ...api.Option) (*slacktest.Server, *api.Client, *[]time.Duration) {
	t.Helper()
	s := slacktest.New(ws)
	t.Cleanup(s.Close)
	var waits []time.Duration
	c := api.New(append([]api.Option{api.WithBaseURL(s.URL()), api.WithSigner(session{}),
		api.WithSleep(func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil })}, opts...)...)
	return s, c, &waits
}

func post(text string) url.Values { return url.Values{"channel": {"CGENERAL"}, "text": {text}} }

func TestRateLimitWaitsRetryAfterCapped(t *testing.T) {
	s, c, waits := fake(t)
	s.ReplyNext("chat.postMessage", http.StatusTooManyRequests, http.Header{"Retry-After": {"3600"}}, map[string]any{"ok": false})
	resp, err := c.Call(context.Background(), "chat.postMessage", post("hi"))
	if err != nil || !resp.OK {
		t.Fatalf("Call: %v %v", resp, err)
	}
	if len(*waits) != 1 || (*waits)[0] != time.Minute {
		t.Fatalf("waits %v, want one of a minute: Retry-After is capped", *waits)
	}
	if n := len(s.Posts()); n != 1 {
		t.Fatalf("%d posts, want 1", n)
	}
}

// CallOnce logs each rate-limit wait, as Call does, and says why it gave up.
func TestCallOnceRateLimited(t *testing.T) {
	var out strings.Builder
	s, c, waits := fake(t, api.WithLogger(slog.New(slog.NewTextHandler(&out, nil))))
	for range 4 {
		s.ReplyNext("chat.postMessage", http.StatusTooManyRequests, nil, map[string]any{"ok": false})
	}
	_, sent, err := c.CallOnce(context.Background(), "chat.postMessage", post("hi"))
	if sent || !errors.Is(err, api.ErrNotSent) || !errors.Is(err, api.ErrRateLimited) {
		t.Fatalf("sent %v err %v, want ErrNotSent and ErrRateLimited", sent, err)
	}
	if n := strings.Count(out.String(), "slack.rate_limited"); n != 3 || len(*waits) != 3 {
		t.Fatalf("%d waits logged of %d, want 3 of 3", n, len(*waits))
	}
}

func TestRateLimitTriesBound(t *testing.T) {
	s, c, waits := fake(t)
	s.ReplyNext("auth.test", http.StatusTooManyRequests, nil, map[string]any{"ok": false})
	_, err := c.Call(api.WithRateLimitTries(context.Background(), 1), "auth.test", url.Values{})
	if !errors.Is(err, api.ErrRateLimited) || len(*waits) != 0 {
		t.Fatalf("err %v after waits %v, want ErrRateLimited and no wait", err, *waits)
	}
}

func TestLostResponseMaybeSent(t *testing.T) {
	s, c, _ := fake(t)
	s.Lose("chat.postMessage", nil)
	_, sent, err := c.CallOnce(context.Background(), "chat.postMessage", post("once"))
	if err == nil || !sent || errors.Is(err, api.ErrNotSent) {
		t.Fatalf("sent %v err %v, want a maybe-sent error", sent, err)
	}
	if n := len(s.Posts()); n != 1 {
		t.Fatalf("%d posts, want the one Slack took, not resent", n)
	}
}

func TestDialErrorNotSent(t *testing.T) {
	c := api.New(api.WithBaseURL("http://127.0.0.1:1"), api.WithSigner(session{}))
	_, sent, err := c.CallOnce(context.Background(), "chat.postMessage", post("never"))
	if sent || !errors.Is(err, api.ErrNotSent) {
		t.Fatalf("sent %v err %v, want ErrNotSent", sent, err)
	}
}

// A write is not sent when no connection was ever made, whatever error that
// ends in; a transport that does not say is taken as maybe sent.
func TestNoConnectionNotSent(t *testing.T) {
	quits, err := net.Listen("tcp", "127.0.0.1:0") // closes before a TLS handshake
	if err != nil {
		t.Fatal(err)
	}
	defer quits.Close()
	go func() {
		for {
			conn, err := quits.Accept()
			if err != nil {
				return
			}
			conn.Close()
		}
	}()
	hangs := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	proxy, _ := url.Parse("http://127.0.0.1:1")
	for name, c := range map[string]struct {
		base   string
		client *http.Client
		maybe  bool
	}{
		"connect timeout":  {"http://example.invalid/api", &http.Client{Transport: hangs, Timeout: 50 * time.Millisecond}, false},
		"handshake cut":    {"https://" + quits.Addr().String() + "/api", &http.Client{Timeout: 5 * time.Second}, false},
		"proxy refused":    {"https://example.invalid/api", &http.Client{Transport: &http.Transport{Proxy: http.ProxyURL(proxy)}}, false},
		"opaque transport": {"http://example.invalid/api", &http.Client{Transport: failing{}}, true},
	} {
		_, sent, err := api.New(api.WithBaseURL(c.base), api.WithHTTPClient(c.client)).CallOnce(context.Background(), "chat.postMessage", post("x"))
		if err == nil || sent != c.maybe || errors.Is(err, api.ErrNotSent) == c.maybe {
			t.Errorf("%s: sent=%v err=%v, want maybe sent %v", name, sent, err, c.maybe)
		}
	}
}

// A server that took the write may have: neither a redirect to a dead host
// nor an HTTP/2 stream cut before its answer is "not sent".
func TestConnectionMadeMaybeSent(t *testing.T) {
	took := 0
	redirects := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		took++
		http.Redirect(w, r, "http://127.0.0.1:1/", http.StatusTemporaryRedirect)
	}))
	defer redirects.Close()
	cuts := httptest.NewUnstartedServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("served over %s", r.Proto)
		}
		_, _ = io.Copy(io.Discard, r.Body)
		took++
		panic(http.ErrAbortHandler)
	}))
	cuts.EnableHTTP2 = true
	cuts.StartTLS()
	defer cuts.Close()
	for name, c := range map[string]*api.Client{
		"redirect": api.New(api.WithBaseURL(redirects.URL)),
		"http2":    api.New(api.WithBaseURL(cuts.URL), api.WithHTTPClient(cuts.Client())),
	} {
		for try := range 2 { // the second reuses a connection
			took = 0
			_, sent, err := c.CallOnce(context.Background(), "chat.postMessage", post("x"))
			if err == nil || !sent || errors.Is(err, api.ErrNotSent) || took != 1 {
				t.Errorf("%s, call %d: sent=%v err=%v, taken %d times; want maybe sent, once", name, try, sent, err, took)
			}
		}
	}
}

// failing is a transport that says nothing of its connections.
type failing struct{}

func (failing) RoundTrip(*http.Request) (*http.Response, error) { return nil, errors.New("lost") }

func TestRefusedTrySignedAgain(t *testing.T) {
	s, c, _ := fake(t, api.WithSigner(session{refuse: "not_in_channel"}))
	s.ReplyNext("chat.postMessage", http.StatusOK, nil, map[string]any{"ok": false, "error": "not_in_channel"})
	resp, sent, err := c.CallOnce(context.Background(), "chat.postMessage", post("hi"))
	if err != nil || !sent || !resp.OK {
		t.Fatalf("CallOnce: %v %v %v", resp, sent, err)
	}
	if n := len(s.Calls("chat.postMessage")); n != 2 {
		t.Fatalf("%d calls, want the refused try and the next", n)
	}
	if n := len(s.Posts()); n != 1 {
		t.Fatalf("%d posts, want 1", n)
	}
}

func TestOversizedAnswerRefused(t *testing.T) {
	s, c, _ := fake(t)
	s.ReplyNext("auth.test", http.StatusOK, nil, map[string]any{"ok": true, "pad": strings.Repeat("a", api.MaxResponseBytes)})
	if _, err := c.Call(context.Background(), "auth.test", url.Values{}); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err %v, want a size error", err)
	}
}

func TestPagesWalkAndCap(t *testing.T) {
	s, c, _ := fake(t)
	for i := range api.MaxPages + 1 {
		s.Post("CGENERAL", "UPERSON", strconv.Itoa(i))
	}
	read := func(limit int) (int, error) {
		n := 0
		err := c.Pages(context.Background(), "conversations.history", url.Values{"channel": {"CGENERAL"}, "limit": {strconv.Itoa(limit)}},
			func(r *api.Response) error {
				var page struct{ Messages []json.RawMessage }
				err := json.Unmarshal(r.Body, &page)
				n += len(page.Messages)
				return err
			})
		return n, err
	}
	if n, err := read(20); err != nil || n != api.MaxPages+1 {
		t.Fatalf("six pages: %d messages, %v", n, err)
	}
	if _, err := read(1); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err %v, want the page cap", err)
	}
}

func TestPagesGone(t *testing.T) {
	_, c, _ := fake(t)
	err := c.Pages(context.Background(), "conversations.replies", url.Values{"channel": {"CGENERAL"}, "ts": {"1.000001"}},
		func(*api.Response) error { return nil })
	if !errors.Is(err, api.ErrGone) {
		t.Fatalf("err %v, want ErrGone", err)
	}
}

// Slack's own failure is as brief as a dropped connection: a mark it answered
// 500 once was never put up.
func TestServerErrorTriedAgain(t *testing.T) {
	s, c, waited := fake(t)
	for range 2 {
		s.ReplyNext("reactions.add", 503, nil, map[string]any{})
	}
	s.Method("reactions.add", func(url.Values) map[string]any { return map[string]any{"ok": true} })
	if got, err := c.Call(context.Background(), "reactions.add", nil); err != nil || !got.OK || len(*waited) != 2 {
		t.Fatalf("%+v, %v, waited %v: want it on the third try", got, err, *waited)
	}
	for range 3 {
		s.ReplyNext("reactions.add", 503, nil, map[string]any{})
	}
	if _, err := c.Call(context.Background(), "reactions.add", nil); err == nil {
		t.Fatal("three 503s read as an answer")
	}
	s.ReplyNext("chat.postMessage", 503, nil, map[string]any{})
	if _, _, _ = c.CallOnce(context.Background(), "chat.postMessage", nil); len(s.Calls("chat.postMessage")) != 1 {
		t.Fatal("a post Slack failed was sent twice")
	}
}
