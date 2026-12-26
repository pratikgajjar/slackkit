package slacktest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

var ws = Workspace{Team: "example", TeamID: "TEXAMPLE", Self: "UBOT", SelfDM: "DBOT",
	Token: "xoxb-test", AppToken: "xapp-test", Users: map[string]string{"UBOT": "bot"}}

// call is a client's Web API request, with the workspace's token.
func call(t *testing.T, s *Server, method string, params url.Values) (map[string]any, error) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, s.URL()+"/"+method, strings.NewReader(params.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	token := ws.Token
	if method == "apps.connections.open" {
		token = ws.AppToken
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out map[string]any
	return out, json.NewDecoder(resp.Body).Decode(&out)
}

// connect opens the socket apps.connections.open names, and reads its hello.
func connect(t *testing.T, s *Server) *websocket.Conn {
	t.Helper()
	return connectFrom(t, s, nil)
}

// connectFrom dials with the given headers, as a client that sends its own
// Origin does.
func connectFrom(t *testing.T, s *Server, header http.Header) *websocket.Conn {
	t.Helper()
	out, err := call(t, s, "apps.connections.open", url.Values{})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, out["url"].(string), &websocket.DialOptions{HTTPHeader: header})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.CloseNow() })
	if ev := read(t, conn); ev["type"] != "hello" {
		t.Fatalf("first frame %v, want hello", ev)
	}
	return conn
}

func read(t *testing.T, conn *websocket.Conn) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, raw, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ev map[string]any
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	if ev["type"] == "events_api" { // unwrap the Socket Mode envelope
		ev = ev["payload"].(map[string]any)["event"].(map[string]any)
	}
	return ev
}

func TestPostReachesSocket(t *testing.T) {
	s := New(ws)
	defer s.Close()
	conn := connect(t, s)
	ts := s.Post("CGENERAL", "UPERSON", "hello")
	ev := read(t, conn)
	if ev["type"] != "message" || ev["channel"] != "CGENERAL" || ev["ts"] != ts || ev["text"] != "hello" {
		t.Fatalf("frame %v, want the message %s", ev, ts)
	}
	if got := s.Posts(); len(got) != 0 {
		t.Fatalf("Posts %v: a person's message is not a Web API post", got)
	}
}

// slack-go's socketmode sends Origin: https://api.slack.com; the fake lets
// it in, so a slack-go app can be tested against it.
func TestSocketAcceptsAnyOrigin(t *testing.T) {
	s := New(ws)
	defer s.Close()
	conn := connectFrom(t, s, http.Header{"Origin": {"https://api.slack.com"}})
	s.Post("CGENERAL", "UPERSON", "hello")
	if ev := read(t, conn); ev["text"] != "hello" {
		t.Fatalf("frame %v, want the message", ev)
	}
}

func TestLoseStoresButErrors(t *testing.T) {
	s := New(ws)
	defer s.Close()
	s.Lose("chat.postMessage", nil)
	if _, err := call(t, s, "chat.postMessage", url.Values{"channel": {"CGENERAL"}, "text": {"once"}}); err == nil {
		t.Fatal("a lost call answered")
	}
	posts := s.Posts()
	if len(posts) != 1 || posts[0].Text != "once" || posts[0].User != ws.Self {
		t.Fatalf("Posts %v, want the lost post stored as Self", posts)
	}
	if out, err := call(t, s, "chat.postMessage", url.Values{"channel": {"CGENERAL"}, "text": {"twice"}}); err != nil || out["ok"] != true {
		t.Fatalf("the next call: %v %v", out, err)
	}
}

func TestDisconnectClosesSockets(t *testing.T) {
	s := New(ws)
	defer s.Close()
	conn := connect(t, s)
	s.Disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, _, err := conn.Read(ctx); err == nil {
		t.Fatal("socket still open after Disconnect")
	}
}

func TestAnswerRepliesInThread(t *testing.T) {
	s := New(ws)
	defer s.Close()
	s.Answer("chat.postMessage", func(_ url.Values, resp map[string]any) []Message {
		return []Message{{Channel: resp["channel"].(string), ThreadTS: resp["ts"].(string), User: "UHELPER", Text: "answer"}}
	})
	out, err := call(t, s, "chat.postMessage", url.Values{"channel": {"DHELPER"}, "text": {"question"}})
	if err != nil {
		t.Fatal(err)
	}
	all := s.Messages()
	if len(all) != 2 || all[1].ThreadTS != out["ts"] || all[1].ParentUser != ws.Self || all[1].Text != "answer" {
		t.Fatalf("Messages %v, want the answer in the question's thread", all)
	}
}

func TestBadAuth(t *testing.T) {
	s := New(ws)
	defer s.Close()
	resp, err := http.PostForm(s.URL()+"/auth.test", url.Values{"token": {"wrong"}})
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if s.BadAuth() != 1 {
		t.Fatalf("BadAuth %d, want 1", s.BadAuth())
	}
}

// A socket URL is good for one dial, and only as apps.connections.open
// handed it out.
func TestSocketNeedsItsTicket(t *testing.T) {
	s := New(ws)
	defer s.Close()
	out, err := call(t, s, "apps.connections.open", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dial := func(u string) error {
		conn, _, err := websocket.Dial(ctx, u, nil)
		if conn != nil {
			conn.CloseNow()
		}
		return err
	}
	if err := dial(s.SocketURL()); err == nil {
		t.Fatal("a dial without a ticket got in")
	}
	if err := dial(out["url"].(string)); err != nil {
		t.Fatalf("the ticket's first dial: %v", err)
	}
	if err := dial(out["url"].(string)); err == nil {
		t.Fatal("a ticket let a second dial in")
	}
	if s.BadAuth() != 2 {
		t.Fatalf("BadAuth %d, want 2", s.BadAuth())
	}
}

// Method replaces or adds a method's answer; Frame replaces the envelope.
func TestMethodAndFrameHooks(t *testing.T) {
	w := ws
	w.Frame = func(ev map[string]any) any { return ev }
	s := New(w)
	defer s.Close()
	s.Method("team.custom", func(p url.Values) map[string]any { return map[string]any{"ok": true, "echo": p.Get("x")} })
	if out, err := call(t, s, "team.custom", url.Values{"x": {"y"}}); err != nil || out["echo"] != "y" {
		t.Fatalf("custom method = %v, %v", out, err)
	}
	conn := connect(t, s)
	s.Post("CGENERAL", "UPERSON", "raw")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, raw, err := conn.Read(ctx)
	if err != nil || !strings.HasPrefix(string(raw), `{"blocks":[{"elements":[{"elements":[{"text":"raw","type":"text"}],"type":"rich_text_section"}],"type":"rich_text"}],"channel":"CGENERAL","client_msg_id":`) {
		t.Fatalf("frame %s, %v: want the bare event, as typed", raw, err)
	}
	s.Send("CGENERAL", "", "UPERSON", "raw")
	if _, raw, err = conn.Read(ctx); err != nil || !strings.HasPrefix(string(raw), `{"channel":"CGENERAL","event_ts"`) || len(s.Posts()) > 0 {
		t.Fatalf("frame %s, %v: want one nobody typed", raw, err)
	}
}

// conversations.history lists a reply also sent to the channel, with its
// subtype, and leaves out a plain reply, as Slack does.
func TestHistoryListsBroadcastReplies(t *testing.T) {
	s := New(ws)
	defer s.Close()
	parent := s.Post("CGENERAL", "UALICE", "parent")
	s.Reply("CGENERAL", parent, "UALICE", "plain")
	s.mu.Lock()
	s.postMessage(url.Values{"channel": {"CGENERAL"}, "thread_ts": {parent}, "text": {"loud"}, "reply_broadcast": {"true"}})
	got := s.history(url.Values{"channel": {"CGENERAL"}})["messages"].([]obj)
	s.mu.Unlock()
	if len(got) != 2 || got[0]["text"] != "loud" || got[0]["subtype"] != "thread_broadcast" || got[1]["text"] != "parent" {
		t.Fatalf("history = %v", got)
	}
}

// A message Answer adds may be an AI answer, which carries its ai_context.
func TestAnswerAddsAnAIAnswer(t *testing.T) {
	s := New(ws)
	defer s.Close()
	s.Answer("chat.postMessage", func(_ url.Values, resp map[string]any) []Message {
		return []Message{{Channel: "CGENERAL", ThreadTS: resp["ts"].(string), User: "UBOT", Text: "42",
			AI: map[string]any{"result_status": "complete"}}}
	})
	posted, err := call(t, s, "chat.postMessage", url.Values{"channel": {"CGENERAL"}, "text": {"question"}})
	if err != nil {
		t.Fatal(err)
	}
	got, err := call(t, s, "conversations.replies", url.Values{"channel": {"CGENERAL"}, "ts": {posted["ts"].(string)}})
	if err != nil {
		t.Fatal(err)
	}
	list, _ := got["messages"].([]any)
	if len(list) != 2 {
		t.Fatalf("replies = %v", got)
	}
	answer := list[1].(map[string]any)
	ai, _ := answer["ai_context"].(map[string]any)
	if answer["subtype"] != "ai" || ai["result_status"] != "complete" {
		t.Fatalf("answer = %v", answer)
	}
}

// An answer holds its own copy of a message: a reaction made while it is
// being encoded races nothing (run with -race).
func TestAnswersDoNotShareReactions(t *testing.T) {
	s := New(ws)
	defer s.Close()
	at := s.Post("CGENERAL", "UALICE", "hi")
	s.React("CGENERAL", at, "UALICE", "eyes")
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 200 {
			s.React("CGENERAL", at, "UBOB", "eyes")
			s.Unreact("CGENERAL", at, "UBOB", "eyes")
		}
	}()
	for range 100 {
		if _, err := call(t, s, "conversations.history", url.Values{"channel": {"CGENERAL"}}); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}
