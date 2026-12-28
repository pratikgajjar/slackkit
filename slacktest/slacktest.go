// Package slacktest is a fake Slack for tests: the Web API and a Socket
// Mode websocket over HTTP, holding one workspace in memory. A test acts as
// people (Post, Reply, React), points the code under test at URL, and reads
// what it wrote (Posts, Calls). Hold, Defer, Lose and ReplyNext stop, delay,
// drop or refuse single calls, to test the failure paths a real workspace
// shows only now and then.
package slacktest

import (
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"encoding/json"

	"github.com/coder/websocket"
)

// Workspace is who the fake workspace is and who signs in to it.
type Workspace struct {
	Team   string // the workspace domain: https://<Team>.slack.com
	TeamID string
	// Self is the user the token signs in as: the server posts, reacts and
	// uploads as Self. SelfDM is Self's DM with itself, where a post to Self
	// lands.
	Self, SelfDM string
	// Token must come with every Web API call and file read, as a bearer
	// header or the form's token. AppToken opens the socket
	// (apps.connections.open).
	Token, AppToken string
	// Auth, when set, replaces the token check: it sees every API call
	// (form set), file read and socket dial (form nil).
	Auth func(r *http.Request, form url.Values) bool
	// Frame, when set, replaces the Socket Mode envelope an event is sent
	// in: it returns what goes on the socket.
	Frame func(event map[string]any) any
	// Users names users for auth.test and users.info; an unnamed user is
	// named by its lowercased id.
	Users map[string]string
	// Shared lists Slack Connect channels: conversations.info marks them
	// shared with another workspace.
	Shared []string
}

// Message is one message in the fake workspace.
type Message struct {
	Channel  string
	TS       string
	ThreadTS string
	User     string
	Text     string
	Blocks   string // raw JSON as posted, "" when none
	Edited   bool
	EditedTS string
	Deleted  bool
	// API marks a message written through the Web API (chat.postMessage or
	// a file upload); a message posted with Post, Reply and the like has it
	// false.
	API bool
	// Typed marks words a person typed in a Slack client: only those carry a
	// client_msg_id, and Slack lays them out as rich_text.
	Typed     bool
	Reactions []Reaction
	// ParentUser is the thread parent's author on a reply, as Slack sends
	// it in parent_user_id.
	ParentUser string
	// Files are the ids of the files the message shares; Described, what
	// Slack says of some of them (PostDescribed).
	Files     []string
	Described map[string]map[string]any
	// Broadcast is a thread reply also sent to the channel.
	Broadcast bool
	// AI, when set (on a message Answer adds, say), makes this an AI answer
	// such as Slackbot's: subtype ai, with AI as its ai_context.
	AI map[string]any
}

// Reaction is one emoji and who added it, in order.
type Reaction struct {
	Name  string   `json:"name"`
	Users []string `json:"users"`
	Count int      `json:"count"`
}

// IsReply reports a message inside a thread, not its parent.
func (m Message) IsReply() bool { return m.ThreadTS != "" && m.ThreadTS != m.TS }

// HasReaction reports whether user added name.
func (m Message) HasReaction(name, user string) bool {
	for _, r := range m.Reactions {
		if r.Name == name && slices.Contains(r.Users, user) {
			return true
		}
	}
	return false
}

// Call is one Web API request the server received.
type Call struct {
	Method string
	Params url.Values
	At     time.Time
}

// Server is a fake Slack Web API plus a Socket Mode websocket.
type Server struct {
	srv *httptest.Server
	w   Workspace

	mu       sync.Mutex
	messages map[string][]*Message // by channel, in ts order
	calls    []Call
	unknown  []string
	badAuth  int
	sockets  map[*socket]bool
	// accepting counts sockets mid-handshake: a client can see its socket
	// open before the server holds it, so Disconnect and broadcasts wait
	// for them (settled) rather than miss them.
	accepting int
	settled   *sync.Cond
	last      int64 // last ts handed out, in microseconds
	// ahead is how far Advance moved the clock: timestamps move with it.
	ahead  time.Duration
	holds  []*Hold
	losses []*Hold
	defers []*Deferred
	canned map[string][]canned
	hooks  map[string][]AnswerFunc
	// methods answer in place of the built-in switch (Method).
	methods   map[string]func(url.Values) map[string]any
	envelopes int
	// tickets are the socket URLs apps.connections.open handed out and no
	// dial has used yet: Slack's URL is good for one connection.
	tickets map[string]bool
	names   map[string]string
	// files are bytes served at /files/<name> to a signed-in reader, as
	// files.slack.com serves url_private; fileHits counts reads per name.
	files    map[string]fakeFile
	fileHits map[string]int
	// uploads are the bytes uploaded to the server, by file id.
	uploads map[string][]byte
	// unreadable conversations are listed but answer history with
	// channel_not_found, as a closed DM does.
	unreadable map[string]bool
	// uploader shares files when set: an app's bot, as Slack shows a file
	// that bot uploaded in a user's DM with it.
	uploader string
}

type fakeFile struct {
	kind string
	body []byte
}

type socket struct {
	conn *websocket.Conn
	mu   sync.Mutex
}

// New starts a fake workspace. Close it with Close.
func New(w Workspace) *Server {
	s := &Server{w: w, messages: map[string][]*Message{}, sockets: map[*socket]bool{},
		names: maps.Clone(w.Users)}
	if s.names == nil {
		s.names = map[string]string{}
	}
	s.settled = sync.NewCond(&s.mu)
	mux := http.NewServeMux()
	mux.HandleFunc("/api/{method}", s.serveAPI)
	mux.HandleFunc("/socket", s.serveSocket)
	mux.HandleFunc("/files/{name}", s.serveFile)
	mux.HandleFunc("/upload/{id}", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		if s.uploads == nil {
			s.uploads = map[string][]byte{}
		}
		s.uploads[r.PathValue("id")] = body
		s.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	s.srv = httptest.NewServer(mux)
	return s
}

// Uploaded is the body uploaded as file id.
func (s *Server) Uploaded(id string) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.uploads[id]
}

// File serves body as a private Slack file and returns its URL.
func (s *Server) File(name, kind string, body []byte) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.files == nil {
		s.files, s.fileHits = map[string]fakeFile{}, map[string]int{}
	}
	s.files[name] = fakeFile{kind, body}
	return s.srv.URL + "/files/" + name
}

// FileHits counts the reads of a file File serves.
func (s *Server) FileHits(name string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fileHits[name]
}

// serveFile answers like files.slack.com: the bytes (with Range) to a
// signed-in reader, Slack's sign-in page to anyone else.
func (s *Server) serveFile(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("name")
	s.mu.Lock()
	f, ok := s.files[name]
	signed := s.signed(r, nil)
	if ok && signed {
		s.fileHits[name]++
	}
	s.mu.Unlock()
	switch {
	case !signed:
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<html>Sign in to Slack</html>")
	case !ok:
		http.NotFound(w, r)
	default:
		w.Header().Set("Content-Type", f.kind)
		http.ServeContent(w, r, name, time.Time{}, strings.NewReader(string(f.body)))
	}
}

// URL is the Web API base, in place of https://slack.com/api.
func (s *Server) URL() string { return s.srv.URL + "/api" }

// Frame sends a raw frame, such as one captured from Slack, on every socket.
func (s *Server) Frame(frame map[string]any) { s.send(frame) }

// Close drops every socket and stops the server.
func (s *Server) Close() {
	s.Disconnect()
	s.srv.CloseClientConnections()
	s.srv.Close()
}

// nextTS hands out increasing timestamps near the wall clock, as Slack does.
func (s *Server) nextTS() string {
	now := time.Now().Add(s.ahead).UnixMicro()
	if now <= s.last {
		now = s.last + 1
	}
	s.last = now
	return fmt.Sprintf("%d.%06d", now/1_000_000, now%1_000_000)
}

// --- what a person does ---

// PostFiles writes a top-level message sharing files as user, as the
// Slack client uploads them, and delivers it on the socket.
func (s *Server) PostFiles(channel, user, text string, files ...string) string {
	s.mu.Lock()
	m := s.add(&Message{Channel: channel, User: user, Text: text, Files: files})
	ev := messageEvent(m)
	s.mu.Unlock()
	s.broadcast(ev)
	return m.TS
}

// PostDescribed is PostFiles (in thread when thread is set) with each file
// as Slack describes it: id, mimetype, url_private and the rest.
func (s *Server) PostDescribed(channel, thread, user, text string, files ...map[string]any) string {
	s.mu.Lock()
	m := &Message{Channel: channel, ThreadTS: thread, User: user, Text: text, Described: map[string]map[string]any{}}
	for _, f := range files {
		id, _ := f["id"].(string)
		m.Files, m.Described[id] = append(m.Files, id), f
	}
	m = s.add(m)
	ev := messageEvent(m)
	s.mu.Unlock()
	s.broadcast(ev)
	return m.TS
}

// Post writes a top-level message as user and delivers it on the socket.
func (s *Server) Post(channel, user, text string) string { return s.Reply(channel, "", user, text) }

// Reply writes a message in a thread (thread "" means top level) as user
// types it.
func (s *Server) Reply(channel, thread, user, text string) string {
	return s.write(&Message{Channel: channel, ThreadTS: thread, User: user, Text: text, Typed: true})
}

// Send is Reply as a program with user's token writes it, elsewhere than
// through this server: nobody typed it, and Posts leaves it out.
func (s *Server) Send(channel, thread, user, text string) string {
	return s.write(&Message{Channel: channel, ThreadTS: thread, User: user, Text: text})
}

func (s *Server) write(m *Message) string {
	s.mu.Lock()
	m = s.add(m)
	ev := messageEvent(m)
	s.mu.Unlock()
	s.broadcast(ev)
	return m.TS
}

// Edit changes a message as its author would, and delivers message_changed.
func (s *Server) Edit(channel, ts, text string) {
	s.mu.Lock()
	m := s.find(channel, ts)
	if m == nil {
		s.mu.Unlock()
		panic("slacktest: Edit of a message that does not exist: " + channel + ":" + ts)
	}
	m.Text, m.Edited, m.EditedTS = text, true, s.nextTS()
	ev := obj{"type": "message", "subtype": "message_changed", "channel": channel, "ts": m.EditedTS, "message": messageJSON(m)}
	s.mu.Unlock()
	s.broadcast(ev)
}

// Delete removes a message as its author would, and delivers
// message_deleted.
func (s *Server) Delete(channel, ts string) {
	s.mu.Lock()
	m := s.find(channel, ts)
	if m == nil {
		s.mu.Unlock()
		panic("slacktest: Delete of a message that does not exist: " + channel + ":" + ts)
	}
	m.Deleted = true
	ev := obj{"type": "message", "subtype": "message_deleted", "channel": channel, "ts": s.nextTS(), "deleted_ts": ts}
	s.mu.Unlock()
	s.broadcast(ev)
}

// ReplyMissed writes a message the socket never delivers (a thread reply,
// or a top-level message when thread is ""), as one made while the client
// was down or reconnecting.
func (s *Server) ReplyMissed(channel, thread, user, text string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.add(&Message{Channel: channel, ThreadTS: thread, User: user, Text: text, Typed: true}).TS
}

// PostAt posts a top-level message with a ts in the past, as a message the
// client missed while it was down. Only valid before any newer message
// exists in the workspace; the socket is not told.
func (s *Server) PostAt(channel, user, text string, at time.Time) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := &Message{Channel: channel, User: user, Text: text, Typed: true, TS: fmt.Sprintf("%d.%06d", at.Unix(), at.Nanosecond()/1000)}
	// Older than everything: keep history ordered by inserting at the front.
	s.messages[channel] = append([]*Message{m}, s.messages[channel]...)
	return m.TS
}

// React adds an emoji as user and delivers reaction_added on the socket.
func (s *Server) React(channel, ts, user, name string) {
	s.mu.Lock()
	m := s.find(channel, ts)
	if m == nil {
		s.mu.Unlock()
		panic("slacktest: React on a message that does not exist: " + channel + ":" + ts)
	}
	addReaction(m, name, user)
	ev := reactionEvent("reaction_added", m, user, name, s.nextTS())
	s.mu.Unlock()
	s.broadcast(ev)
}

// Unreact removes user's emoji and delivers reaction_removed on the socket.
func (s *Server) Unreact(channel, ts, user, name string) {
	s.mu.Lock()
	m := s.find(channel, ts)
	if m == nil || !m.HasReaction(name, user) {
		s.mu.Unlock()
		panic("slacktest: Unreact of a reaction that does not exist: " + channel + ":" + ts + " :" + name + ":")
	}
	removeReaction(m, name, user)
	ev := reactionEvent("reaction_removed", m, user, name, s.nextTS())
	s.mu.Unlock()
	s.broadcast(ev)
}

// UploadAs makes user the poster of every file shared through the Web API,
// as an app's bot is in a user's DM with it, in place of Self.
func (s *Server) UploadAs(user string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.uploader = user
}

// Unreadable makes channel answer conversations.history with
// channel_not_found while it still holds messages, as a closed DM does.
func (s *Server) Unreadable(channel string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.unreadable == nil {
		s.unreadable = map[string]bool{}
	}
	s.unreadable[channel] = true
}

// Disconnect closes every socket, as Slack does now and then.
func (s *Server) Disconnect() {
	s.mu.Lock()
	s.settle()
	all := make([]*socket, 0, len(s.sockets))
	for sock := range s.sockets {
		all = append(all, sock)
	}
	s.sockets = map[*socket]bool{}
	s.mu.Unlock()
	for _, sock := range all {
		_ = sock.conn.CloseNow()
	}
}

// --- what a scenario reads ---

// Message returns one message by address.
func (s *Server) Message(channel, ts string) (Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if m := s.find(channel, ts); m != nil {
		return copyMessage(m), true
	}
	return Message{}, false
}

// Messages lists every message, deleted ones too, in ts order per channel.
func (s *Server) Messages() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Message
	for _, channel := range slicesSortedKeys(s.messages) {
		for _, m := range s.messages[channel] {
			out = append(out, copyMessage(m))
		}
	}
	return out
}

// Posts lists what was posted through the Web API (chat.postMessage and
// uploads) and not deleted.
func (s *Server) Posts() []Message {
	var out []Message
	for _, m := range s.Messages() {
		if m.API && !m.Deleted {
			out = append(out, m)
		}
	}
	return out
}

// Calls lists the Web API requests made to method, or all when method is "".
func (s *Server) Calls(method string) []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []Call
	for _, c := range s.calls {
		if method == "" || c.Method == method {
			out = append(out, c)
		}
	}
	return out
}

// Unknown lists the methods called that the fake does not implement.
func (s *Server) Unknown() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.unknown...)
}

// BadAuth counts requests that did not sign in.
func (s *Server) BadAuth() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.badAuth
}

// --- holds: stop the client at a chosen point ---

// Hold stops the first later call to method whose params match, until
// Release. A nil match matches any call.
type Hold struct {
	method  string
	match   func(url.Values) bool
	used    bool
	reached chan struct{}
	release chan struct{}
	once    sync.Once
}

// Hold registers a hold. Wait on Reached, then act, then Release.
func (s *Server) Hold(method string, match func(url.Values) bool) *Hold {
	h := &Hold{method: method, match: match, reached: make(chan struct{}), release: make(chan struct{})}
	s.mu.Lock()
	s.holds = append(s.holds, h)
	s.mu.Unlock()
	return h
}

// Reached is closed once a call is held.
func (h *Hold) Reached() <-chan struct{} { return h.reached }

// Release lets the held call, and any later one, through.
func (h *Hold) Release() { h.once.Do(func() { close(h.release) }) }

func (s *Server) holdFor(method string, params url.Values) *Hold {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.holds {
		if !h.used && h.method == method && (h.match == nil || h.match(params)) {
			h.used = true
			return h
		}
	}
	return nil
}

// --- Web API ---

func (s *Server) serveAPI(w http.ResponseWriter, r *http.Request) {
	method := r.PathValue("method")
	_ = r.ParseForm()
	params := r.Form
	s.mu.Lock()
	s.calls = append(s.calls, Call{Method: method, Params: params, At: time.Now().Add(s.ahead)})
	if method == "apps.connections.open" {
		ok := s.w.AppToken != "" && r.Header.Get("Authorization") == "Bearer "+s.w.AppToken
		s.mu.Unlock()
		if !ok {
			writeJSON(w, map[string]any{"ok": false, "error": "invalid_auth"})
			return
		}
		s.mu.Lock()
		s.envelopes++
		ticket := fmt.Sprintf("t-%d", s.envelopes)
		if s.tickets == nil {
			s.tickets = map[string]bool{}
		}
		s.tickets[ticket] = true
		s.mu.Unlock()
		writeJSON(w, map[string]any{"ok": true, "url": s.SocketURL() + "?ticket=" + ticket})
		return
	}
	if !s.signed(r, params) {
		s.badAuth++
		s.mu.Unlock()
		writeJSON(w, map[string]any{"ok": false, "error": "invalid_auth"})
		return
	}
	s.mu.Unlock()
	if h := s.holdFor(method, params); h != nil {
		close(h.reached)
		select {
		case <-h.release:
		case <-r.Context().Done():
			return // the client went away while held
		}
	}
	if answer, ok := s.cannedFor(method); ok {
		for key, values := range answer.headers {
			w.Header()[key] = values
		}
		w.WriteHeader(answer.status)
		writeJSON(w, answer.body)
		return
	}
	out, events := s.call(method, params)
	events = append(events, s.answer(method, params, out)...)
	if d := s.deferFor(method, params); d != nil {
		d.keep(events)
	} else {
		for _, ev := range events {
			s.broadcast(ev)
		}
	}
	if s.loseFor(method, params) {
		// Processed, then the connection dies: the client never learns the
		// answer, the case an idempotent sender must survive.
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				conn.Close()
				return
			}
		}
		panic(http.ErrAbortHandler)
	}
	writeJSON(w, out)
}

// Deferred holds back the socket events of one call until Send, so the
// client has the call's answer before the socket tells it what happened:
// Slack's event for a post can come after the post's response.
type Deferred struct {
	s      *Server
	method string
	match  func(url.Values) bool
	used   bool
	sent   bool
	events []obj
}

// Defer registers a Deferred for the first later call to method whose params
// match. A nil match matches any call.
func (s *Server) Defer(method string, match func(url.Values) bool) *Deferred {
	d := &Deferred{s: s, method: method, match: match}
	s.mu.Lock()
	s.defers = append(s.defers, d)
	s.mu.Unlock()
	return d
}

func (s *Server) deferFor(method string, params url.Values) *Deferred {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.defers {
		if !d.used && d.method == method && (d.match == nil || d.match(params)) {
			d.used = true
			return d
		}
	}
	return nil
}

func (d *Deferred) keep(events []obj) {
	d.s.mu.Lock()
	defer d.s.mu.Unlock()
	if !d.sent {
		d.events = append(d.events, events...)
		return
	}
	go func() {
		for _, ev := range events {
			d.s.broadcast(ev)
		}
	}()
}

// Send delivers the held events, and any later ones at once.
func (d *Deferred) Send() {
	d.s.mu.Lock()
	events := d.events
	d.events, d.sent = nil, true
	d.s.mu.Unlock()
	for _, ev := range events {
		d.s.broadcast(ev)
	}
}

// Lose makes the fake process the next matching call and then drop the
// connection without an answer, once. A nil match matches any call.
func (s *Server) Lose(method string, match func(url.Values) bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.losses = append(s.losses, &Hold{method: method, match: match})
}

func (s *Server) loseFor(method string, params url.Values) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, h := range s.losses {
		if !h.used && h.method == method && (h.match == nil || h.match(params)) {
			h.used = true
			return true
		}
	}
	return false
}

type obj = map[string]any

func fail(code string) obj { return obj{"ok": false, "error": code} }

// call answers one method and returns the socket events it causes.
func (s *Server) call(method string, p url.Values) (obj, []obj) {
	s.mu.Lock()
	fn := s.methods[method]
	s.mu.Unlock()
	if fn != nil {
		return fn(p), nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch method {
	case "auth.test":
		return obj{"ok": true, "user_id": s.w.Self, "user": s.name(s.w.Self), "team": s.w.Team, "team_id": s.w.TeamID,
			"url": "https://" + s.w.Team + ".slack.com/"}, nil
	case "conversations.history":
		return s.history(p), nil
	case "conversations.replies":
		return s.replies(p), nil
	case "conversations.open":
		if p.Get("users") == s.w.Self {
			return obj{"ok": true, "channel": obj{"id": s.w.SelfDM}}, nil
		}
		return obj{"ok": true, "channel": obj{"id": "D" + strings.TrimPrefix(p.Get("users"), "U")}}, nil
	case "conversations.info":
		id := p.Get("channel")
		return obj{"ok": true, "channel": obj{"id": id, "name": strings.ToLower(id), "is_im": strings.HasPrefix(id, "D"), "is_member": true,
			"is_shared": slices.Contains(s.w.Shared, id), "is_ext_shared": slices.Contains(s.w.Shared, id)}}, nil
	case "users.info":
		id := p.Get("user")
		name := s.name(id)
		return obj{"ok": true, "user": obj{"id": id, "name": name, "real_name": name,
			"profile": obj{"display_name": name, "real_name": name}}}, nil
	case "users.list":
		return obj{"ok": true, "members": []obj{}, "response_metadata": obj{"next_cursor": ""}}, nil
	case "conversations.list":
		return obj{"ok": true, "channels": []obj{}, "response_metadata": obj{"next_cursor": ""}}, nil
	case "users.conversations":
		// Self is in every conversation that has a message.
		channels := []obj{}
		for _, id := range slicesSortedKeys(s.messages) {
			if strings.HasPrefix(id, "D") == strings.Contains(p.Get("types"), "im") {
				channels = append(channels, obj{"id": id})
			}
		}
		return obj{"ok": true, "channels": channels, "response_metadata": obj{"next_cursor": ""}}, nil
	case "search.messages":
		return s.search(p, nil), nil
	case "assistant.search.context":
		return obj{"ok": true, "results": obj{"messages": []obj{}}, "response_metadata": obj{"next_cursor": ""}}, nil
	case "chat.getPermalink":
		return obj{"ok": true, "permalink": s.permalink(p.Get("channel"), p.Get("message_ts"))}, nil
	case "chat.postMessage":
		return s.postMessage(p)
	case "chat.update":
		m := s.find(p.Get("channel"), p.Get("ts"))
		if m == nil || m.Deleted {
			return fail("message_not_found"), nil
		}
		m.Text, m.Edited = p.Get("text"), true
		if p.Get("parse") != "none" {
			// As Slack does: chat.update parses as a client unless told not to,
			// and a link's < > arrive escaped, as dead text.
			m.Text = strings.NewReplacer("<", "&lt;", ">", "&gt;").Replace(m.Text)
		}
		if p.Has("blocks") {
			m.Blocks = p.Get("blocks")
		}
		if p.Has("file_ids") {
			// As Slack does: the listed files become the message's files.
			m.Files = nil
			_ = json.Unmarshal([]byte(p.Get("file_ids")), &m.Files)
		}
		return obj{"ok": true, "channel": m.Channel, "ts": m.TS, "text": m.Text},
			[]obj{{"type": "message", "subtype": "message_changed", "channel": m.Channel, "ts": s.nextTS(),
				"message": messageJSON(m)}}
	case "chat.delete":
		m := s.find(p.Get("channel"), p.Get("ts"))
		if m == nil || m.Deleted {
			return fail("message_not_found"), nil
		}
		m.Deleted = true
		return obj{"ok": true, "channel": m.Channel, "ts": m.TS},
			[]obj{{"type": "message", "subtype": "message_deleted", "channel": m.Channel, "ts": s.nextTS(), "deleted_ts": m.TS}}
	case "reactions.add", "reactions.remove":
		m := s.find(p.Get("channel"), p.Get("timestamp"))
		if m == nil || m.Deleted {
			return fail("message_not_found"), nil
		}
		name := p.Get("name")
		if method == "reactions.add" {
			if m.HasReaction(name, s.w.Self) {
				return fail("already_reacted"), nil
			}
			addReaction(m, name, s.w.Self)
			return obj{"ok": true}, []obj{reactionEvent("reaction_added", m, s.w.Self, name, s.nextTS())}
		}
		if !m.HasReaction(name, s.w.Self) {
			return fail("no_reaction"), nil
		}
		removeReaction(m, name, s.w.Self)
		return obj{"ok": true}, []obj{reactionEvent("reaction_removed", m, s.w.Self, name, s.nextTS())}
	case "files.getUploadURLExternal":
		id := fmt.Sprintf("F%d", len(s.calls))
		return obj{"ok": true, "upload_url": s.srv.URL + "/upload/" + id, "file_id": id}, nil
	case "files.completeUploadExternal":
		var files []obj
		_ = json.Unmarshal([]byte(p.Get("files")), &files)
		channel := p.Get("channel_id")
		if channel == "" {
			// Completed unshared: no message until an edit attaches it.
			out := make([]obj, 0, len(files))
			for _, f := range files {
				out = append(out, obj{"id": f["id"]})
			}
			return obj{"ok": true, "files": out}, nil
		}
		// Slack stores the blocks' words as the text of a blocks-only share.
		m := s.add(&Message{Channel: channel, ThreadTS: p.Get("thread_ts"), User: cmp.Or(s.uploader, s.w.Self),
			Text: cmp.Or(p.Get("initial_comment"), blocksWords(p.Get("blocks"))), Blocks: p.Get("blocks"), API: true})
		out := make([]obj, 0, len(files))
		for _, f := range files {
			id, _ := f["id"].(string)
			m.Files = append(m.Files, id)
			// Slack links the file, not the message that shares it.
			out = append(out, obj{"id": f["id"], "permalink": "https://" + s.w.Team + ".slack.com/files/" + s.w.Self + "/" + id})
		}
		return obj{"ok": true, "files": out}, []obj{messageEvent(m)}
	case "files.delete":
		id := p.Get("file")
		for _, ms := range s.messages {
			for _, m := range ms {
				m.Files = slices.DeleteFunc(m.Files, func(f string) bool { return f == id })
			}
		}
		return obj{"ok": true}, nil
	case "files.info":
		// A shared file names the message that carries it, per conversation.
		id := p.Get("file")
		for channel, ms := range s.messages {
			for _, m := range ms {
				if slices.Contains(m.Files, id) {
					shares := obj{channel: []obj{{"ts": m.TS}}}
					file := obj{"id": id, "name": id}
					maps.Copy(file, m.Described[id])
					file["shares"] = obj{"public": shares}
					return obj{"ok": true, "file": file}, nil
				}
			}
		}
		return fail("file_not_found"), nil
	case "conversations.mark":
		return obj{"ok": true}, nil
	case "chat.postEphemeral", "chat.scheduleMessage":
		return obj{"ok": true}, nil
	}
	s.unknown = append(s.unknown, method)
	return fail("unknown_method"), nil
}

func (s *Server) postMessage(p url.Values) (obj, []obj) {
	channel := p.Get("channel")
	if channel == "" {
		return fail("channel_not_found"), nil
	}
	if channel == s.w.Self {
		channel = s.w.SelfDM // a post to a user id lands in the DM with them
	} else if strings.HasPrefix(channel, "U") {
		channel = "D" + strings.TrimPrefix(channel, "U")
	}
	thread := p.Get("thread_ts")
	if thread != "" {
		parent := s.find(channel, thread)
		if parent == nil || parent.Deleted {
			return fail("thread_not_found"), nil
		}
		if parent.IsReply() {
			thread = parent.ThreadTS
		}
	}
	m := s.add(&Message{Channel: channel, ThreadTS: thread, User: s.w.Self, Text: p.Get("text"),
		Blocks: p.Get("blocks"), API: true, Broadcast: thread != "" && p.Get("reply_broadcast") == "true"})
	return obj{"ok": true, "channel": channel, "ts": m.TS, "message": messageJSON(m)}, []obj{messageEvent(m)}
}

// Method answers method with fn in place of the built-in answer, or adds a
// method the fake does not know. fn runs without the server's lock, so it
// may read Messages.
func (s *Server) Method(method string, fn func(params url.Values) map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.methods == nil {
		s.methods = map[string]func(url.Values) map[string]any{}
	}
	s.methods[method] = fn
}

// signed reports whether r signed in: Workspace.Auth when set, else the
// token as a bearer header or (on API calls) in the form.
func (s *Server) signed(r *http.Request, form url.Values) bool {
	if s.w.Auth != nil {
		return s.w.Auth(r, form)
	}
	if r.Header.Get("Authorization") == "Bearer "+s.w.Token {
		return true
	}
	return form != nil && form.Get("token") == s.w.Token
}

// AnswerFunc answers a successful call as other users would: params are the
// call's, resp is the server's response to it. The messages it returns are
// written (TS and ParentUser are set by the server) and delivered on the
// socket after the call's own events.
type AnswerFunc func(params url.Values, resp map[string]any) []Message

// Answer runs fn after every successful call to method: an assistant that
// replies in a thread it was asked in, a bot that reacts to a post.
func (s *Server) Answer(method string, fn AnswerFunc) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hooks == nil {
		s.hooks = map[string][]AnswerFunc{}
	}
	s.hooks[method] = append(s.hooks[method], fn)
}

// answer runs method's AnswerFuncs and returns the events of what they wrote.
func (s *Server) answer(method string, params url.Values, resp obj) []obj {
	if ok, _ := resp["ok"].(bool); !ok {
		return nil
	}
	s.mu.Lock()
	hooks := slices.Clone(s.hooks[method])
	s.mu.Unlock()
	var events []obj
	for _, fn := range hooks {
		for _, m := range fn(params, resp) {
			s.mu.Lock()
			added := s.add(&m)
			events = append(events, messageEvent(added))
			s.mu.Unlock()
		}
	}
	return events
}

// Advance moves the server's clock, and the timestamps it hands out, by d:
// pair it with a test clock the code under test runs on.
func (s *Server) Advance(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ahead += d
}

// name is what users.info calls user.
func (s *Server) name(user string) string { return cmp.Or(s.names[user], strings.ToLower(user)) }

func (s *Server) add(m *Message) *Message {
	m.TS = s.nextTS()
	if m.ThreadTS != "" && m.ThreadTS != m.TS {
		if parent := s.find(m.Channel, m.ThreadTS); parent != nil {
			m.ParentUser = parent.User
		}
	}
	s.messages[m.Channel] = append(s.messages[m.Channel], m)
	return m
}

func (s *Server) find(channel, ts string) *Message {
	for _, m := range s.messages[channel] {
		if m.TS == ts {
			return m
		}
	}
	return nil
}

// thread is a parent and its replies, live ones only.
func (s *Server) thread(parent *Message) []*Message {
	out := []*Message{parent}
	for _, m := range s.messages[parent.Channel] {
		if m.ThreadTS == parent.TS && m.TS != parent.TS && !m.Deleted {
			out = append(out, m)
		}
	}
	return out
}

func (s *Server) messageJSONWithThread(m *Message) obj {
	out := messageJSON(m)
	if m.IsReply() {
		return out
	}
	if replies := s.thread(m)[1:]; len(replies) > 0 {
		out["thread_ts"] = m.TS
		out["reply_count"] = len(replies)
		out["latest_reply"] = replies[len(replies)-1].TS
	}
	return out
}

func tsAfter(a, b string) bool {
	an, _ := strconv.ParseFloat(a, 64)
	bn, _ := strconv.ParseFloat(b, 64)
	return an > bn
}

// window keeps messages inside oldest/latest, as Slack's paging params mean.
func window(ts string, p url.Values) bool {
	inclusive := p.Get("inclusive") == "true" || p.Get("inclusive") == "1"
	if oldest := p.Get("oldest"); oldest != "" {
		if !tsAfter(ts, oldest) && !(inclusive && ts == oldest) {
			return false
		}
	}
	if latest := p.Get("latest"); latest != "" {
		if tsAfter(ts, latest) || (!inclusive && ts == latest) {
			return false
		}
	}
	return true
}

// page cuts one page by limit; the cursor is an offset.
func page[T any](all []T, p url.Values) ([]T, string) {
	limit, _ := strconv.Atoi(p.Get("limit"))
	if limit <= 0 {
		limit = 100
	}
	start, _ := strconv.Atoi(p.Get("cursor"))
	start = min(start, len(all))
	end := min(start+limit, len(all))
	next := ""
	if end < len(all) {
		next = strconv.Itoa(end)
	}
	return all[start:end], next
}

func (s *Server) history(p url.Values) obj {
	if s.unreadable[p.Get("channel")] {
		return fail("channel_not_found")
	}
	var all []obj
	list := s.messages[p.Get("channel")]
	for i := len(list) - 1; i >= 0; i-- { // newest first, as Slack pages
		m := list[i]
		if m.Deleted || m.IsReply() && !m.Broadcast || !window(m.TS, p) {
			continue
		}
		all = append(all, s.messageJSONWithThread(m))
	}
	got, next := page(all, p)
	return obj{"ok": true, "messages": nonNil(got), "has_more": next != "", "response_metadata": obj{"next_cursor": next}}
}

func (s *Server) replies(p url.Values) obj {
	anchor := s.find(p.Get("channel"), p.Get("ts"))
	if anchor == nil || anchor.Deleted {
		return fail("thread_not_found")
	}
	if anchor.IsReply() {
		// Slack answers a reply's ts with that reply alone.
		return obj{"ok": true, "messages": []obj{messageJSON(anchor)}, "has_more": false,
			"response_metadata": obj{"next_cursor": ""}}
	}
	all := []obj{s.messageJSONWithThread(anchor)} // the parent always comes first
	for _, m := range s.thread(anchor)[1:] {
		if window(m.TS, p) {
			all = append(all, messageJSON(m))
		}
	}
	got, next := page(all, p)
	return obj{"ok": true, "messages": nonNil(got), "has_more": next != "", "response_metadata": obj{"next_cursor": next}}
}

// --- Socket Mode ---

// SocketURL is the websocket apps.connections.open hands out, without the
// one-use ticket it adds: a dial to it needs Workspace.Auth to let it in.
func (s *Server) SocketURL() string { return "ws" + strings.TrimPrefix(s.srv.URL, "http") + "/socket" }

func (s *Server) serveSocket(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	ticket := r.URL.Query().Get("ticket")
	issued := s.tickets[ticket]
	delete(s.tickets, ticket)
	s.mu.Unlock()
	if s.w.Auth != nil && !s.w.Auth(r, nil) || s.w.Auth == nil && !issued {
		s.mu.Lock()
		s.badAuth++
		s.mu.Unlock()
		http.Error(w, "invalid_auth", http.StatusUnauthorized)
		return
	}
	s.mu.Lock()
	s.accepting++
	s.mu.Unlock()
	// Any Origin may dial: Slack clients send their own (slack-go's
	// socketmode sends https://api.slack.com), and the ticket is the check.
	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	sock := &socket{conn: conn}
	if err == nil {
		// hello first, as Slack sends it: the socket joins broadcasts after.
		_ = sock.write(r.Context(), obj{"type": "hello", "num_connections": 1})
	}
	s.mu.Lock()
	s.accepting--
	if err == nil {
		s.sockets[sock] = true
	}
	s.settled.Broadcast()
	s.mu.Unlock()
	if err != nil {
		return
	}
	// Reading answers the client's pings; it ends when either side closes.
	for {
		if _, _, err := conn.Read(r.Context()); err != nil {
			break
		}
	}
	s.mu.Lock()
	delete(s.sockets, sock)
	s.mu.Unlock()
}

func (sock *socket) write(ctx context.Context, frame any) error {
	raw, err := json.Marshal(frame)
	if err != nil {
		return err
	}
	sock.mu.Lock()
	defer sock.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return sock.conn.Write(ctx, websocket.MessageText, raw)
}

// settle waits, with s.mu held, until no socket is mid-handshake; clients
// reconnect with a backoff, so a waiter is not starved.
func (s *Server) settle() {
	for s.accepting > 0 {
		s.settled.Wait()
	}
}

// broadcast sends an event on every socket, in a Socket Mode envelope or
// as Workspace.Frame shapes it.
func (s *Server) broadcast(ev obj) { s.send(s.frame(ev)) }

func (s *Server) frame(ev obj) any {
	if s.w.Frame != nil {
		return s.w.Frame(ev)
	}
	s.mu.Lock()
	s.envelopes++
	id := fmt.Sprintf("env-%d", s.envelopes)
	s.mu.Unlock()
	return obj{"envelope_id": id, "type": "events_api", "accepts_response_payload": false,
		"payload": obj{"type": "event_callback", "team_id": s.w.TeamID, "event": ev}}
}

func (s *Server) send(frame any) {
	s.mu.Lock()
	s.settle()
	all := make([]*socket, 0, len(s.sockets))
	for sock := range s.sockets {
		all = append(all, sock)
	}
	s.mu.Unlock()
	for _, sock := range all {
		_ = sock.write(context.Background(), frame)
	}
}

// --- JSON shapes ---

func messageJSON(m *Message) obj {
	out := obj{"type": "message", "ts": m.TS, "user": m.User, "text": m.Text}
	if m.ThreadTS != "" {
		out["thread_ts"] = m.ThreadTS
	}
	if m.ParentUser != "" {
		out["parent_user_id"] = m.ParentUser
	}
	if m.Typed {
		out["client_msg_id"] = "typed-" + m.TS
		if m.Blocks == "" {
			text := obj{"type": "rich_text_section", "elements": []obj{{"type": "text", "text": m.Text}}}
			out["blocks"] = []obj{{"type": "rich_text", "elements": []obj{text}}}
		}
	}
	if m.Blocks != "" {
		var blocks []any
		if json.Unmarshal([]byte(m.Blocks), &blocks) == nil {
			out["blocks"] = blocks
		}
	}
	if len(m.Reactions) > 0 {
		out["reactions"] = copyMessage(m).Reactions // encoded after the lock
	}
	if m.Broadcast {
		out["subtype"] = "thread_broadcast"
	}
	if m.AI != nil {
		out["subtype"], out["ai_context"] = "ai", m.AI
	}
	if m.Edited {
		out["edited"] = obj{"user": m.User, "ts": m.EditedTS}
	}
	if len(m.Files) > 0 {
		files := make([]obj, 0, len(m.Files))
		for _, id := range m.Files {
			if d, ok := m.Described[id]; ok {
				files = append(files, obj(d))
				continue
			}
			files = append(files, obj{"id": id})
		}
		out["files"] = files
	}
	return out
}

// blocksWords is the mrkdwn of section and context blocks, in order.
func blocksWords(raw string) string {
	var blocks []struct {
		Text     struct{ Text string }   `json:"text"`
		Elements []struct{ Text string } `json:"elements"`
	}
	_ = json.Unmarshal([]byte(raw), &blocks)
	var words []string
	for _, b := range blocks {
		if b.Text.Text != "" {
			words = append(words, b.Text.Text)
		}
		for _, e := range b.Elements {
			if e.Text != "" {
				words = append(words, e.Text)
			}
		}
	}
	return strings.Join(words, " ")
}

func messageEvent(m *Message) obj {
	ev := messageJSON(m)
	// The real socket sends no parent_user_id on thread replies; only
	// conversations.replies has it. Faking it would hide a bug.
	delete(ev, "parent_user_id")
	// A message that shares files arrives as subtype file_share on the
	// socket; history and replies leave it out, as Slack does.
	if len(m.Files) > 0 {
		ev["subtype"] = "file_share"
	}
	ev["channel"] = m.Channel
	ev["event_ts"] = m.TS
	return ev
}

// reactionEvent is a reaction frame. event_ts is when the reaction happened,
// as Slack sends it; the message's own ts is in item.
func reactionEvent(kind string, m *Message, user, name, at string) obj {
	return obj{"type": kind, "user": user, "reaction": name, "item_user": m.User, "event_ts": at,
		"item": obj{"type": "message", "channel": m.Channel, "ts": m.TS}}
}

func addReaction(m *Message, name, user string) {
	for i := range m.Reactions {
		if m.Reactions[i].Name == name {
			if !slices.Contains(m.Reactions[i].Users, user) {
				m.Reactions[i].Users = append(m.Reactions[i].Users, user)
				m.Reactions[i].Count++
			}
			return
		}
	}
	m.Reactions = append(m.Reactions, Reaction{Name: name, Users: []string{user}, Count: 1})
}

func removeReaction(m *Message, name, user string) {
	for i := range m.Reactions {
		if m.Reactions[i].Name != name {
			continue
		}
		m.Reactions[i].Users = slices.DeleteFunc(m.Reactions[i].Users, func(u string) bool { return u == user })
		m.Reactions[i].Count = len(m.Reactions[i].Users)
		if m.Reactions[i].Count == 0 {
			m.Reactions = slices.Delete(m.Reactions, i, i+1)
		}
		return
	}
}

func copyMessage(m *Message) Message {
	out := *m
	out.Files = slices.Clone(m.Files)
	out.Reactions = nil
	for _, r := range m.Reactions {
		out.Reactions = append(out.Reactions, Reaction{Name: r.Name, Users: append([]string(nil), r.Users...), Count: r.Count})
	}
	return out
}

// Search answers search.messages over the messages shown reports, all when nil:
// a Method can hide some, as Slack does before it has indexed them. It knows
// words, after:<day> and before:<day>, and lists the newest first.
func (s *Server) Search(params url.Values, shown func(Message) bool) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.search(params, shown)
}

func (s *Server) search(p url.Values, shown func(Message) bool) obj {
	lo, hi, words := "", "", []string{}
	for _, w := range strings.Fields(p.Get("query")) {
		if day, ok := strings.CutPrefix(w, "after:"); ok {
			lo = day
		} else if day, ok := strings.CutPrefix(w, "before:"); ok {
			hi = day
		} else {
			words = append(words, strings.ToLower(w))
		}
	}
	var hits []*Message
	for _, channel := range s.messages {
		for _, m := range channel {
			sec, _ := strconv.ParseFloat(m.TS, 64)
			day, text := time.Unix(int64(sec), 0).UTC().Format(time.DateOnly), strings.ToLower(m.Text)
			if m.Deleted || day <= lo || hi != "" && day >= hi || shown != nil && !shown(copyMessage(m)) ||
				slices.ContainsFunc(words, func(w string) bool { return !strings.Contains(text, w) }) {
				continue
			}
			hits = append(hits, m)
		}
	}
	slices.SortFunc(hits, func(a, b *Message) int { return strings.Compare(b.TS, a.TS) })
	size, _ := strconv.Atoi(p.Get("count"))
	size = min(cmp.Or(max(size, 0), 20), 100)
	page, _ := strconv.Atoi(p.Get("page"))
	page = max(page, 1)
	matches := []obj{}
	if at := (page - 1) * size; page <= 100 && at < len(hits) { // Slack shows no page past the 100th
		for _, m := range hits[at:min(at+size, len(hits))] {
			link := s.permalink(m.Channel, m.TS)
			if m.ThreadTS != "" {
				link += "?thread_ts=" + m.ThreadTS
			}
			matches = append(matches, obj{"ts": m.TS, "user": m.User, "text": m.Text, "permalink": link, "channel": obj{"id": m.Channel}})
		}
	}
	return obj{"ok": true, "messages": obj{"total": len(hits), "paging": obj{"count": size, "page": page, "pages": (len(hits) + size - 1) / size}, "matches": matches}}
}

func (s *Server) permalink(channel, ts string) string {
	return "https://" + s.w.Team + ".slack.com/archives/" + channel + "/p" + strings.ReplaceAll(ts, ".", "")
}

func nonNil(v []obj) []obj {
	if v == nil {
		return []obj{}
	}
	return v
}

func slicesSortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

// canned is an HTTP answer that makes no change to the fake workspace.
type canned struct {
	status  int
	headers http.Header
	body    any
}

// ReplyNext answers one method call without processing it. This models a
// definite Slack refusal or a rate-limit response at the HTTP boundary.
func (s *Server) ReplyNext(method string, status int, headers http.Header, body any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.canned == nil {
		s.canned = map[string][]canned{}
	}
	s.canned[method] = append(s.canned[method], canned{status, headers.Clone(), body})
}

func (s *Server) cannedFor(method string) (canned, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	answers := s.canned[method]
	if len(answers) == 0 {
		return canned{}, false
	}
	s.canned[method] = answers[1:]
	return answers[0], true
}
