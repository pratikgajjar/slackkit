// Package stream keeps a live Slack event connection: it dials (Socket Mode
// or a socket that sends bare events), acknowledges Socket Mode envelopes,
// pings, tells a quiet night from a deaf socket, and reconnects with
// backoff. What happens on each connection (catching up on what was missed)
// and with each frame is the caller's Handler.
//
// A socket can stop delivering events while it still answers pings. The
// stream notes when it last delivered a message or reaction; once it has
// been quiet for longer than its stale-after time (WithTimings) it asks a
// GapSource whether the workspace moved meanwhile, and only then reconnects.
package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
)

// MaxFrameBytes is the largest frame read from a socket.
const MaxFrameBytes = 4 << 20

// SweepGrace is how old a message must be before Gaps, which a caller's
// periodic sweep over history asks, counts it as missed by the socket: a frame can trail the gap source by a moment.
const SweepGrace = 30 * time.Second

// Conn is one open connection.
type Conn struct {
	*websocket.Conn
	// As is who the connection signed in as, for logs.
	As string
	// SocketMode: frames arrive in envelopes that must be acknowledged.
	SocketMode bool
}

// Dialer opens a connection.
type Dialer interface {
	Dial(ctx context.Context) (Conn, error)
}

// DialerFunc adapts a function to Dialer.
type DialerFunc func(ctx context.Context) (Conn, error)

func (f DialerFunc) Dial(ctx context.Context) (Conn, error) { return f(ctx) }

// GapSource says when each conversation last changed: conversation id to
// the ts of its newest message.
type GapSource interface {
	Latest(ctx context.Context) (map[string]string, error)
}

// GapFunc adapts a function to GapSource.
type GapFunc func(ctx context.Context) (map[string]string, error)

func (f GapFunc) Latest(ctx context.Context) (map[string]string, error) { return f(ctx) }

// Handler is what the stream does on each connection.
type Handler interface {
	// Connected runs once per connection, before any frame is read: catch
	// up there. An error drops the connection. stop, when not nil, runs
	// when the connection ends, error or not.
	Connected(ctx context.Context, c Conn) (stop func(), err error)
	// Frame gets each event, unwrapped from its Socket Mode envelope and
	// already acknowledged. An error drops the connection, so the next one's
	// catch-up reads a top-level message again; a reply, a reaction or
	// another event is not sent again.
	// Frames come one at a time, and a pong is read only between them: one
	// still running a pong timeout after a ping loses the connection, so
	// hand slow work to a goroutine or queue of your own.
	Frame(ctx context.Context, raw []byte) error
	// Disconnected is told why a connection ended, before the backoff.
	Disconnected(err error, retryIn time.Duration)
}

// DialSocket opens a Socket Mode websocket URL (from apps.connections.open).
func DialSocket(ctx context.Context, wsURL string) (Conn, error) {
	conn, _, err := websocket.Dial(ctx, wsURL, nil)
	if err != nil {
		return Conn{}, err
	}
	conn.SetReadLimit(MaxFrameBytes)
	return Conn{Conn: conn, As: "app", SocketMode: true}, nil
}

// Click is one press of a button in a message: who, on which message, which
// button (its action_id), and when (action_ts, unique per press).
type Click struct{ User, Channel, TS, Action, At string }

// Stream keeps one connection open at a time. Use New.
type Stream struct {
	dial   Dialer
	gaps   GapSource
	log    *slog.Logger
	now    func() time.Time
	ticker func(time.Duration) (<-chan time.Time, func())
	sleep  func(context.Context, time.Duration) error
	clicks func(ctx context.Context, c Click)

	pingEvery, pingTimeout time.Duration
	// staleAfter is how long the socket may deliver nothing before it is
	// suspected dead. A pong proves the connection is open, not that Slack
	// still sends on it.
	staleAfter time.Duration

	// lastFrame is when the socket last delivered a message or reaction, or
	// the last baseline reset, in epoch milliseconds.
	lastFrame atomic.Int64
	// stallCounts is the manifest the latest catch-up covered: a fresh
	// socket must not reconnect for a change its predecessor recovered.
	stallMu     sync.Mutex
	stallCounts map[string]string
	// live is the newest message ts the socket delivered per conversation.
	liveMu sync.Mutex
	live   map[string]string
}

// Option configures a Stream.
type Option func(*Stream)

// WithLogger logs disconnects, stalls and a shared Socket Mode app.
func WithLogger(l *slog.Logger) Option {
	return func(s *Stream) {
		if l != nil {
			s.log = l
		}
	}
}

// WithClock replaces the wall clock: now, a ticker (its channel and stop),
// and the wait between reconnects.
func WithClock(now func() time.Time, ticker func(time.Duration) (<-chan time.Time, func()), sleep func(context.Context, time.Duration) error) Option {
	return func(s *Stream) { s.now, s.ticker, s.sleep = now, ticker, sleep }
}

// WithTimings sets how often to ping, how long a pong may take, and how
// long a socket may deliver nothing before the GapSource is asked.
// Defaults: 30 s, 15 s, 12 min.
func WithTimings(pingEvery, pingTimeout, staleAfter time.Duration) Option {
	return func(s *Stream) { s.pingEvery, s.pingTimeout, s.staleAfter = pingEvery, pingTimeout, staleAfter }
}

// WithClicks hears button presses (Socket Mode interactive frames).
func WithClicks(f func(ctx context.Context, c Click)) Option {
	return func(s *Stream) { s.clicks = f }
}

// New builds a stream. gaps tells a deaf socket from a quiet one; nil turns
// that check off, and only a failed ping or read then ends a connection.
func New(d Dialer, gaps GapSource, opts ...Option) *Stream {
	s := &Stream{
		dial: d, gaps: gaps,
		log: slog.New(slog.DiscardHandler),
		now: time.Now,
		ticker: func(d time.Duration) (<-chan time.Time, func()) {
			t := time.NewTicker(d)
			return t.C, t.Stop
		},
		sleep: func(ctx context.Context, d time.Duration) error {
			t := time.NewTimer(d)
			defer t.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-t.C:
				return nil
			}
		},
		pingEvery: 30 * time.Second, pingTimeout: 15 * time.Second, staleAfter: 12 * time.Minute,
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Run keeps a connection open until ctx ends, reconnecting with a backoff
// from one second to one minute. The backoff resets once a connection's
// Connected succeeds: one that fails every time must not redial each second.
func (s *Stream) Run(ctx context.Context, h Handler) error {
	backoff := time.Second
	for ctx.Err() == nil {
		err := s.connectOnce(ctx, h, func() { backoff = time.Second })
		if ctx.Err() != nil {
			return ctx.Err()
		}
		h.Disconnected(err, backoff)
		s.log.Warn("stream.disconnected", "error", err, "retryInS", backoff.Seconds())
		if err := s.sleep(ctx, backoff); err != nil {
			return err
		}
		backoff = min(backoff*2, time.Minute)
	}
	return ctx.Err()
}

func (s *Stream) connectOnce(ctx context.Context, h Handler, connected func()) error {
	conn, err := s.dial.Dial(ctx)
	if err != nil {
		return err
	}
	defer conn.CloseNow()
	s.Recovered(nil)
	stop, err := h.Connected(ctx, conn)
	if stop != nil {
		defer stop()
	}
	if err != nil {
		return err
	}
	connected()
	beat, stopBeat := context.WithCancel(ctx)
	defer stopBeat()
	go s.heartbeat(beat, conn)
	return s.read(ctx, conn, h)
}

func (s *Stream) read(ctx context.Context, conn Conn, h Handler) error {
	for {
		// The reader stays open through quiet periods; the heartbeat closes
		// the socket when a pong fails or the socket went deaf.
		_, raw, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("stream read: %w", err)
		}
		if conn.SocketMode {
			if raw, err = s.unwrap(ctx, conn, raw); err != nil {
				return err
			}
			if raw == nil {
				continue
			}
		}
		var head struct {
			Type, TS, Subtype string
			ThreadTS          string          `json:"thread_ts"`
			Channel           json.RawMessage // an id, or an object on some events
		}
		if json.Unmarshal(raw, &head) != nil || head.Type == "" {
			continue
		}
		// Only real events count as hearing: Slack keeps sending presence
		// and keepalive frames on a socket that stopped delivering messages.
		switch head.Type {
		case "message", "reaction_added", "reaction_removed":
			s.noteFrame(s.now())
		}
		// Gaps compares the live mark with the newest top-level message, so
		// a reply or an edit must not move it past a post the socket dropped.
		if head.Type == "message" && Listed(head.TS, head.ThreadTS, head.Subtype) {
			var channel string
			_ = json.Unmarshal(head.Channel, &channel)
			s.MarkLive(channel, head.TS)
		}
		if err := h.Frame(ctx, raw); err != nil {
			return err
		}
	}
}

// socketEnvelope is a Socket Mode frame: an event wrapped for acknowledgement.
type socketEnvelope struct {
	Type           string `json:"type"`
	EnvelopeID     string `json:"envelope_id"`
	Reason         string `json:"reason"`
	NumConnections int    `json:"num_connections"`
	Payload        struct {
		Event json.RawMessage `json:"event"`
		// An interactive frame: a click on a button in a message.
		Type    string              `json:"type"`
		User    struct{ ID string } `json:"user"`
		Channel struct{ ID string } `json:"channel"`
		Message struct{ TS string } `json:"message"`
		Actions []struct {
			ActionID string `json:"action_id"`
			ActionTS string `json:"action_ts"`
		} `json:"actions"`
	} `json:"payload"`
}

// unwrap acknowledges a Socket Mode frame and returns the event inside it,
// as a bare event. Slack spreads events over every open
// connection of the app, so a second one takes some of them.
func (s *Stream) unwrap(ctx context.Context, conn Conn, raw []byte) ([]byte, error) {
	var env socketEnvelope
	if json.Unmarshal(raw, &env) != nil {
		return nil, nil
	}
	if env.EnvelopeID != "" {
		// Acknowledged on receipt: a failed handler drops the connection and
		// the next connection's catch-up reads a top-level message again.
		ack, _ := json.Marshal(map[string]string{"envelope_id": env.EnvelopeID})
		if err := conn.Write(ctx, websocket.MessageText, ack); err != nil {
			return nil, fmt.Errorf("socket mode ack: %w", err)
		}
	}
	switch env.Type {
	case "events_api":
		return env.Payload.Event, nil
	case "interactive":
		if env.Payload.Type == "block_actions" && s.clicks != nil {
			for _, a := range env.Payload.Actions {
				s.clicks(ctx, Click{User: env.Payload.User.ID, Channel: env.Payload.Channel.ID, TS: env.Payload.Message.TS, Action: a.ActionID, At: a.ActionTS})
			}
		}
		if env.Payload.Type != "block_actions" || s.clicks == nil {
			s.log.Warn("stream.dropped", "type", env.Type, "payload", env.Payload.Type)
		}
	case "slash_commands":
		s.log.Warn("stream.dropped", "type", env.Type)
	case "disconnect":
		return nil, fmt.Errorf("socket mode: Slack asked for a new connection (%s)", env.Reason)
	case "hello":
		if env.NumConnections > 1 {
			s.log.Warn("stream.socket_shared", "connections", env.NumConnections, "note", "another client holds this app's socket and receives some of its events")
		}
	}
	return nil, nil
}

func (s *Stream) heartbeat(ctx context.Context, conn Conn) {
	tick, stop := s.ticker(s.pingEvery)
	defer stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick:
			// Pongs prove the transport, not delivery. Only changes beyond the
			// recovered baseline justify another reconnect.
			if s.gaps != nil && s.stalledFor() > s.staleAfter && s.missedSomething(ctx) {
				s.log.Warn("stream.stalled", "quietFor", s.stalledFor().Round(time.Second).String(),
					"note", "workspace moved but the socket delivered nothing; reconnecting")
				conn.CloseNow()
				return
			}
			pingCtx, cancel := context.WithTimeout(ctx, s.pingTimeout)
			err := conn.Ping(pingCtx) // returns only after the pong
			cancel()
			if err != nil {
				conn.CloseNow() // wakes the reader; the reconnect closes any gap
				return
			}
		}
	}
}

// missedSomething reports that the workspace moved while this socket
// delivered nothing. Silence alone is no fault: a quiet night looks exactly
// like a deaf socket, and one GapSource call tells the two apart.
func (s *Stream) missedSomething(ctx context.Context) bool {
	latest, err := s.gaps.Latest(ctx)
	if err != nil {
		// Cannot tell: leave the socket alone rather than churn it.
		s.log.Warn("stream.gap_check_failed", "error", err)
		return false
	}
	s.stallMu.Lock()
	defer s.stallMu.Unlock()
	// A catch-up can finish while the call is in flight: its grace period
	// and snapshot win over this older check.
	if s.stalledFor() <= s.staleAfter {
		return false
	}
	heard := strconv.FormatFloat(float64(s.lastFrame.Load())/1000, 'f', 3, 64)
	for channel, ts := range latest {
		if After(ts, heard) && After(ts, s.stallCounts[channel]) {
			return true
		}
	}
	return false
}

// Recovered grants the socket a full stale-after time after a catch-up that
// covered latest (the GapSource's answer read before it), and on connect
// (nil) forgets the predecessor's.
func (s *Stream) Recovered(latest map[string]string) {
	s.stallMu.Lock()
	defer s.stallMu.Unlock()
	s.stallCounts = maps.Clone(latest)
	s.noteFrame(s.now())
}

// MarkLive notes a message as delivered: the socket's own, or one
// the caller read from history, so the same message is not a gap again.
func (s *Stream) MarkLive(channel, ts string) {
	if channel == "" || ts == "" {
		return
	}
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	if s.live == nil {
		s.live = map[string]string{}
	}
	if After(ts, s.live[channel]) {
		s.live[channel] = ts
	}
}

// Gaps lists the conversations whose newest message in latest is newer than
// since and than anything the socket delivered there, and older than
// SweepGrace: messages the socket missed.
func (s *Stream) Gaps(latest map[string]string, since time.Time) map[string]bool {
	floor := fmt.Sprintf("%d.000000", since.Unix())
	ceiling := fmt.Sprintf("%d.000000", s.now().Add(-SweepGrace).Unix())
	s.liveMu.Lock()
	defer s.liveMu.Unlock()
	out := map[string]bool{}
	for channel, ts := range latest {
		if After(ts, floor) && !After(ts, ceiling) && After(ts, s.live[channel]) {
			out[channel] = true
		}
	}
	return out
}

// LastFrameAt is when the socket last delivered, or the baseline was reset,
// in epoch milliseconds.
func (s *Stream) LastFrameAt() int64 { return s.lastFrame.Load() }

func (s *Stream) noteFrame(now time.Time) { s.lastFrame.Store(now.UnixMilli()) }

func (s *Stream) stalledFor() time.Duration {
	at := s.lastFrame.Load()
	if at == 0 {
		return 0
	}
	return s.now().Sub(time.UnixMilli(at))
}
