// Package api calls Slack's Web API: retries what is safe to retry, sends a
// write at most once when asked to, honours rate limits, caps what it reads,
// and walks cursor pages. Credentials come from a Signer, so one client can
// sign each call with whichever token may make it.
package api

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Timeout bounds every call made with the default HTTP client: one hung
// connection must not stall everything that waits on Slack.
const Timeout = 15 * time.Second

// MaxResponseBytes is the largest answer read; a larger one is an error.
const MaxResponseBytes = 16 << 20

// MaxPages bounds the pages Pages walks.
const MaxPages = 100

const (
	maxNetworkTries   = 3
	maxRateLimitTries = 4
	// maxRetryAfter caps a Retry-After: a pathological one must not park the
	// caller for an hour.
	maxRetryAfter = 60
	// maxRefusals bounds the tries a Signer can ask for in one call.
	maxRefusals = 8
)

var (
	// ErrNotSent wraps a failure that happened before any byte reached
	// Slack, as no connection was made (DNS, dial, connect timeout, proxy or
	// TLS handshake), or that Slack refused unprocessed. Every other failure
	// of a write is reported as one that may have taken effect.
	ErrNotSent = errors.New("not sent")
	// ErrRateLimited is a call Slack still answered 429 after the last try.
	ErrRateLimited = errors.New("ratelimited")
	// ErrGone marks a thread or conversation that no longer exists: asking
	// again can never succeed.
	ErrGone = errors.New("gone")
)

// Identity names who signed one try of a call; its values are the Signer's.
type Identity int

// Signer puts credentials on each try of a call and reads Slack's answers.
type Signer interface {
	// Sign signs one try: it may set form fields (a token) and headers
	// (Authorization), and edit the form. refused lists who signed
	// this call's earlier tries that Slack refused, oldest first.
	Sign(ctx context.Context, method string, form url.Values, header http.Header, refused []Identity) (Identity, error)
	// Answered reads Slack's error code ("" when ok) on a try id signed. It
	// returns true when Slack refused the call before any effect and another
	// try should be signed.
	Answered(id Identity, method string, form url.Values, code string) (retry bool)
}

// Bearer signs every call with one token.
type Bearer string

func (b Bearer) Sign(_ context.Context, _ string, _ url.Values, header http.Header, _ []Identity) (Identity, error) {
	header.Set("Authorization", "Bearer "+string(b))
	return 0, nil
}

func (Bearer) Answered(Identity, string, url.Values, string) bool { return false }

// Response is Slack's answer: its envelope, and the whole body for the
// caller to decode.
type Response struct {
	OK         bool
	Error      string
	NextCursor string
	Body       []byte
}

// Client calls the Web API. The zero value is not usable; use New.
type Client struct {
	base      string
	http      *http.Client
	signer    Signer
	log       *slog.Logger
	sleep     func(context.Context, time.Duration) error
	onRequest func(method string)
}

// Option configures a Client.
type Option func(*Client)

// WithBaseURL replaces https://slack.com/api, for a proxy or a fake.
func WithBaseURL(u string) Option { return func(c *Client) { c.base = strings.TrimSuffix(u, "/") } }

// WithHTTPClient replaces the default client, whose timeout is Timeout.
func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

// WithSigner sets who signs each call.
func WithSigner(s Signer) Option { return func(c *Client) { c.signer = s } }

// WithLogger logs rate-limit waits.
func WithLogger(l *slog.Logger) Option {
	return func(c *Client) {
		if l != nil {
			c.log = l
		}
	}
}

// WithSleep replaces the wait between tries, for a test clock.
func WithSleep(f func(context.Context, time.Duration) error) Option {
	return func(c *Client) { c.sleep = f }
}

// WithRequestHook is told the method of every HTTP request sent, tries
// included: a per-method call count.
func WithRequestHook(f func(method string)) Option { return func(c *Client) { c.onRequest = f } }

// New builds a client.
func New(opts ...Option) *Client {
	c := &Client{
		base:   "https://slack.com/api",
		http:   &http.Client{Timeout: Timeout},
		signer: Bearer(""),
		log:    slog.New(slog.DiscardHandler),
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
		onRequest: func(string) {},
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

type rateTriesKey struct{}

// WithRateLimitTries bounds how many times Call sends a call through ctx
// that Slack answers 429: 1 never waits, 2 honours Retry-After once. A paced
// background reader uses it so a 429 costs one wait, not four in a row.
func WithRateLimitTries(ctx context.Context, tries int) context.Context {
	return context.WithValue(ctx, rateTriesKey{}, max(tries, 1))
}

func rateLimitTries(ctx context.Context) int {
	if tries, ok := ctx.Value(rateTriesKey{}).(int); ok {
		return tries
	}
	return maxRateLimitTries
}

// Call makes a call that is safe to repeat (a read, an idempotent write):
// a network error or a 5xx is tried up to three times, a 429 waits out Retry-After,
// and a try the Signer reports refused is signed again. Slack's own refusal
// (ok false) is an answer, not an error.
func (c *Client) Call(ctx context.Context, method string, form url.Values) (*Response, error) {
	var refused []Identity
	for attempt := 1; ; attempt++ {
		req, id, err := c.request(ctx, method, form, refused)
		if err != nil {
			return nil, err
		}
		c.onRequest(method)
		resp, err := c.http.Do(req)
		if err == nil && resp.StatusCode >= http.StatusInternalServerError {
			resp.Body.Close()
			err = errors.New(resp.Status)
		}
		if err != nil {
			if attempt >= maxNetworkTries || ctx.Err() != nil {
				return nil, fmt.Errorf("slack %s: %w", method, err)
			}
			if err := c.sleep(ctx, time.Duration(attempt)*2*time.Second); err != nil {
				return nil, err
			}
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			resp.Body.Close()
			if attempt >= rateLimitTries(ctx) {
				return nil, fmt.Errorf("slack %s: %w after %d tries", method, ErrRateLimited, attempt)
			}
			wait := retryAfter(resp)
			c.log.Warn("slack.rate_limited", "method", method, "waitS", wait, "attempt", attempt)
			if err := c.sleep(ctx, time.Duration(wait)*time.Second); err != nil {
				return nil, err
			}
			continue
		}
		answer, err := read(method, resp)
		if err != nil {
			return nil, err
		}
		if c.signer.Answered(id, method, form, answer.Error) && len(refused) < maxRefusals {
			refused = append(refused, id)
			continue
		}
		return answer, nil
	}
}

// CallOnce makes a write at most once: no transport retry, since a response
// lost after Slack took the write must not become a second write. sent
// reports whether the request may have reached Slack; when it is false
// trying again is safe, and the error wraps ErrNotSent unless it is the
// Signer's or ctx's own. Slack did not process a call it answered 429, so
// that one is sent again: four tries in all, whatever WithRateLimitTries
// says, and then the error wraps ErrRateLimited too.
func (c *Client) CallOnce(ctx context.Context, method string, form url.Values) (resp *Response, sent bool, err error) {
	var refused []Identity
	for attempt := 1; ; attempt++ {
		req, id, err := c.request(ctx, method, form, refused)
		if err != nil {
			return nil, false, err
		}
		c.onRequest(method)
		var dial connected
		got, err := c.http.Do(dial.trace(req))
		if err != nil {
			if dial.notMade(err) {
				return nil, false, fmt.Errorf("slack %s: %w: %v", method, ErrNotSent, err)
			}
			return nil, true, fmt.Errorf("slack %s: %w", method, err)
		}
		if got.StatusCode == http.StatusTooManyRequests {
			got.Body.Close()
			if attempt >= maxRateLimitTries {
				return nil, false, fmt.Errorf("slack %s: %w: %w after %d tries", method, ErrNotSent, ErrRateLimited, attempt)
			}
			wait := retryAfter(got)
			c.log.Warn("slack.rate_limited", "method", method, "waitS", wait, "attempt", attempt)
			if err := c.sleep(ctx, time.Duration(wait)*time.Second); err != nil {
				return nil, false, err
			}
			continue
		}
		answer, err := read(method, got)
		if err != nil {
			// An answer came and could not be read: Slack processed the
			// call, its outcome is unknown.
			return nil, true, err
		}
		if c.signer.Answered(id, method, form, answer.Error) && len(refused) < maxRefusals {
			refused = append(refused, id)
			continue // refused before any effect
		}
		return answer, true, nil
	}
}

// Pages walks a cursor-paged method (conversations.history, .replies, a
// list), handing each answer to page until the last. An ok-false answer ends
// the walk with an error; one saying the conversation or thread does not
// exist wraps ErrGone.
func (c *Client) Pages(ctx context.Context, method string, form url.Values, page func(*Response) error) error {
	form = clone(form)
	seen := map[string]bool{}
	for pages := 1; ; pages++ {
		if pages > MaxPages {
			return fmt.Errorf("%s exceeds %d pages", method, MaxPages)
		}
		resp, err := c.Call(ctx, method, form)
		if err != nil {
			return err
		}
		if !resp.OK {
			if Gone(resp.Error) {
				return fmt.Errorf("%s: %s: %w", method, resp.Error, ErrGone)
			}
			return fmt.Errorf("%s: %s", method, resp.Error)
		}
		if err := page(resp); err != nil {
			return err
		}
		next := strings.TrimSpace(resp.NextCursor)
		if next == "" {
			return nil
		}
		if seen[next] {
			return errors.New(method + " cursor cycle")
		}
		seen[next] = true
		form.Set("cursor", next)
	}
}

// Gone reports an error code that says a thread, message or conversation
// does not exist.
func Gone(code string) bool {
	return code == "thread_not_found" || code == "channel_not_found" || code == "message_not_found"
}

// OpenSocket asks for a Socket Mode connection with an app-level token and
// returns its websocket URL.
func (c *Client) OpenSocket(ctx context.Context, appToken string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/apps.connections.open", nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+appToken)
	c.onRequest("apps.connections.open")
	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("apps.connections.open: %w", err)
	}
	defer resp.Body.Close()
	var out struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
		URL   string `json:"url"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		return "", fmt.Errorf("apps.connections.open: decode: %w", err)
	}
	if !out.OK {
		code := out.Error
		if code == "" {
			code = resp.Status
		}
		return "", fmt.Errorf("apps.connections.open: %s", code)
	}
	if out.URL == "" {
		return "", errors.New("apps.connections.open: no websocket URL")
	}
	return out.URL, nil
}

// request builds one signed try from a copy of form: a Signer may edit it.
func (c *Client) request(ctx context.Context, method string, form url.Values, refused []Identity) (*http.Request, Identity, error) {
	form = clone(form)
	header := http.Header{}
	id, err := c.signer.Sign(ctx, method, form, header, slices.Clone(refused))
	if err != nil {
		return nil, id, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/"+method, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, id, err
	}
	for k, v := range header {
		req.Header[k] = v
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return req, id, nil
}

// read reads an answer up to MaxResponseBytes and its envelope.
func read(method string, resp *http.Response) (*Response, error) {
	defer resp.Body.Close()
	if resp.ContentLength > MaxResponseBytes {
		return nil, fmt.Errorf("slack %s: response exceeds %d bytes", method, MaxResponseBytes)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, MaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("slack %s: read: %w", method, err)
	}
	if len(body) > MaxResponseBytes {
		return nil, fmt.Errorf("slack %s: response exceeds %d bytes", method, MaxResponseBytes)
	}
	var head struct {
		OK               bool   `json:"ok"`
		Error            string `json:"error"`
		ResponseMetadata struct {
			NextCursor string `json:"next_cursor"`
		} `json:"response_metadata"`
	}
	if err := json.Unmarshal(body, &head); err != nil {
		return nil, fmt.Errorf("slack %s: decode: %w", method, err)
	}
	return &Response{OK: head.OK, Error: head.Error, NextCursor: head.ResponseMetadata.NextCursor, Body: body}, nil
}

func retryAfter(resp *http.Response) int {
	wait := 5
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
		wait = s
	}
	return min(wait, maxRetryAfter)
}

// connected notes whether one request ever got a connection to write to.
type connected struct{ asked, got atomic.Bool }

func (c *connected) trace(req *http.Request) *http.Request {
	return req.WithContext(httptrace.WithClientTrace(req.Context(), &httptrace.ClientTrace{
		GetConn: func(string) { c.asked.Store(true) },
		GotConn: func(httptrace.GotConnInfo) { c.got.Store(true) },
	}))
}

// notMade reports a failure before anything could be written: the transport
// looked for a connection and never got one. One that does not trace is
// judged by its error.
func (c *connected) notMade(err error) bool {
	if c.got.Load() {
		return false
	}
	return c.asked.Load() || preSend(err)
}

// preSend reports an error only a connection being made gives.
func preSend(err error) bool {
	var dns *net.DNSError
	var op *net.OpError
	var tls x509.UnknownAuthorityError
	var tlsHost x509.HostnameError
	switch {
	case errors.As(err, &dns), errors.As(err, &tls), errors.As(err, &tlsHost):
		return true
	case errors.As(err, &op):
		return op.Op == "dial"
	}
	return false
}

func clone(form url.Values) url.Values {
	out := make(url.Values, len(form))
	for k, v := range form {
		out[k] = slices.Clone(v)
	}
	return out
}
