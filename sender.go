package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type outcome int

const (
	delivered outcome = iota
	retryLater
	rejected
)

type result struct {
	outcome outcome
	reason  string
	after   time.Duration // minimum wait before retrying, if longer than the backoff
}

// Pushover asks clients to wait at least 5s before retrying after a 5xx or
// network error.
const pushoverMinRetry = 5 * time.Second

// How long to hold the queue after a 429 that has no X-Limit-App-Reset header.
const quotaFallbackWait = 24 * time.Hour

// Sender delivers queued messages strictly in order. The head of the queue is
// retried until it is delivered or rejected; nothing behind it is sent first.
type Sender struct {
	Queue  *Queue
	Client *http.Client
	APIURL string
	// Relay is set when APIURL is another pushover-queue rather than the
	// Pushover API; messages are then sent with the relay headers.
	Relay      bool
	MinBackoff time.Duration
	MaxBackoff time.Duration
	MaxAge     time.Duration // 0 = keep retrying forever
	// SendInterval is the minimum time between the start of two requests
	// (0 = send back-to-back over the kept-alive connection).
	SendInterval time.Duration
	Log          *slog.Logger

	lastSend time.Time
}

// newClient returns the HTTP client the sender uses. Pushover allows at most
// 2 concurrent connections and asks for requests to be sent in sequence over
// one keep-alive connection. The sender only ever has one request in flight;
// the transport additionally caps it at one connection, kept open between
// requests so a burst doesn't open a new connection per message.
func newClient(timeout time.Duration) *http.Client {
	t := http.DefaultTransport.(*http.Transport).Clone() // keeps HTTP(S)_PROXY support
	t.MaxConnsPerHost = 1
	t.MaxIdleConnsPerHost = 1
	return &http.Client{
		Timeout:   timeout,
		Transport: t,
		// Pushover's API never redirects; a redirect means a captive portal
		// or proxy, so report it as-is (and retry) instead of following it.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

func (s *Sender) Run(ctx context.Context) {
	backoff := s.MinBackoff
	attempts := 0
	head := ""
	for ctx.Err() == nil {
		item, err := s.Queue.Peek()
		if err != nil {
			s.Log.Error("reading queue", "err", err)
			sleep(ctx, s.MaxBackoff)
			continue
		}
		if item == nil {
			select {
			case <-ctx.Done():
				return
			case <-s.Queue.Notify():
			}
			continue
		}
		if item.name != head {
			head, attempts = item.name, 0
		}

		if s.MaxAge > 0 && time.Since(item.ReceivedAt) > s.MaxAge {
			s.fail(item, fmt.Sprintf("expired: older than MAX_AGE (%s)", s.MaxAge))
			continue
		}

		// Pace requests so a backlog drained after an outage, or a burst of
		// alerts from many monitors failing at once, is not fired back-to-back.
		if wait := time.Until(s.lastSend.Add(s.SendInterval)); wait > 0 {
			sleep(ctx, wait)
			if ctx.Err() != nil {
				return
			}
		}
		s.lastSend = time.Now()

		attempts++
		res := s.deliver(ctx, item)
		switch res.outcome {
		case delivered:
			if err := s.Queue.Remove(item); err != nil {
				s.Log.Error("removing delivered message", "id", item.ID, "err", err)
				sleep(ctx, s.MaxBackoff)
				continue
			}
			verb := "delivered"
			if s.Relay {
				verb = "forwarded upstream"
			}
			s.Log.Info(verb, "id", item.ID, "source", item.Source, "hops", item.Hops, "attempts", attempts,
				"delay", time.Since(item.ReceivedAt).Round(time.Second).String())
			backoff = s.MinBackoff
		case rejected:
			s.fail(item, res.reason)
			// Pushover temporarily blocks IPs that cause many 4xx responses
			// within a few minutes (e.g. a backlog sent with a bad token), so
			// consecutive rejections slow down instead of firing back-to-back.
			sleep(ctx, backoff)
			backoff = min(backoff*2, s.MaxBackoff)
		case retryLater:
			if ctx.Err() != nil {
				return // shutting down; the message stays queued
			}
			delay := max(backoff, res.after)
			s.Log.Warn("delivery failed, will retry", "id", item.ID, "attempt", attempts,
				"retry_in", delay.String(), "pending", s.Queue.Count(pendingDir), "reason", res.reason)
			sleep(ctx, delay)
			backoff = min(backoff*2, s.MaxBackoff)
		}
	}
}

func (s *Sender) fail(item *Item, reason string) {
	if err := s.Queue.Fail(item, reason); err != nil {
		s.Log.Error("moving message to failed/", "id", item.ID, "err", err)
		return
	}
	s.Log.Error("message rejected, moved to failed/", "id", item.ID, "file", item.name, "reason", reason)
}

func (s *Sender) deliver(ctx context.Context, item *Item) result {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.APIURL, bytes.NewReader(item.Body))
	if err != nil {
		return result{outcome: rejected, reason: err.Error()}
	}
	req.Header.Set("Content-Type", item.ContentType)
	req.Header.Set("User-Agent", userAgent(item.ClientUserAgent))
	if s.Relay {
		setRelayHeaders(req.Header, item.Message)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		return result{outcome: retryLater, reason: err.Error()}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	// Read to the end so the connection goes back to the pool for reuse.
	io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))

	// Rules from https://pushover.net/api#friendly. An upstream
	// pushover-queue replies in the same format: 200 with "status":1 once
	// the message is stored, 4xx with "status":0 for a request it will never
	// accept, 5xx if it could not store it.
	status, fromPushover := pushoverStatus(body)
	is4xx := resp.StatusCode >= 400 && resp.StatusCode < 500
	switch {
	case resp.StatusCode == http.StatusOK && fromPushover && status == 1:
		// "If we issue a 200 HTTP response and the status parameter in the
		// JSON body is 1, your notification has been received and queued."
		return result{outcome: delivered}
	case resp.StatusCode == http.StatusTooManyRequests:
		// Over the monthly quota. Like other 4xx, repeating the request will
		// not work, so stop retrying until the quota resets (the Unix time
		// in X-Limit-App-Reset). The queue is held, not discarded;
		// restarting the service retries immediately (e.g. after buying
		// more capacity).
		after := quotaFallbackWait
		if reset, err := strconv.ParseInt(resp.Header.Get("X-Limit-App-Reset"), 10, 64); err == nil {
			after = max(time.Until(time.Unix(reset, 0)), s.MaxBackoff)
		}
		return result{outcome: retryLater, after: after,
			reason: fmt.Sprintf("monthly quota exceeded (HTTP 429), holding queue until %s",
				time.Now().Add(after).Format(time.RFC3339))}
	case fromPushover && status != 1 && (is4xx || resp.StatusCode == http.StatusOK):
		// "If we issue a 4xx HTTP response, or the status parameter is not 1,
		// your input was invalid ... repeating your same request will not
		// work, no matter how many times you retry it."
		return result{outcome: rejected, reason: fmt.Sprintf("HTTP %d: %s", resp.StatusCode, bytes.TrimSpace(body))}
	default:
		// "If we issue a 500 or any other HTTP response, you were unable to
		// connect to our API, or you did not get a reply ... You can repeat
		// your same request again, but no sooner than 5 seconds."
		// This also covers replies that did not come from Pushover at all,
		// e.g. a captive portal or proxy answering 200/4xx with an HTML page
		// while the link is half up: the message was not delivered.
		return result{outcome: retryLater, reason: fmt.Sprintf("HTTP %d, not a Pushover response: %.100q",
			resp.StatusCode, bytes.TrimSpace(body))}
	}
}

// pushoverStatus extracts the "status" field of a Pushover JSON reply.
// ok is false if body is not a Pushover response.
func pushoverStatus(body []byte) (status int, ok bool) {
	var r struct {
		Status *int `json:"status"`
	}
	if json.Unmarshal(body, &r) != nil || r.Status == nil {
		return 0, false
	}
	return *r.Status, true
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// maxUserAgent bounds the client User-Agent kept with a message.
const maxUserAgent = 256

// userAgent is the User-Agent sent upstream: this service, followed by the
// client that originally sent the message, e.g.
// "pushover-queue Uptime-Kuma/2.5.12".
func userAgent(client string) string {
	if client = cleanUserAgent(client); client != "" {
		return "pushover-queue " + client
	}
	return "pushover-queue"
}

// cleanUserAgent keeps only printable ASCII from a client's User-Agent and
// caps its length, so it is always a valid header value to send on.
func cleanUserAgent(ua string) string {
	b := make([]byte, 0, min(len(ua), maxUserAgent))
	for i := 0; i < len(ua) && len(b) < maxUserAgent; i++ {
		if c := ua[i]; c >= 0x20 && c <= 0x7e {
			b = append(b, c)
		}
	}
	return strings.TrimSpace(string(b))
}
