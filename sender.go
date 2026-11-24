package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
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
		// Pace requests so a backlog drained after an outage, or a burst of
		// alerts from many monitors failing at once, is not fired back-to-back.
		// Waits before picking the head, so a file replayed meanwhile still
		// goes out in sequence order.
		if wait := time.Until(s.lastSend.Add(s.SendInterval)); wait > 0 {
			sleep(ctx, wait)
			continue
		}

		item, err := s.Queue.Peek()
		if err != nil {
			s.Log.Error("reading queue", "err", err)
			sleep(ctx, s.MaxBackoff)
			continue
		}
		if item == nil {
			// Also rescan now and then, to pick up a file moved back into
			// pending/ by hand (it sends no notification).
			select {
			case <-ctx.Done():
				return
			case <-s.Queue.Notify():
			case <-time.After(s.MaxBackoff):
			}
			continue
		}
		if item.name != head {
			head, attempts = item.name, 0
		}

		// Checked right before sending, after any pacing or retry wait.
		if s.MaxAge > 0 && time.Since(item.ReceivedAt) > s.MaxAge {
			if !s.fail(item, fmt.Sprintf("expired: older than MAX_AGE (%s)", s.MaxAge)) {
				sleep(ctx, s.MaxBackoff)
			}
			continue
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

// fail moves item to failed/ and reports whether that worked.
func (s *Sender) fail(item *Item, reason string) bool {
	if err := s.Queue.Fail(item, reason); err != nil {
		s.Log.Error("moving message to failed/", "id", item.ID, "err", err)
		return false
	}
	s.Log.Error("message rejected, moved to failed/", "id", item.ID, "file", item.name, "reason", reason)
	return true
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
		// The error names the URL, which may hold credentials.
		var uerr *url.Error
		if errors.As(err, &uerr) {
			uerr.URL = redactURL(uerr.URL)
		}
		return result{outcome: retryLater, reason: err.Error()}
	}
	defer resp.Body.Close()

	// Whenever the message is retried, wait at least as long as the
	// response asks (e.g. a proxy's 429 or a 503).
	hint, hasHint := retryAfter(resp.Header.Get("Retry-After"))

	// Read the whole reply (to EOF, so the connection can be reused). One
	// that is cut off, or longer than any Pushover reply, can still start
	// with a parseable {"status":1,...}, so it isn't trusted.
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		return result{outcome: retryLater, after: hint, reason: "reading response: " + err.Error()}
	}
	if len(body) > maxResponseBytes {
		return result{outcome: retryLater, after: hint, reason: fmt.Sprintf(
			"HTTP %d, response longer than %d bytes, not a Pushover response", resp.StatusCode, maxResponseBytes)}
	}

	// Rules from https://pushover.net/api#friendly. An upstream
	// pushover-queue replies in the same format: 200 with "status":1 once
	// the message is stored, 4xx with "status":0 for a request it will never
	// accept, 5xx if it could not store it. RFC 9457 problem details (from a
	// proxy) never count as a Pushover reply, whatever fields they carry.
	mediaType, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	problem := mediaType == "application/problem+json"
	status, fromPushover := pushoverStatus(body)
	fromPushover = fromPushover && !problem
	is4xx := resp.StatusCode >= 400 && resp.StatusCode < 500
	switch {
	case resp.StatusCode == http.StatusOK && fromPushover && status == 1:
		// "If we issue a 200 HTTP response and the status parameter in the
		// JSON body is 1, your notification has been received and queued."
		return result{outcome: delivered}
	case resp.StatusCode == http.StatusTooManyRequests && !s.Relay && !problem && !hasHint &&
		(fromPushover || resp.Header.Get("X-Limit-App-Reset") != ""):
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
	case resp.StatusCode == http.StatusTooManyRequests:
		// Throttled by something other than Pushover's quota: a proxy, or
		// in relay mode anything between here and the upstream (which itself
		// never answers 429). Retry with the usual backoff, or later if the
		// response says so (its Retry-After wins over any quota header).
		return result{outcome: retryLater, after: hint,
			reason: fmt.Sprintf("HTTP 429, throttled: %.100q", bytes.TrimSpace(body))}
	case fromPushover && status == 0 && (is4xx || resp.StatusCode == http.StatusOK):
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
		return result{outcome: retryLater, after: hint, reason: fmt.Sprintf("HTTP %d, not a Pushover response: %.100q",
			resp.StatusCode, bytes.TrimSpace(body))}
	}
}

// retryAfter parses a Retry-After header (seconds or an HTTP date), capped
// at quotaFallbackWait. ok is false if the header is absent or invalid; a
// valid "0" (or a past date) is ok with d = 0.
func retryAfter(v string) (d time.Duration, ok bool) {
	if v != "" && strings.Trim(v, "0123456789") == "" {
		// Any digits are a valid delay. Clamp before converting, so a
		// huge one (overflowing uint64 or time.Duration) is the cap too.
		const maxSecs = uint64(quotaFallbackWait / time.Second)
		secs, err := strconv.ParseUint(v, 10, 64)
		if err != nil || secs > maxSecs {
			secs = maxSecs
		}
		return time.Duration(secs) * time.Second, true
	}
	if t, err := http.ParseTime(v); err == nil {
		return min(max(time.Until(t), 0), quotaFallbackWait), true
	}
	return 0, false
}

// maxResponseBytes bounds the reply read from Pushover or an upstream relay.
// Real replies are well under 1 KiB.
const maxResponseBytes = 64 << 10

// pushoverStatus extracts the "status" field of a Pushover JSON reply.
// ok is false unless body is a well-formed Pushover reply: a success has
// "status":1 and a "request" token; a rejection has "status":0 and a
// non-empty "errors" array of strings. Anything looser could be other JSON
// that happens to have an integer "status" (e.g. a proxy's error), and must
// neither remove a message as delivered nor set it aside as rejected.
func pushoverStatus(body []byte) (status int, ok bool) {
	var r struct {
		Status  *int            `json:"status"`
		Request string          `json:"request"`
		Errors  json.RawMessage `json:"errors"`
	}
	if json.Unmarshal(body, &r) != nil || r.Status == nil {
		return 0, false
	}

	switch *r.Status {
	case 1:
		return 1, strings.TrimSpace(r.Request) != ""
	case 0:
		// Pointers, because a null element would decode as "".
		var errs []*string
		if json.Unmarshal(r.Errors, &errs) != nil || len(errs) == 0 {
			return 0, false
		}
		for _, e := range errs {
			if e == nil || strings.TrimSpace(*e) == "" {
				return 0, false
			}
		}
		return 0, true
	}
	return 0, false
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
