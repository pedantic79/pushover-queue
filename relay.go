package main

import (
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"time"
)

// Relay mode: instead of calling the Pushover API, a pushover-queue can
// forward its messages to another pushover-queue (UPSTREAM_URL), which may
// itself forward to another, so that only the root of the tree talks to
// api.pushover.net. Each hop is the usual store-and-forward queue, so a
// network partition anywhere in the tree just buffers messages below it.
//
// A relay forwards each message as the same Pushover API request it would
// have sent to Pushover, plus these headers so the next hop keeps the
// message's identity instead of treating it as new.
const (
	// The message ID, unchanged from the hop that first accepted it. Used to
	// drop duplicates when a relay retries a request the upstream already
	// stored but could not acknowledge.
	hdrID = "X-Pushover-Queue-Id"
	// How many relays the message has passed through, counting this one.
	hdrHops = "X-Pushover-Queue-Hops"
	// When the first hop received the message (RFC 3339), so MAX_AGE and the
	// logged delay are measured end to end.
	hdrReceivedAt = "X-Pushover-Queue-Received-At"
	// The endpoint the message originally arrived on (e.g. "pushover").
	hdrSource = "X-Pushover-Queue-Source"
	// The User-Agent of the client that first sent the message. The relay's
	// own User-Agent names both, so the next hop reads the client's from here.
	hdrClientUserAgent = "X-Pushover-Queue-Client-User-Agent"
)

// maxHops bounds the depth of a relay tree. A message that has passed through
// more relays than this is rejected: the relays must be configured in a loop.
const maxHops = 16

var validID = regexp.MustCompile(`^[0-9a-f]{32}$`)

// relayInfo is what an upstream learns about a message from the relay
// headers.
type relayInfo struct {
	id         string
	hops       int
	receivedAt time.Time
	source     string
	clientUA   string
}

// parseRelayHeaders reads the relay headers of a request. ok is false if the
// request did not come from a relay. Malformed values fall back to treating
// the message as new rather than refusing it.
func parseRelayHeaders(h http.Header, now time.Time) (info relayInfo, ok bool, err error) {
	hops := h.Get(hdrHops)
	if hops == "" {
		return info, false, nil
	}
	info.hops, err = strconv.Atoi(hops)
	if err != nil || info.hops < 1 {
		return info, false, fmt.Errorf("invalid %s header %q", hdrHops, hops)
	}
	if info.hops > maxHops {
		return info, false, fmt.Errorf("message has passed through %d relays (max %d); check UPSTREAM_URL for a relay loop", info.hops, maxHops)
	}
	if id := h.Get(hdrID); validID.MatchString(id) {
		info.id = id
	}
	info.receivedAt = now
	if t, err := time.Parse(time.RFC3339Nano, h.Get(hdrReceivedAt)); err == nil && t.Before(now) {
		info.receivedAt = t
	}
	info.source = "relay"
	if s := h.Get(hdrSource); s != "" && len(s) <= 64 {
		info.source = s
	}
	info.clientUA = cleanUserAgent(h.Get(hdrClientUserAgent))
	return info, true, nil
}

func setRelayHeaders(h http.Header, m Message) {
	h.Set(hdrID, m.ID)
	h.Set(hdrHops, strconv.Itoa(m.Hops+1))
	h.Set(hdrReceivedAt, m.ReceivedAt.UTC().Format(time.RFC3339Nano))
	h.Set(hdrSource, m.Source)
	if m.ClientUserAgent != "" {
		h.Set(hdrClientUserAgent, m.ClientUserAgent)
	}
}
