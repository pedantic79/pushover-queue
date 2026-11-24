package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// partition is an HTTP handler that fails like a dead link while cut is set.
type partition struct {
	cut  atomic.Bool
	next http.Handler
}

func (p *partition) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if p.cut.Load() {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	p.next.ServeHTTP(w, r)
}

func startRelaySender(t *testing.T, q *Queue, upstream string) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s := &Sender{Queue: q, Client: &http.Client{Timeout: time.Second}, APIURL: upstream + "/1/messages.json", Relay: true,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond, Log: discard}
	go func() { s.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

// leaf (clients post here) -> mid -> root -> Pushover. Each message's
// token and user come from the client and arrive at Pushover unchanged.
func TestRelayTreeDeliversThroughPartition(t *testing.T) {
	fake := &fakePushover{}
	api := httptest.NewServer(fake)
	defer api.Close()

	rootQ, _ := OpenQueue(t.TempDir())
	rootLink := &partition{next: (&Server{Queue: rootQ, Log: discard, Now: time.Now}).Routes()}
	root := httptest.NewServer(rootLink)
	defer root.Close()
	startSender(t, rootQ, api.URL)

	midQ, _ := OpenQueue(t.TempDir())
	midLink := &partition{next: (&Server{Queue: midQ, Log: discard, Now: time.Now}).Routes()}
	mid := httptest.NewServer(midLink)
	defer mid.Close()
	rootLink.cut.Store(true) // hold messages at mid until we've inspected them
	startRelaySender(t, midQ, root.URL)

	leafQ, _ := OpenQueue(t.TempDir())
	leaf := (&Server{Queue: leafQ, Log: discard, Now: func() time.Time { return time.Unix(1700000000, 0) }}).Routes()
	startRelaySender(t, leafQ, mid.URL)

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", "Uptime-Kuma/2.5.12")
		rec := httptest.NewRecorder()
		leaf.ServeHTTP(rec, req)
		return rec
	}

	midLink.cut.Store(true) // leaf is partitioned from mid
	if rec := post(`{"message":"x"}`); rec.Code != 400 {
		t.Fatalf("leaf accepted a message without token/user: %d %s", rec.Code, rec.Body)
	}
	for _, text := range []string{"a", "b", "c"} {
		rec := post(`{"token":"tok-` + text + `","user":"usr-` + text + `","message":"` + text + `"}`)
		if rec.Code != 200 {
			t.Fatalf("leaf rejected %s: %d %s", text, rec.Code, rec.Body)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if leafQ.Count(pendingDir) != 3 || midQ.Count(pendingDir) != 0 {
		t.Fatalf("during partition: leaf=%d mid=%d", leafQ.Count(pendingDir), midQ.Count(pendingDir))
	}
	leafItem, _ := leafQ.Peek()

	midLink.cut.Store(false)
	waitFor(t, func() bool { return midQ.Count(pendingDir) == 3 })
	midItem, _ := midQ.Peek()
	if midItem.ID != leafItem.ID || !midItem.ReceivedAt.Equal(leafItem.ReceivedAt) ||
		midItem.Source != "pushover" || midItem.Hops != 1 || midItem.ClientUserAgent != "Uptime-Kuma/2.5.12" {
		t.Fatalf("identity not kept across hop: leaf=%+v mid=%+v", leafItem.Message, midItem.Message)
	}

	rootLink.cut.Store(false)
	waitFor(t, func() bool { return len(fake.got()) == 3 })
	if got := strings.Join(fake.got(), ","); got != "a,b,c" {
		t.Fatalf("order = %s", got)
	}
	fake.mu.Lock()
	creds := strings.Join(fake.creds, ",")
	fake.mu.Unlock()
	if creds != "tok-a/usr-a,tok-b/usr-b,tok-c/usr-c" {
		t.Fatalf("credentials at Pushover = %s", creds)
	}
	fake.mu.Lock()
	agents := fake.agents
	fake.mu.Unlock()
	for _, ua := range agents {
		if ua != "pushover-queue Uptime-Kuma/2.5.12" {
			t.Fatalf("User-Agent at Pushover = %q", ua)
		}
	}
	if leafQ.Count(failedDir)+midQ.Count(failedDir)+rootQ.Count(failedDir) != 0 {
		t.Fatal("unexpected failures")
	}
}

func TestRelayDuplicateIsStoredOnce(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	m := Message{ID: newID(), ReceivedAt: time.Now().Add(-time.Hour), Source: "pushover", Hops: 0}
	for i := 0; i < 2; i++ { // the second is a retry after a lost response
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(`{"token":"t","user":"u","message":"hi"}`))
		req.Header.Set("Content-Type", "application/json")
		setRelayHeaders(req.Header, m)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":1`) {
			t.Fatalf("attempt %d: %d %s", i, rec.Code, rec.Body)
		}
	}
	if n := q.Count(pendingDir); n != 1 {
		t.Fatalf("pending = %d, want 1", n)
	}
	it, _ := q.Peek()
	if it.ID != m.ID || !it.ReceivedAt.Equal(m.ReceivedAt.Round(0)) || it.Hops != 1 {
		t.Fatalf("stored %+v", it.Message)
	}
}

func TestRelayLoopIsRejected(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(`{"token":"t","user":"u","message":"hi"}`))
	req.Header.Set("Content-Type", "application/json")
	setRelayHeaders(req.Header, Message{ID: newID(), ReceivedAt: time.Now(), Hops: maxHops})
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var resp struct{ Status int }
	json.Unmarshal(rec.Body.Bytes(), &resp)
	// 400 with status 0 makes the sending relay set the message aside in
	// failed/ instead of circulating it forever.
	if rec.Code != 400 || resp.Status != 0 || !strings.Contains(rec.Body.String(), "loop") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if q.Count(pendingDir) != 0 {
		t.Fatal("looping message was queued")
	}
}

func TestRelayConfig(t *testing.T) {
	t.Setenv("UPSTREAM_URL", "http://parent:8080/")
	t.Setenv("RETRY_MIN", "1s")
	c, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if c.APIURL != "http://parent:8080/1/messages.json" {
		t.Fatalf("APIURL=%s", c.APIURL)
	}

	t.Setenv("PUSHOVER_API_URL", "http://elsewhere")
	if _, err := loadConfig(); err == nil {
		t.Fatal("UPSTREAM_URL together with PUSHOVER_API_URL accepted")
	}
	t.Setenv("PUSHOVER_API_URL", "")
	t.Setenv("UPSTREAM_URL", "parent:8080")
	if _, err := loadConfig(); err == nil {
		t.Fatal("UPSTREAM_URL without scheme accepted")
	}
}

// A -> B -> A: the message must end up in a failed/ directory, not be
// acknowledged as a duplicate and dropped by both nodes.
func TestRelayCycleIsRecordedAsFailure(t *testing.T) {
	aQ, _ := OpenQueue(t.TempDir())
	bQ, _ := OpenQueue(t.TempDir())
	a := httptest.NewServer((&Server{Queue: aQ, Log: discard, Now: time.Now}).Routes())
	defer a.Close()
	b := httptest.NewServer((&Server{Queue: bQ, Log: discard, Now: time.Now}).Routes())
	defer b.Close()
	startRelaySender(t, aQ, b.URL)
	startRelaySender(t, bQ, a.URL)

	resp, err := http.Post(a.URL+"/1/messages.json", "application/json",
		strings.NewReader(`{"token":"t","user":"u","message":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	waitFor(t, func() bool { return aQ.Count(failedDir)+bQ.Count(failedDir) == 1 })
	waitFor(t, func() bool { return aQ.Count(pendingDir)+bQ.Count(pendingDir) == 0 })
}

func TestURLConfig(t *testing.T) {
	t.Setenv("RETRY_MIN", "1s")

	t.Setenv("UPSTREAM_URL", "http://hub:8080/pq")
	c, err := loadConfig()
	if err != nil || c.APIURL != "http://hub:8080/pq/1/messages.json" {
		t.Fatalf("APIURL=%s err=%v", c.APIURL, err)
	}

	for _, bad := range []string{"http://parent:8080?x=1", "http://parent:8080#frag"} {
		t.Setenv("UPSTREAM_URL", bad)
		if _, err := loadConfig(); err == nil {
			t.Errorf("UPSTREAM_URL=%s accepted", bad)
		}
	}

	t.Setenv("UPSTREAM_URL", "")
	for _, bad := range []string{"api.pushover.net/1/messages.json", "http://%zz", "ftp://example.com/x"} {
		t.Setenv("PUSHOVER_API_URL", bad)
		if _, err := loadConfig(); err == nil {
			t.Errorf("PUSHOVER_API_URL=%s accepted", bad)
		}
	}
}

func TestConfigErrorsDoNotLeakCredentials(t *testing.T) {
	t.Setenv("RETRY_MIN", "1s")
	for _, env := range []struct{ upstream, api string }{
		{"http://user:secret@parent:8080?key=secret", ""},
		{"", "ftp://user:secret@example.com/x?key=secret"},
	} {
		t.Setenv("UPSTREAM_URL", env.upstream)
		t.Setenv("PUSHOVER_API_URL", env.api)

		_, err := loadConfig()

		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("err = %v", err)
		}
	}
}

func TestSendTimeoutMustBePositive(t *testing.T) {
	for _, v := range []string{"0s", "-1s"} {
		t.Setenv("SEND_TIMEOUT", v)

		_, err := loadConfig()

		if err == nil {
			t.Errorf("SEND_TIMEOUT=%s accepted", v)
		}
	}
}
