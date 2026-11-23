package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func msg(text string) Message {
	body, _ := json.Marshal(map[string]string{"token": "t", "user": "u", "message": text})
	return Message{ID: text, ReceivedAt: time.Now(), ContentType: "application/json", Body: body}
}

func TestQueueOrderSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	q, err := OpenQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"first", "second"} {
		if err := q.Enqueue(msg(m)); err != nil {
			t.Fatal(err)
		}
	}

	// Simulate a restart: a leftover tmp file from an interrupted write must
	// be discarded, and new messages must sort after the existing ones.
	os.WriteFile(filepath.Join(dir, tmpDir, "junk.json"), []byte("x"), 0o600)
	q, err = OpenQueue(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Enqueue(msg("third")); err != nil {
		t.Fatal(err)
	}
	if n, _ := os.ReadDir(filepath.Join(dir, tmpDir)); len(n) != 0 {
		t.Fatalf("tmp not cleaned: %v", n)
	}

	var got []string
	for {
		it, err := q.Peek()
		if err != nil {
			t.Fatal(err)
		}
		if it == nil {
			break
		}
		got = append(got, it.ID)
		q.Remove(it)
	}
	if strings.Join(got, ",") != "first,second,third" {
		t.Fatalf("order = %v", got)
	}
}

func TestCorruptFileDoesNotBlockQueue(t *testing.T) {
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	os.WriteFile(filepath.Join(dir, pendingDir, "00000000000000000000.json"), []byte("{not json"), 0o600)
	q.Enqueue(msg("ok"))
	it, err := q.Peek()
	if err != nil || it == nil || it.ID != "ok" {
		t.Fatalf("Peek = %v, %v", it, err)
	}
	if q.Count(failedDir) != 1 {
		t.Fatal("corrupt file not moved to failed/")
	}
}

// fakePushover records delivered messages and fails while down is true.
type fakePushover struct {
	mu       sync.Mutex
	down     bool
	reject   map[string]bool
	received []string
	creds    []string // "token/user" of each delivered message
}

func (f *fakePushover) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		// What a broken upstream / middlebox looks like: not a Pushover reply.
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	var m map[string]any
	json.NewDecoder(r.Body).Decode(&m)
	text, _ := m["message"].(string)
	if f.reject[text] {
		w.WriteHeader(http.StatusBadRequest)
		w.Write([]byte(`{"status":0,"errors":["user identifier is invalid"]}`))
		return
	}
	f.received = append(f.received, text)
	tok, _ := m["token"].(string)
	usr, _ := m["user"].(string)
	f.creds = append(f.creds, tok+"/"+usr)
	w.Write([]byte(`{"status":1,"request":"x"}`))
}

func (f *fakePushover) got() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.received...)
}

func startSender(t *testing.T, q *Queue, apiURL string) context.CancelFunc {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s := &Sender{Queue: q, Client: &http.Client{Timeout: time.Second}, APIURL: apiURL,
		MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond, Log: discard}
	go func() { s.Run(ctx); close(done) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestDeliversInOrderAfterOutageAndRestart(t *testing.T) {
	fake := &fakePushover{down: true}
	api := httptest.NewServer(fake)
	defer api.Close()
	dir := t.TempDir()

	q, _ := OpenQueue(dir)
	stop := startSender(t, q, api.URL)
	q.Enqueue(msg("1 down"))
	q.Enqueue(msg("2 still down"))
	time.Sleep(50 * time.Millisecond) // several failed attempts
	stop()                            // container stopped mid-outage

	q, _ = OpenQueue(dir) // container restarted
	startSender(t, q, api.URL)
	q.Enqueue(msg("3 up"))
	time.Sleep(30 * time.Millisecond)
	if len(fake.got()) != 0 {
		t.Fatal("delivered while down")
	}

	fake.mu.Lock()
	fake.down = false
	fake.mu.Unlock()
	waitFor(t, func() bool { return len(fake.got()) == 3 })
	if got := strings.Join(fake.got(), ","); got != "1 down,2 still down,3 up" {
		t.Fatalf("order = %s", got)
	}
	waitFor(t, func() bool { return q.Count(pendingDir) == 0 })
}

func TestRejectedMessageIsSetAside(t *testing.T) {
	fake := &fakePushover{reject: map[string]bool{"bad": true}}
	api := httptest.NewServer(fake)
	defer api.Close()
	q, _ := OpenQueue(t.TempDir())
	startSender(t, q, api.URL)
	q.Enqueue(msg("bad"))
	q.Enqueue(msg("good"))
	waitFor(t, func() bool { return len(fake.got()) == 1 })
	if fake.got()[0] != "good" || q.Count(failedDir) != 1 {
		t.Fatalf("got %v, failed=%d", fake.got(), q.Count(failedDir))
	}
}

func TestUptimeKumaWebhook(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	srv := &Server{Queue: q, Log: discard, Now: func() time.Time { return time.Unix(1700000000, 0) }}
	h := srv.Routes()

	body := `{"msg":"[web] [✅ Up] 200 - OK","heartbeat":{"status":1,"timezone":"Europe/London","localDateTime":"2026-11-23 10:00:00"},"monitor":{"id":7,"name":"web"}}`
	qs := url.Values{"token": {"t1"}, "user": {"u1"}, "priority": {"2"}, "sound": {"siren"}, "sound_up": {"magic"}, "base_url": {"http://kuma:3001/"}}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/uptime-kuma?"+qs.Encode(), strings.NewReader(body)))
	if rec.Code != 200 {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}

	it, _ := q.Peek()
	var m map[string]any
	json.Unmarshal(it.Body, &m)
	want := map[string]any{
		"token": "t1", "user": "u1", "priority": "2", "sound": "magic",
		"retry": "30", "expire": "3600", "html": float64(1), "timestamp": float64(1700000000),
		"url": "http://kuma:3001/dashboard/7", "url_title": "Link to Monitor",
		"message": "[web] [✅ Up] 200 - OK\n<b>Time (Europe/London)</b>: 2026-11-23 10:00:00",
	}
	for k, v := range want {
		if m[k] != v {
			t.Errorf("%s = %#v, want %#v", k, m[k], v)
		}
	}
	if _, ok := m["sound_up"]; ok {
		t.Error("sound_up leaked into Pushover request")
	}
}

func TestPushoverEndpoint(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: func() time.Time { return time.Unix(42, 0) }}).Routes()

	// Missing token or user: rejected up front instead of dead-lettered later.
	for _, body := range []string{"user=u&message=hi", "token=t&message=hi"} {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		h.ServeHTTP(rec, req)
		if rec.Code != 400 || !strings.Contains(rec.Body.String(), "missing required") {
			t.Fatalf("%s: %d %s", body, rec.Code, rec.Body)
		}
	}

	rec := httptest.NewRecorder()
	req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader("token=t&user=u&message=hi"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	h.ServeHTTP(rec, req)
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `"status":1`) {
		t.Fatalf("form: %d %s", rec.Code, rec.Body)
	}
	it, _ := q.Peek()
	v, _ := url.ParseQuery(string(it.Body))
	if v.Get("token") != "t" || v.Get("user") != "u" || v.Get("timestamp") != "42" || v.Get("message") != "hi" {
		t.Fatalf("stored body = %s", it.Body)
	}
}

func TestBurstIsPaced(t *testing.T) {
	var mu sync.Mutex
	var times []time.Time
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		times = append(times, time.Now())
		mu.Unlock()
		w.Write([]byte(`{"status":1}`))
	}))
	defer api.Close()

	q, _ := OpenQueue(t.TempDir())
	for i := 0; i < 5; i++ { // e.g. five monitors going down at once
		q.Enqueue(msg(string(rune('a' + i))))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	const interval = 40 * time.Millisecond
	s := &Sender{Queue: q, Client: api.Client(), APIURL: api.URL, MinBackoff: time.Millisecond,
		MaxBackoff: time.Millisecond, SendInterval: interval, Log: discard}
	go s.Run(ctx)

	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(times) == 5 })
	for i := 1; i < len(times); i++ {
		if gap := times[i].Sub(times[i-1]); gap < interval-5*time.Millisecond { // allow scheduling jitter
			t.Errorf("request %d sent %s after previous, want >= %s", i, gap, interval)
		}
	}
}

func TestQuotaExceededWaitsForReset(t *testing.T) {
	var reset string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if reset != "" {
			w.Header().Set("X-Limit-App-Reset", reset)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte(`{"status":0,"errors":["application over quota"]}`))
	}))
	defer api.Close()
	s := &Sender{Client: api.Client(), APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}
	item := &Item{Message: msg("x")}

	for _, tc := range []struct {
		reset    string
		min, max time.Duration
	}{
		{fmt.Sprint(time.Now().Add(10 * time.Minute).Unix()), 9 * time.Minute, 10 * time.Minute},
		{fmt.Sprint(time.Now().Add(20 * 24 * time.Hour).Unix()), 19 * 24 * time.Hour, 20 * 24 * time.Hour},
		{"", quotaFallbackWait, quotaFallbackWait}, // no header
	} {
		reset = tc.reset
		res := s.deliver(context.Background(), item)
		if res.outcome != retryLater || res.after < tc.min || res.after > tc.max {
			t.Errorf("reset=%q: outcome=%v after=%s", tc.reset, res.outcome, res.after)
		}
	}
}

func TestOnlyPushoverSuccessCountsAsDelivered(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want outcome
	}{
		{"pushover ok", 200, `{"status":1,"request":"x"}`, delivered},
		{"captive portal 200", 200, `<html>Please log in</html>`, retryLater},
		{"empty 200", 200, ``, retryLater},
		{"200 but status 0", 200, `{"status":0,"errors":["bad"]}`, rejected},
		{"pushover 400", 400, `{"status":0,"errors":["user key is invalid"]}`, rejected},
		{"proxy 403 page", 403, `<html>Forbidden</html>`, retryLater},
		{"pushover 500", 500, `{"status":0}`, retryLater},
		{"redirect", 302, ``, retryLater},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.code)
				w.Write([]byte(tc.body))
			}))
			defer api.Close()
			s := &Sender{Client: &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
				APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}
			if got := s.deliver(context.Background(), &Item{Message: msg("x")}); got.outcome != tc.want {
				t.Errorf("outcome = %v (%s), want %v", got.outcome, got.reason, tc.want)
			}
		})
	}
}

func TestBurstReusesOneConnection(t *testing.T) {
	var mu sync.Mutex
	conns, inFlight, maxInFlight := 0, 0, 0
	api := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		inFlight++
		maxInFlight = max(maxInFlight, inFlight)
		mu.Unlock()
		time.Sleep(time.Millisecond)
		w.Write([]byte(`{"status":1,"request":"x"}`))
		mu.Lock()
		inFlight--
		mu.Unlock()
	}))
	api.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			mu.Lock()
			conns++
			mu.Unlock()
		}
	}
	api.Start()
	defer api.Close()

	q, _ := OpenQueue(t.TempDir())
	const n = 20 // a flood of alerts
	for i := 0; i < n; i++ {
		q.Enqueue(msg(fmt.Sprint(i)))
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Sender{Queue: q, Client: newClient(time.Second), APIURL: api.URL,
		MinBackoff: time.Millisecond, MaxBackoff: time.Millisecond, Log: discard}
	go s.Run(ctx)

	waitFor(t, func() bool { return q.Count(pendingDir) == 0 })
	mu.Lock()
	defer mu.Unlock()
	if conns != 1 || maxInFlight != 1 {
		t.Fatalf("%d messages used %d connections, %d concurrent requests; want 1 and 1", n, conns, maxInFlight)
	}
}
