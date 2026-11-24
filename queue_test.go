package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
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
	agents   []string // User-Agent of each delivered message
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
	f.agents = append(f.agents, r.UserAgent())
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

// multipartBody builds a body like curl --form-string ... -F attachment=@file.
func multipartBody(t *testing.T, fields map[string]string, attachment []byte) ([]byte, string) {
	t.Helper()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	for _, k := range []string{"token", "user", "message", "timestamp"} {
		if v, ok := fields[k]; ok {
			mw.WriteField(k, v)
		}
	}
	if attachment != nil {
		fw, _ := mw.CreateFormFile("attachment", "image.png")
		fw.Write(attachment)
	}
	mw.Close()
	return buf.Bytes(), mw.FormDataContentType()
}

func TestPushoverEndpointMultipart(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: func() time.Time { return time.Unix(42, 0) }}).Routes()
	post := func(body []byte, ct string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "/1/messages.json", bytes.NewReader(body))
		req.Header.Set("Content-Type", ct)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}
	// Binary data that contains "--" and CRLFs, as an image might.
	attachment := []byte("\x89PNG\r\n--\x00\xff\r\n\r\nmessage=nope")

	// Missing fields are refused up front, as for JSON and form bodies.
	body, ct := multipartBody(t, map[string]string{"user": "u", "message": "hi"}, attachment)
	if rec := post(body, ct); rec.Code != 400 || !strings.Contains(rec.Body.String(), "missing required field(s): token") {
		t.Fatalf("missing token: %d %s", rec.Code, rec.Body)
	}
	if rec := post(body, "multipart/form-data"); rec.Code != 400 || !strings.Contains(rec.Body.String(), "boundary") {
		t.Fatalf("no boundary: %d %s", rec.Code, rec.Body)
	}
	if q.Count(pendingDir) != 0 {
		t.Fatal("invalid request was queued")
	}

	// No timestamp: one part is added before the closing delimiter and every
	// original part, attachment included, keeps its exact bytes.
	body, ct = multipartBody(t, map[string]string{"token": "t", "user": "u", "message": "hi"}, attachment)
	if rec := post(body, ct); rec.Code != 200 {
		t.Fatalf("valid: %d %s", rec.Code, rec.Body)
	}
	it, _ := q.Peek()
	if it.ContentType != ct {
		t.Fatalf("content type = %q, want %q", it.ContentType, ct)
	}
	_, params, _ := mime.ParseMediaType(ct)
	closing := "--" + params["boundary"] + "--"
	if !bytes.HasPrefix(it.Body, body[:bytes.LastIndex(body, []byte(closing))]) ||
		!bytes.HasSuffix(it.Body, body[bytes.LastIndex(body, []byte(closing)):]) {
		t.Fatalf("original parts changed:\n%q", it.Body)
	}
	req := httptest.NewRequest("POST", "/", bytes.NewReader(it.Body))
	req.Header.Set("Content-Type", it.ContentType)
	if err := req.ParseMultipartForm(1 << 20); err != nil {
		t.Fatal(err)
	}
	if got := req.MultipartForm.Value; len(got["timestamp"]) != 1 || got["timestamp"][0] != "42" || req.FormValue("message") != "hi" {
		t.Fatalf("stored fields = %v", got)
	}
	f, _, _ := req.FormFile("attachment")
	if got, _ := io.ReadAll(f); !bytes.Equal(got, attachment) {
		t.Fatalf("attachment = %q", got)
	}
	q.Remove(it)

	// A client-supplied timestamp is kept and the body is stored unchanged.
	body, ct = multipartBody(t, map[string]string{"token": "t", "user": "u", "message": "hi", "timestamp": "7"}, nil)
	if rec := post(body, ct); rec.Code != 200 {
		t.Fatalf("with timestamp: %d %s", rec.Code, rec.Body)
	}
	if it, _ := q.Peek(); !bytes.Equal(it.Body, body) {
		t.Fatalf("body changed:\n%q", it.Body)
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

// Pushover parses the body by Content-Type only, so JSON labelled as a form
// is rejected. Uptime Kuma's webhook Custom Body is labelled that way unless
// Additional Headers sets Content-Type, so the error names the fix.
func TestPushoverEndpointJSONLabelledAsForm(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: func() time.Time { return time.Unix(42, 0) }}).Routes()
	post := func(body string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		h.ServeHTTP(rec, req)
		return rec
	}

	rec := post("{\n  \"token\": \"t\",\n  \"user\": \"u\",\n  \"message\": \"Pushover Queue Testing\",\n  \"priority\": 1,\n  \"sound\": \"siren\"\n}\n")
	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "missing required field(s): token, user, message; the body is JSON, so send it with Content-Type: application/json") {
		t.Fatalf("got %d %s", rec.Code, rec.Body)
	}
	if q.Count(pendingDir) != 0 {
		t.Fatal("JSON labelled as a form was queued")
	}

	// An incomplete form that isn't JSON gets the plain error.
	if rec := post("{x=1&user=u&message=hi"); rec.Code != 400 || strings.Contains(rec.Body.String(), "the body is JSON") {
		t.Fatalf("form starting with {: %d %s", rec.Code, rec.Body)
	}
	// A valid form body that happens to start with "{" is accepted.
	if rec := post("{x=1&token=t&user=u&message=hi"); rec.Code != 200 {
		t.Fatalf("form starting with {: %d %s", rec.Code, rec.Body)
	}
}

func TestUserAgent(t *testing.T) {
	for _, tc := range []struct{ client, want string }{
		{"", "pushover-queue"},
		{"Uptime-Kuma/2.5.12", "pushover-queue Uptime-Kuma/2.5.12"},
		{"  curl/8.7.1\t", "pushover-queue curl/8.7.1"},
		{"a\x00b\x7fc\u00e9d", "pushover-queue abcd"},
		{strings.Repeat("x", 1000), "pushover-queue " + strings.Repeat("x", maxUserAgent)},
	} {
		if got := userAgent(cleanUserAgent(tc.client)); got != tc.want {
			t.Errorf("client %q: got %q, want %q", tc.client, got, tc.want)
		}
	}

	// Sent directly to Pushover: the client's User-Agent follows ours.
	fake := &fakePushover{}
	api := httptest.NewServer(fake)
	defer api.Close()
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	for _, ua := range []string{"Uptime-Kuma/2.5.12", ""} {
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(`{"token":"t","user":"u","message":"hi"}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("User-Agent", ua)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("%d %s", rec.Code, rec.Body)
		}
	}
	startSender(t, q, api.URL)
	waitFor(t, func() bool { return len(fake.got()) == 2 })
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if got := strings.Join(fake.agents, ","); got != "pushover-queue Uptime-Kuma/2.5.12,pushover-queue" {
		t.Fatalf("User-Agents at Pushover = %s", got)
	}
}
