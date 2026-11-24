package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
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
	"testing/iotest"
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
	q.Close()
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
	q.Close()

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
		w.Write([]byte(`{"status":1,"request":"x"}`))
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
		{"proxy problem+json 403", 403, `{"type":"about:blank","title":"Forbidden","status":403}`, retryLater},
		{"problem+json with errors", 403, `{"title":"Forbidden","status":403,"errors":[{"detail":"no"}]}`, retryLater},
		{"status 1 without request", 200, `{"status":1,"errors":null}`, retryLater},
		{"status 0 with errors object", 403, `{"status":0,"errors":{"detail":"no"}}`, retryLater},
		{"status 0 with empty errors", 400, `{"status":0,"errors":[]}`, retryLater},
		{"blank request", 200, `{"status":1,"request":"  "}`, retryLater},
		{"null error entry", 403, `{"status":0,"errors":[null]}`, retryLater},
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

func TestDataDirIsLocked(t *testing.T) {
	dir := t.TempDir()
	q, err := OpenQueue(dir)
	if err != nil {
		t.Fatal(err)
	}

	_, err = OpenQueue(dir)

	if err == nil {
		t.Fatal("second queue opened on a data directory already in use")
	}

	q.Close()
	q, err = OpenQueue(dir)
	if err != nil {
		t.Fatalf("reopen after Close: %v", err)
	}
	q.Close()
}

func TestUnreadableFileDoesNotBlockQueue(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any file")
	}
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	head := filepath.Join(dir, pendingDir, "00000000000000000000.json")
	os.WriteFile(head, []byte("{}"), 0o000)
	q.Enqueue(msg("ok"))

	it, err := q.Peek()

	if err != nil || it == nil || it.ID != "ok" {
		t.Fatalf("Peek = %v, %v", it, err)
	}
	if q.Count(failedDir) != 1 {
		t.Fatal("unreadable file not moved to failed/")
	}
}

func TestMessageExpiringDuringPacingIsNotSent(t *testing.T) {
	fake := &fakePushover{}
	api := httptest.NewServer(fake)
	defer api.Close()
	q, _ := OpenQueue(t.TempDir())
	q.Enqueue(msg("first"))
	q.Enqueue(msg("second"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Sender{Queue: q, Client: api.Client(), APIURL: api.URL, MinBackoff: time.Millisecond,
		MaxBackoff: time.Millisecond, MaxAge: 100 * time.Millisecond, SendInterval: 400 * time.Millisecond, Log: discard}

	go s.Run(ctx)

	waitFor(t, func() bool { return q.Count(pendingDir) == 0 })
	if got := fake.got(); len(got) != 1 || got[0] != "first" {
		t.Fatalf("delivered %v, want only first", got)
	}
	if q.Count(failedDir) != 1 {
		t.Fatal("expired message not moved to failed/")
	}
}

func TestThrottlingIsNotTreatedAsQuota(t *testing.T) {
	for _, tc := range []struct {
		name     string
		relay    bool
		header   string
		body     string
		min, max time.Duration
	}{
		{"proxy with Retry-After", false, "10", "Too Many Requests", 9 * time.Second, 10 * time.Second},
		{"proxy without Retry-After", false, "", "Too Many Requests", 0, 0},
		{"relay upstream", true, "", `{"status":0,"errors":["slow down"]}`, 0, 0},
		{"proxy problem+json", false, "10", `{"type":"about:blank","title":"Too Many Requests","status":429}`, 9 * time.Second, 10 * time.Second},
		{"problem+json with errors", false, "10", `{"title":"Too Many Requests","status":429,"errors":["slow down"]}`, 9 * time.Second, 10 * time.Second},
	} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.header != "" {
				w.Header().Set("Retry-After", tc.header)
			}
			w.WriteHeader(http.StatusTooManyRequests)
			w.Write([]byte(tc.body))
		}))
		s := &Sender{Client: api.Client(), APIURL: api.URL, Relay: tc.relay, MaxBackoff: time.Minute, Log: discard}

		res := s.deliver(context.Background(), &Item{Message: msg("x")})

		api.Close()
		if res.outcome != retryLater || res.after < tc.min || res.after > tc.max {
			t.Errorf("%s: outcome=%v after=%s", tc.name, res.outcome, res.after)
		}
	}
}

func TestBase64AttachmentFits(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	attachment := make([]byte, 5<<20) // Pushover's limit is 5 MB
	body, _ := json.Marshal(map[string]any{"token": "t", "user": "u", "message": "hi",
		"attachment_base64": attachment, "attachment_type": "image/jpeg"})
	req := httptest.NewRequest("POST", "/1/messages.json", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestStoredBodyFitsNextHop(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	build := func(attachment int) (*bytes.Buffer, string) {
		var buf bytes.Buffer
		mw := multipart.NewWriter(&buf)
		mw.SetBoundary("b0undary")
		mw.WriteField("token", "t")
		mw.WriteField("user", "u")
		mw.WriteField("message", "hi")
		fw, _ := mw.CreateFormFile("attachment", "a.bin")
		fw.Write(make([]byte, attachment))
		mw.Close()
		return &buf, mw.FormDataContentType()
	}
	small, _ := build(0)
	body, ct := build(maxBodyBytes - small.Len()) // exactly at the cap, no timestamp yet
	req := httptest.NewRequest("POST", "/1/messages.json", body)
	req.Header.Set("Content-Type", ct)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code == 200 {
		it, _ := q.Peek()
		if len(it.Body) > maxBodyBytes {
			t.Fatalf("stored %d bytes, more than the next hop accepts (%d)", len(it.Body), maxBodyBytes)
		}
	} else if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestInterruptedUploadIsRetryable(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	body := io.MultiReader(strings.NewReader(`{"token":"t",`), iotest.ErrReader(errors.New("connection reset")))
	req := httptest.NewRequest("POST", "/1/messages.json", body)
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	// A 4xx with status 0 would make a sending relay drop the message into
	// failed/; a 5xx makes it retry.
	if rec.Code < 500 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestManualReplayWhileIdle(t *testing.T) {
	fake := &fakePushover{}
	api := httptest.NewServer(fake)
	defer api.Close()
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	startSender(t, q, api.URL)
	time.Sleep(50 * time.Millisecond) // sender is idle, waiting for work
	data, _ := json.Marshal(msg("replayed"))

	// An operator moves a fixed message from failed/ back into pending/.
	os.WriteFile(filepath.Join(dir, pendingDir, "00000000000000000042.json"), data, 0o600)

	waitFor(t, func() bool { return len(fake.got()) == 1 })
}

func TestTruncatedResponseIsRetried(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "100")
		w.Write([]byte(`{"status":1,"request":"x"}`)) // connection drops before the rest
	}))
	defer api.Close()
	s := &Sender{Client: api.Client(), APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}

	res := s.deliver(context.Background(), &Item{Message: msg("x")})

	if res.outcome != retryLater {
		t.Fatalf("outcome = %v (%s), want retryLater", res.outcome, res.reason)
	}
}

// lineCounter counts log lines.
type lineCounter struct {
	mu sync.Mutex
	n  int
}

func (c *lineCounter) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n += bytes.Count(p, []byte("\n"))
	return len(p), nil
}

func TestExpiredMessageThatCannotBeMovedBacksOff(t *testing.T) {
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	old := msg("old")
	old.ReceivedAt = time.Now().Add(-time.Hour)
	q.Enqueue(old)
	os.RemoveAll(filepath.Join(dir, failedDir)) // moving to failed/ now fails
	logs := &lineCounter{}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	s := &Sender{Queue: q, MinBackoff: time.Second, MaxBackoff: time.Second, MaxAge: time.Minute,
		Log: slog.New(slog.NewTextHandler(logs, nil))}

	s.Run(ctx)

	if logs.n > 2 {
		t.Fatalf("%d failed attempts in 100ms, want backoff between them", logs.n)
	}
}

func TestPercentEncodedBase64AttachmentFits(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	attachment := make([]byte, 5<<20)
	for i := range attachment {
		attachment[i] = 0xff // base64 "////…": every character needs escaping, even re-encoded
	}
	var b64 bytes.Buffer
	enc := base64.NewEncoder(base64.StdEncoding, &b64)
	enc.Write(attachment)
	enc.Close()
	var body bytes.Buffer
	body.WriteString("token=t&user=u&message=hi&attachment_type=image%2Fpng&attachment_base64=")
	const hex = "0123456789ABCDEF"
	for _, c := range b64.Bytes() { // some clients percent-encode every byte
		body.Write([]byte{'%', hex[c>>4], hex[c&15]})
	}
	req := httptest.NewRequest("POST", "/1/messages.json", &body)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("%d %.200s", rec.Code, rec.Body)
	}
	if it, _ := q.Peek(); len(it.Body) > maxFormBytes {
		t.Fatalf("stored %d bytes, more than the next hop accepts", len(it.Body))
	}
}

func TestMultipartTimestampIgnoresEpilogue(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	var buf bytes.Buffer
	mw := multipart.NewWriter(&buf)
	mw.SetBoundary("b0undary")
	mw.WriteField("token", "t")
	mw.WriteField("user", "u")
	mw.WriteField("message", "hi")
	mw.Close()
	buf.WriteString("epilogue mentioning\r\n--b0undary--\r\n") // after the real end
	req := httptest.NewRequest("POST", "/1/messages.json", &buf)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != 200 {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	it, _ := q.Peek()
	fields, err := multipartFields(it.Body, "b0undary")
	if err != nil || fields.Get("timestamp") == "" {
		t.Fatalf("timestamp not visible to the parser: %v %v", fields, err)
	}
}

func TestJSONLabelledAsFormWithPercentGetsHint(t *testing.T) {
	q, _ := OpenQueue(t.TempDir())
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	req := httptest.NewRequest("POST", "/1/messages.json",
		strings.NewReader(`{"token":"t","user":"u","message":"Disk 95% full"}`))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, req)

	if rec.Code != 400 || !strings.Contains(rec.Body.String(), "send it with Content-Type: application/json") {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestResponseMustBeReadCompletely(t *testing.T) {
	padded := `{"status":1,"request":"x"}` + strings.Repeat(" ", 70<<10)
	for _, tc := range []struct {
		name, body string
		length     int
	}{
		{"trailing garbage past the read limit", padded + "<html>", 0},
		{"cut off past the read limit", padded, len(padded) + 100},
	} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if tc.length > 0 {
				w.Header().Set("Content-Length", fmt.Sprint(tc.length))
			}
			w.Write([]byte(tc.body))
		}))
		s := &Sender{Client: api.Client(), APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}

		res := s.deliver(context.Background(), &Item{Message: msg("x")})

		api.Close()
		if res.outcome != retryLater {
			t.Errorf("%s: outcome = %v, want retryLater", tc.name, res.outcome)
		}
	}
}

func TestReplayDuringPacingKeepsOrder(t *testing.T) {
	fake := &fakePushover{}
	api := httptest.NewServer(fake)
	defer api.Close()
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	q.Enqueue(msg("a"))
	q.Enqueue(msg("c"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s := &Sender{Queue: q, Client: api.Client(), APIURL: api.URL, MinBackoff: time.Millisecond,
		MaxBackoff: time.Millisecond, SendInterval: 300 * time.Millisecond, Log: discard}
	go s.Run(ctx)
	waitFor(t, func() bool { return len(fake.got()) == 1 })
	data, _ := json.Marshal(msg("b"))

	// Replayed while the sender waits to send c; it sorts before c.
	os.WriteFile(filepath.Join(dir, pendingDir, "00000000000000000000.json"), data, 0o600)

	waitFor(t, func() bool { return len(fake.got()) == 3 })
	if got := strings.Join(fake.got(), ","); got != "a,b,c" {
		t.Fatalf("order = %s", got)
	}
}

func TestDeliveryErrorsDoNotLeakCredentials(t *testing.T) {
	s := &Sender{Client: &http.Client{Timeout: time.Second}, APIURL: "http://user:secret@127.0.0.1:1/x?key=secret",
		MaxBackoff: time.Minute, Log: discard}

	res := s.deliver(context.Background(), &Item{Message: msg("x")})

	if res.outcome != retryLater || strings.Contains(res.reason, "secret") {
		t.Fatalf("outcome=%v reason=%s", res.outcome, res.reason)
	}
}

func TestMultipartTimestampKeepsBodyValid(t *testing.T) {
	const parts = "--b0undary\r\nContent-Disposition: form-data; name=\"token\"\r\n\r\nt\r\n" +
		"--b0undary\r\nContent-Disposition: form-data; name=\"user\"\r\n\r\nu\r\n" +
		"--b0undary\r\nContent-Disposition: form-data; name=\"message\"\r\n\r\nhi\r\n" +
		"--b0undary--\r\n"
	for _, tc := range []struct{ name, body string }{
		{"close-like line in preamble", "--b0undary--not-the-end\r\n" + parts},
		{"LF line endings", strings.ReplaceAll(parts, "\r\n", "\n")},
		{"bare LF before close-like text in a part", strings.Replace(parts, "\r\nhi\r\n", "\r\nhi\n--b0undary--\r\n", 1)},
	} {
		q, _ := OpenQueue(t.TempDir())
		h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
		req := httptest.NewRequest("POST", "/1/messages.json", strings.NewReader(tc.body))
		req.Header.Set("Content-Type", "multipart/form-data; boundary=b0undary")
		rec := httptest.NewRecorder()

		h.ServeHTTP(rec, req)

		if rec.Code != 200 {
			t.Errorf("%s: %d %s", tc.name, rec.Code, rec.Body)
			continue
		}
		it, _ := q.Peek()
		fields, err := multipartFields(it.Body, "b0undary")
		if err != nil || fields.Get("timestamp") == "" || fields.Get("message") == "" {
			t.Errorf("%s: next hop parses %v, %v", tc.name, fields, err)
		}
	}
}

func TestRetryAfterIsHonored(t *testing.T) {
	reset := fmt.Sprint(time.Now().Add(20 * time.Hour).Unix())
	padded := `{"status":0,"errors":["x"]}` + strings.Repeat(" ", 70<<10)
	for _, tc := range []struct {
		name        string
		code        int
		contentType string
		body        string
		length      int
	}{
		{"problem+json 429 with forwarded quota header", 429, "application/problem+json",
			`{"title":"Too Many Requests","status":429}`, 0},
		{"429 with oversized body", 429, "", padded + "x", 0},
		{"429 with cut-off body", 429, "", padded, len(padded) + 100},
		{"503", 503, "", "busy", 0},
	} {
		api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Retry-After", "120")
			w.Header().Set("X-Limit-App-Reset", reset)
			if tc.contentType != "" {
				w.Header().Set("Content-Type", tc.contentType)
			}
			if tc.length > 0 {
				w.Header().Set("Content-Length", fmt.Sprint(tc.length))
			}
			w.WriteHeader(tc.code)
			w.Write([]byte(tc.body))
		}))
		s := &Sender{Client: api.Client(), APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}

		res := s.deliver(context.Background(), &Item{Message: msg("x")})

		api.Close()
		if res.outcome != retryLater || res.after < 119*time.Second || res.after > 120*time.Second {
			t.Errorf("%s: outcome=%v after=%s", tc.name, res.outcome, res.after)
		}
	}
}

func TestStatusReportsUnreadableQueue(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read any directory")
	}
	dir := t.TempDir()
	q, _ := OpenQueue(dir)
	q.Enqueue(msg("x"))
	h := (&Server{Queue: q, Log: discard, Now: time.Now}).Routes()
	os.Chmod(filepath.Join(dir, pendingDir), 0o000)
	defer os.Chmod(filepath.Join(dir, pendingDir), 0o700)
	rec := httptest.NewRecorder()

	h.ServeHTTP(rec, httptest.NewRequest("GET", "/status", nil))

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
}

func TestRetryAfterZeroIsNotQuota(t *testing.T) {
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "0")
		w.Header().Set("X-Limit-App-Reset", fmt.Sprint(time.Now().Add(20*time.Hour).Unix()))
		w.WriteHeader(http.StatusTooManyRequests)
		w.Write([]byte("slow down"))
	}))
	defer api.Close()
	s := &Sender{Client: api.Client(), APIURL: api.URL, MaxBackoff: time.Minute, Log: discard}

	res := s.deliver(context.Background(), &Item{Message: msg("x")})

	if res.outcome != retryLater || res.after != 0 {
		t.Fatalf("outcome=%v after=%s, want the normal backoff", res.outcome, res.after)
	}
}

func TestRetryAfterParsing(t *testing.T) {
	for _, tc := range []struct {
		v    string
		want time.Duration
		ok   bool
	}{
		{"", 0, false},
		{"soon", 0, false},
		{"-5", 0, false},
		{"0", 0, true},
		{"120", 2 * time.Minute, true},
		{"4294967296", quotaFallbackWait, true},
		{"99999999999999999999999", quotaFallbackWait, true},
	} {
		d, ok := retryAfter(tc.v)

		if d != tc.want || ok != tc.ok {
			t.Errorf("retryAfter(%q) = %s, %v; want %s, %v", tc.v, d, ok, tc.want, tc.ok)
		}
	}
}
