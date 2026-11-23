package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Pushover attachments are limited to 5 MB; leave room for the other fields.
const maxBodyBytes = 6 << 20

type Server struct {
	Queue       *Queue
	DefaultTok  string
	DefaultUser string
	// Relay is set when this instance forwards to an upstream
	// pushover-queue. token and user are then optional: the upstream fills
	// in its own defaults, so credentials can live only at the root.
	Relay bool
	Log   *slog.Logger
	Now   func() time.Time
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /1/messages.json", s.handlePushover)
	mux.HandleFunc("POST /uptime-kuma", s.handleUptimeKuma)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]int{
			"pending": s.Queue.Count(pendingDir),
			"failed":  s.Queue.Count(failedDir),
		})
	})
	return mux
}

// handlePushover is a drop-in for POST https://api.pushover.net/1/messages.json.
// JSON and form bodies are validated and stamped with the time they were
// received; multipart bodies (attachments) are forwarded byte-for-byte.
func (s *Server) handlePushover(w http.ResponseWriter, r *http.Request) {
	id := newID()
	now := s.Now()
	m := Message{ID: id, ReceivedAt: now, Source: "pushover"}
	relay, fromRelay, err := parseRelayHeaders(r.Header, now)
	if err != nil {
		pushoverError(w, http.StatusBadRequest, id, err.Error())
		return
	}
	if fromRelay {
		m.Hops, m.ReceivedAt, m.Source = relay.hops, relay.receivedAt, relay.source
		if relay.id != "" {
			m.ID = relay.id
		}
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		pushoverError(w, http.StatusRequestEntityTooLarge, m.ID, "request body too large")
		return
	}
	ct := r.Header.Get("Content-Type")
	mediaType, _, _ := mime.ParseMediaType(ct)

	switch mediaType {
	case "application/json":
		var fields map[string]any
		if err := json.Unmarshal(body, &fields); err != nil {
			pushoverError(w, http.StatusBadRequest, id, "invalid JSON: "+err.Error())
			return
		}
		get := func(k string) string { v, _ := fields[k].(string); return v }
		set := func(k, v string) { fields[k] = v }
		if msg := s.prepare(get, set); msg != "" {
			pushoverError(w, http.StatusBadRequest, id, msg)
			return
		}
		if _, ok := fields["timestamp"]; !ok {
			fields["timestamp"] = now.Unix()
		}
		body, _ = json.Marshal(fields)
		ct = "application/json"
	case "application/x-www-form-urlencoded":
		fields, err := url.ParseQuery(string(body))
		if err != nil {
			pushoverError(w, http.StatusBadRequest, id, "invalid form body: "+err.Error())
			return
		}
		if msg := s.prepare(fields.Get, fields.Set); msg != "" {
			pushoverError(w, http.StatusBadRequest, id, msg)
			return
		}
		if fields.Get("timestamp") == "" {
			fields.Set("timestamp", fmt.Sprint(now.Unix()))
		}
		body = []byte(fields.Encode())
	case "multipart/form-data":
		// Forwarded untouched, boundary and all.
	default:
		pushoverError(w, http.StatusUnsupportedMediaType, id, "unsupported Content-Type "+ct)
		return
	}

	m.ContentType, m.Body = ct, body
	if fromRelay && relay.id != "" {
		s.enqueueOnce(w, m)
		return
	}
	s.enqueue(w, m)
}

// prepare fills token/user from the configured defaults and checks the
// required fields, returning an error message if any are missing.
func (s *Server) prepare(get func(string) string, set func(string, string)) string {
	if get("token") == "" && s.DefaultTok != "" {
		set("token", s.DefaultTok)
	}
	if get("user") == "" && s.DefaultUser != "" {
		set("user", s.DefaultUser)
	}
	required := []string{"token", "user", "message"}
	if s.Relay {
		required = []string{"message"}
	}
	var missing []string
	for _, k := range required {
		if get(k) == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return "missing required field(s): " + strings.Join(missing, ", ")
	}
	return ""
}

// kumaPayload is Uptime Kuma's default Webhook (application/json) body.
type kumaPayload struct {
	Msg       string `json:"msg"`
	Heartbeat *struct {
		Status        int    `json:"status"`
		Timezone      string `json:"timezone"`
		LocalDateTime string `json:"localDateTime"`
	} `json:"heartbeat"`
	Monitor *struct {
		ID int `json:"id"`
	} `json:"monitor"`
}

const kumaUp = 1

// handleUptimeKuma accepts Uptime Kuma's Webhook notification and turns it
// into the same Pushover message Uptime Kuma's own Pushover provider sends.
//
// Query parameters: token, user (fall back to PUSHOVER_TOKEN/PUSHOVER_USER),
// sound_up (sound for UP events), base_url (adds a link to the monitor), and
// any other Pushover parameter (priority, sound, title, device, ttl, ...),
// which is passed through as-is.
func (s *Server) handleUptimeKuma(w http.ResponseWriter, r *http.Request) {
	id := newID()
	var p kumaPayload
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&p); err != nil {
		pushoverError(w, http.StatusBadRequest, id, "invalid Uptime Kuma webhook JSON: "+err.Error())
		return
	}
	q := r.URL.Query()
	now := s.Now()

	fields := map[string]any{}
	for k, v := range q {
		switch k {
		case "sound_up", "base_url":
		default:
			fields[k] = v[0]
		}
	}
	get := func(k string) string { v, _ := fields[k].(string); return v }
	set := func(k, v string) { fields[k] = v }

	message := p.Msg
	if hb := p.Heartbeat; hb != nil {
		if hb.Status == kumaUp && q.Get("sound_up") != "" {
			fields["sound"] = q.Get("sound_up")
		}
		message += fmt.Sprintf("\n<b>Time (%s)</b>: %s", hb.Timezone, hb.LocalDateTime)
	}
	fields["message"] = message
	fields["html"] = 1
	fields["timestamp"] = now.Unix()
	if base := q.Get("base_url"); base != "" && p.Monitor != nil {
		fields["url"] = fmt.Sprintf("%s/dashboard/%d", strings.TrimRight(base, "/"), p.Monitor.ID)
		fields["url_title"] = "Link to Monitor"
	}
	if get("priority") == "2" { // emergency priority requires retry/expire
		if get("retry") == "" {
			fields["retry"] = "30"
		}
		if get("expire") == "" {
			fields["expire"] = "3600"
		}
	}
	if msg := s.prepare(get, set); msg != "" {
		pushoverError(w, http.StatusBadRequest, id, msg)
		return
	}

	body, _ := json.Marshal(fields)
	s.enqueue(w, Message{ID: id, ReceivedAt: now, Source: "uptime-kuma", ContentType: "application/json", Body: body})
}

func (s *Server) enqueue(w http.ResponseWriter, m Message) {
	if err := s.Queue.Enqueue(m); err != nil {
		s.Log.Error("enqueue failed", "id", m.ID, "err", err)
		pushoverError(w, http.StatusInternalServerError, m.ID, "could not persist message")
		return
	}
	s.Log.Info("queued", "id", m.ID, "source", m.Source, "hops", m.Hops)
	writeJSON(w, http.StatusOK, map[string]any{"status": 1, "request": m.ID})
}

// enqueueOnce is enqueue for a message from a downstream relay, which may be
// a retry of one already stored.
func (s *Server) enqueueOnce(w http.ResponseWriter, m Message) {
	dup, err := s.Queue.EnqueueOnce(m)
	if err != nil {
		s.Log.Error("enqueue failed", "id", m.ID, "err", err)
		pushoverError(w, http.StatusInternalServerError, m.ID, "could not persist message")
		return
	}
	if dup {
		s.Log.Info("duplicate from relay, already queued", "id", m.ID, "source", m.Source, "hops", m.Hops)
	} else {
		s.Log.Info("queued", "id", m.ID, "source", m.Source, "hops", m.Hops)
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": 1, "request": m.ID})
}

func pushoverError(w http.ResponseWriter, code int, id, msg string) {
	writeJSON(w, code, map[string]any{"status": 0, "request": id, "errors": []string{msg}})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func newID() string {
	b := make([]byte, 16)
	rand.Read(b)
	return hex.EncodeToString(b)
}
