package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Pushover attachments are limited to 5 MB; leave room for the other fields.
const maxBodyBytes = 6 << 20

// Server never supplies or changes token and user: the client that sends a
// message decides which app and recipient it goes to, and those values travel
// unchanged in the stored body through every relay to Pushover.
type Server struct {
	Queue *Queue
	Log   *slog.Logger
	Now   func() time.Time
}

func (s *Server) Routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /1/messages.json", s.handlePushover)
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
// JSON, form and multipart bodies are all validated and stamped with the time
// they were received. Multipart bodies keep their original bytes (attachments
// included); a missing timestamp is added as one extra part.
func (s *Server) handlePushover(w http.ResponseWriter, r *http.Request) {
	id := newID()
	now := s.Now()
	m := Message{ID: id, ReceivedAt: now, Source: "pushover", ClientUserAgent: cleanUserAgent(r.UserAgent())}
	relay, fromRelay, err := parseRelayHeaders(r.Header, now)
	if err != nil {
		pushoverError(w, http.StatusBadRequest, id, err.Error())
		return
	}
	if fromRelay {
		m.Hops, m.ReceivedAt, m.Source = relay.hops, relay.receivedAt, relay.source
		m.ClientUserAgent = relay.clientUA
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
	mediaType, params, _ := mime.ParseMediaType(ct)

	switch mediaType {
	case "application/json":
		var fields map[string]any
		if err := json.Unmarshal(body, &fields); err != nil {
			pushoverError(w, http.StatusBadRequest, id, "invalid JSON: "+err.Error())
			return
		}
		get := func(k string) string { v, _ := fields[k].(string); return v }
		if msg := checkRequired(get); msg != "" {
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
		if msg := checkRequired(fields.Get); msg != "" {
			// Rejected like Pushover does, which parses by Content-Type
			// only. Name the likely cause: a JSON body sent without
			// Content-Type: application/json, as Uptime Kuma's webhook
			// Custom Body is unless Additional Headers sets it.
			if isJSONObject(body) {
				msg += "; the body is JSON, so send it with Content-Type: application/json"
			}
			pushoverError(w, http.StatusBadRequest, id, msg)
			return
		}
		if fields.Get("timestamp") == "" {
			fields.Set("timestamp", fmt.Sprint(now.Unix()))
		}
		body = []byte(fields.Encode())
	case "multipart/form-data":
		boundary := params["boundary"]
		fields, err := multipartFields(body, boundary)
		if err != nil {
			pushoverError(w, http.StatusBadRequest, id, "invalid multipart body: "+err.Error())
			return
		}
		if msg := checkRequired(fields.Get); msg != "" {
			pushoverError(w, http.StatusBadRequest, id, msg)
			return
		}
		if fields.Get("timestamp") == "" {
			body = appendMultipartField(body, boundary, "timestamp", fmt.Sprint(now.Unix()))
		}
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

// multipartFields returns the text fields of a multipart/form-data body.
// File parts (attachments) are skipped; the body itself is not changed.
func multipartFields(body []byte, boundary string) (url.Values, error) {
	if boundary == "" {
		return nil, errors.New("Content-Type has no boundary")
	}
	fields := url.Values{}
	mr := multipart.NewReader(bytes.NewReader(body), boundary)
	for {
		p, err := mr.NextPart()
		if err == io.EOF {
			return fields, nil
		}
		if err != nil {
			return nil, err
		}
		if p.FormName() == "" || p.FileName() != "" {
			continue
		}
		v, err := io.ReadAll(p)
		if err != nil {
			return nil, err
		}
		fields.Add(p.FormName(), string(v))
	}
}

// appendMultipartField inserts a text field just before the closing
// delimiter of a multipart body that multipartFields has already parsed, so
// every existing part keeps its exact bytes.
func appendMultipartField(body []byte, boundary, name, value string) []byte {
	closing := []byte("--" + boundary + "--")
	i := bytes.LastIndex(body, closing)
	if i < 0 {
		return body
	}
	part := fmt.Sprintf("--%s\r\nContent-Disposition: form-data; name=%q\r\n\r\n%s\r\n", boundary, name, value)
	out := make([]byte, 0, len(body)+len(part))
	out = append(out, body[:i]...)
	out = append(out, part...)
	return append(out, body[i:]...)
}

// checkRequired returns an error message if a field Pushover requires is
// missing, so such a message is refused instead of queued and failed later.
func checkRequired(get func(string) string) string {
	var missing []string
	for _, k := range []string{"token", "user", "message"} {
		if get(k) == "" {
			missing = append(missing, k)
		}
	}
	if len(missing) > 0 {
		return "missing required field(s): " + strings.Join(missing, ", ")
	}
	return ""
}

func (s *Server) enqueue(w http.ResponseWriter, m Message) {
	if err := s.Queue.Enqueue(m); err != nil {
		s.Log.Error("enqueue failed", "id", m.ID, "err", err)
		pushoverError(w, http.StatusInternalServerError, m.ID, "could not persist message")
		return
	}
	s.Log.Info("queued", "id", m.ID, "source", m.Source, "hops", m.Hops, "user_agent", m.ClientUserAgent)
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
		s.Log.Info("duplicate from relay, already queued", "id", m.ID, "source", m.Source, "hops", m.Hops, "user_agent", m.ClientUserAgent)
	} else {
		s.Log.Info("queued", "id", m.ID, "source", m.Source, "hops", m.Hops, "user_agent", m.ClientUserAgent)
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

// isJSONObject reports whether body, ignoring surrounding whitespace, is a
// single valid JSON object.
func isJSONObject(body []byte) bool {
	b := bytes.TrimSpace(body)
	return len(b) > 0 && b[0] == '{' && json.Valid(b)
}
