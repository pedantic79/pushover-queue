package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	pendingDir = "pending"
	failedDir  = "failed"
	tmpDir     = "tmp"
)

// Message is one Pushover API request, stored exactly as it will be sent.
type Message struct {
	ID          string    `json:"id"`
	ReceivedAt  time.Time `json:"received_at"`
	Source      string    `json:"source"`
	ContentType string    `json:"content_type"`
	Body        []byte    `json:"body"`
	// Hops is how many pushover-queue relays this message has already passed
	// through before reaching this one (0 = received from a client).
	Hops int `json:"hops,omitempty"`
	// ClientUserAgent is the User-Agent of the client that first sent the
	// message (e.g. "Uptime-Kuma/2.5.12"), kept across relays and appended
	// to this service's own User-Agent when the message is sent on.
	ClientUserAgent string `json:"client_user_agent,omitempty"`
}

// Item is a Message read back from the queue, tied to its file.
type Item struct {
	Message
	name string
}

// Queue is a durable FIFO backed by one file per message.
//
// Files are named by a zero-padded, monotonically increasing sequence number,
// so the lexical order of the pending directory is the order in which messages
// were accepted. A message is written to tmp/, fsynced, then renamed into
// pending/ before the HTTP request is acknowledged, so an acknowledged message
// survives a crash or restart.
type Queue struct {
	dir    string
	mu     sync.Mutex
	seq    uint64
	notify chan struct{}

	// seen holds the IDs of relayed messages accepted in the last
	// dedupWindow, so a retry from a downstream relay whose previous attempt
	// was stored but not acknowledged (e.g. the link dropped mid-response)
	// is not queued twice. Kept in memory only.
	seen      map[string]time.Time
	lastPrune time.Time
}

// How long relayed message IDs are remembered for de-duplication.
const dedupWindow = 24 * time.Hour

func OpenQueue(dir string) (*Queue, error) {
	for _, d := range []string{pendingDir, failedDir, tmpDir} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return nil, fmt.Errorf("create %s: %w", d, err)
		}
	}
	// Leftovers in tmp/ are writes interrupted before they were acknowledged.
	leftovers, err := os.ReadDir(filepath.Join(dir, tmpDir))
	if err != nil {
		return nil, err
	}
	for _, e := range leftovers {
		_ = os.Remove(filepath.Join(dir, tmpDir, e.Name()))
	}

	q := &Queue{dir: dir, notify: make(chan struct{}, 1), seen: map[string]time.Time{}}
	// Continue numbering after the highest existing file so new messages sort
	// after old ones and never collide with dead-lettered names.
	for _, sub := range []string{pendingDir, failedDir} {
		names, err := q.list(sub)
		if err != nil {
			return nil, err
		}
		for _, n := range names {
			if s, err := strconv.ParseUint(strings.TrimSuffix(n, ".json"), 10, 64); err == nil && s > q.seq {
				q.seq = s
			}
		}
	}
	return q, nil
}

func (q *Queue) list(sub string) ([]string, error) {
	entries, err := os.ReadDir(filepath.Join(q.dir, sub))
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".json") {
			names = append(names, e.Name())
		}
	}
	sort.Strings(names)
	return names, nil
}

// Enqueue durably appends m to the tail of the queue.
func (q *Queue) Enqueue(m Message) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.enqueueLocked(m)
}

// EnqueueOnce is Enqueue, except that a message whose ID was already accepted
// through EnqueueOnce within dedupWindow is skipped and reported as a
// duplicate.
func (q *Queue) EnqueueOnce(m Message) (dup bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := time.Now()
	if t, ok := q.seen[m.ID]; ok && now.Sub(t) < dedupWindow {
		return true, nil
	}
	if err := q.enqueueLocked(m); err != nil {
		return false, err
	}
	if now.Sub(q.lastPrune) > time.Hour {
		for id, t := range q.seen {
			if now.Sub(t) >= dedupWindow {
				delete(q.seen, id)
			}
		}
		q.lastPrune = now
	}
	q.seen[m.ID] = now
	return false, nil
}

func (q *Queue) enqueueLocked(m Message) error {
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	q.seq++
	name := fmt.Sprintf("%020d.json", q.seq)
	tmp := filepath.Join(q.dir, tmpDir, name)
	if err := writeFileSync(tmp, data); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, filepath.Join(q.dir, pendingDir, name)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := syncDir(filepath.Join(q.dir, pendingDir)); err != nil {
		return err
	}
	select {
	case q.notify <- struct{}{}:
	default:
	}
	return nil
}

// Notify fires (coalesced) after each Enqueue.
func (q *Queue) Notify() <-chan struct{} { return q.notify }

// Peek returns the oldest pending message, or nil if the queue is empty.
// Unreadable files are moved to failed/ so they cannot block the queue.
func (q *Queue) Peek() (*Item, error) {
	for {
		names, err := q.list(pendingDir)
		if err != nil || len(names) == 0 {
			return nil, err
		}
		name := names[0]
		data, err := os.ReadFile(filepath.Join(q.dir, pendingDir, name))
		if err != nil {
			return nil, err
		}
		var m Message
		if err := json.Unmarshal(data, &m); err != nil {
			if ferr := q.Fail(&Item{name: name}, "corrupt queue file: "+err.Error()); ferr != nil {
				return nil, ferr
			}
			continue
		}
		return &Item{Message: m, name: name}, nil
	}
}

// Remove deletes a delivered message.
func (q *Queue) Remove(it *Item) error {
	if err := os.Remove(filepath.Join(q.dir, pendingDir, it.name)); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(filepath.Join(q.dir, pendingDir))
}

// Fail moves a message that can never be delivered to failed/, with the
// reason alongside it, so it stops blocking the messages behind it.
func (q *Queue) Fail(it *Item, reason string) error {
	base := strings.TrimSuffix(it.name, ".json")
	_ = writeFileSync(filepath.Join(q.dir, failedDir, base+".reason.txt"), []byte(reason+"\n"))
	if err := os.Rename(filepath.Join(q.dir, pendingDir, it.name), filepath.Join(q.dir, failedDir, it.name)); err != nil {
		return err
	}
	if err := syncDir(filepath.Join(q.dir, pendingDir)); err != nil {
		return err
	}
	return syncDir(filepath.Join(q.dir, failedDir))
}

// Count returns the number of messages in pending/ or failed/.
func (q *Queue) Count(sub string) int {
	names, _ := q.list(sub)
	return len(names)
}

func writeFileSync(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
