package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	pendingDir = "pending"
	failedDir  = "failed"
	tmpDir     = "tmp"
	lockFile   = ".lock"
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
//
// The sequence number lives in memory, so only one Queue may own a directory
// at a time; OpenQueue enforces this with a lock file.
type Queue struct {
	dir    string
	lock   *os.File
	mu     sync.Mutex
	seq    uint64
	notify chan struct{}

	// seen holds the IDs of messages accepted in the last dedupWindow, with
	// the hop count they arrived with. A relayed message seen again at the
	// same hop count is a retry from a downstream relay whose previous
	// attempt was stored but not acknowledged (e.g. the link dropped
	// mid-response), and is not queued twice. Seen at a different hop count,
	// it has come back around a relay loop. Kept in memory only.
	seen      map[string]seenMsg
	lastPrune time.Time
}

type seenMsg struct {
	at   time.Time
	hops int
}

// How long message IDs are remembered for de-duplication and loop detection.
const dedupWindow = 24 * time.Hour

// errRelayLoop is returned by EnqueueOnce for a message that has already
// passed through this node.
var errRelayLoop = errors.New("relay loop")

func OpenQueue(dir string) (*Queue, error) {
	if err := mkdirAllSync(dir); err != nil {
		return nil, err
	}
	lock, err := lockDir(dir)
	if err != nil {
		return nil, err
	}
	q := &Queue{dir: dir, lock: lock, notify: make(chan struct{}, 1), seen: map[string]seenMsg{}}
	if err := q.init(); err != nil {
		lock.Close()
		return nil, err
	}
	return q, nil
}

// lockDir takes an exclusive lock on dir, held until the returned file is
// closed (or the process exits). Two owners would hand out the same sequence
// numbers and overwrite each other's acknowledged messages.
func lockDir(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, lockFile), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%s is in use by another pushover-queue", dir)
		}
		return nil, fmt.Errorf("lock %s: %w", dir, err)
	}
	return f, nil
}

func (q *Queue) init() error {
	for _, d := range []string{pendingDir, failedDir, tmpDir} {
		if err := os.MkdirAll(filepath.Join(q.dir, d), 0o700); err != nil {
			return fmt.Errorf("create %s: %w", d, err)
		}
	}
	// Persist the subdirectories' entries before any message is
	// acknowledged into them.
	if err := syncDir(q.dir); err != nil {
		return err
	}

	// Leftovers in tmp/ are writes interrupted before they were acknowledged.
	leftovers, err := os.ReadDir(filepath.Join(q.dir, tmpDir))
	if err != nil {
		return err
	}
	for _, e := range leftovers {
		_ = os.Remove(filepath.Join(q.dir, tmpDir, e.Name()))
	}

	// Continue numbering after the highest existing file so new messages sort
	// after old ones and never collide with dead-lettered names.
	for _, sub := range []string{pendingDir, failedDir} {
		names, err := q.list(sub)
		if err != nil {
			return err
		}
		for _, n := range names {
			if s, err := strconv.ParseUint(strings.TrimSuffix(n, ".json"), 10, 64); err == nil && s > q.seq {
				q.seq = s
			}
		}
	}
	return nil
}

// Close releases the directory lock.
func (q *Queue) Close() error { return q.lock.Close() }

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

	if err := q.enqueueLocked(m); err != nil {
		return err
	}
	q.remember(m, time.Now())
	return nil
}

// EnqueueOnce is Enqueue for a message from a downstream relay, which may
// have been accepted already within dedupWindow. A retry (same ID, same hop
// count) is skipped and reported as a duplicate. The same ID at a different
// hop count means the message has come back around a relay loop, and
// errRelayLoop is returned.
func (q *Queue) EnqueueOnce(m Message) (dup bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now()
	if s, ok := q.seen[m.ID]; ok && now.Sub(s.at) < dedupWindow {
		if s.hops != m.Hops {
			return false, errRelayLoop
		}
		return true, nil
	}

	if err := q.enqueueLocked(m); err != nil {
		return false, err
	}
	q.remember(m, now)
	return false, nil
}

func (q *Queue) remember(m Message, now time.Time) {
	if now.Sub(q.lastPrune) > time.Hour {
		for id, s := range q.seen {
			if now.Sub(s.at) >= dedupWindow {
				delete(q.seen, id)
			}
		}
		q.lastPrune = now
	}
	q.seen[m.ID] = seenMsg{at: now, hops: m.Hops}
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
// Corrupt or unreadable files are moved to failed/ so they cannot block the
// queue. Other errors (e.g. the disk failing) are returned, to be retried.
func (q *Queue) Peek() (*Item, error) {
	for {
		names, err := q.list(pendingDir)
		if err != nil || len(names) == 0 {
			return nil, err
		}

		name := names[0]
		path := filepath.Join(q.dir, pendingDir, name)
		data, err := os.ReadFile(path)
		if err != nil {
			if _, lerr := os.Lstat(path); errors.Is(lerr, fs.ErrNotExist) {
				continue // moved away (e.g. by hand) since it was listed
			}
			if !errors.Is(err, fs.ErrPermission) && !errors.Is(err, fs.ErrNotExist) { // ErrNotExist: dangling symlink
				return nil, err
			}
			if ferr := q.Fail(&Item{name: name}, "unreadable queue file: "+err.Error()); ferr != nil {
				return nil, ferr
			}
			continue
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

// Len returns the number of messages in pending/ or failed/.
func (q *Queue) Len(sub string) (int, error) {
	names, err := q.list(sub)
	return len(names), err
}

// Count is Len for logging, where a read error just shows as 0.
func (q *Queue) Count(sub string) int {
	n, _ := q.Len(sub)
	return n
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

// mkdirAllSync is os.MkdirAll, plus an fsync of the parent of each directory
// it creates, so a new DATA_DIR itself survives a power loss.
func mkdirAllSync(dir string) error {
	var created []string
	for d := filepath.Clean(dir); ; d = filepath.Dir(d) {
		if _, err := os.Stat(d); err == nil || filepath.Dir(d) == d {
			break
		}
		created = append(created, d)
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	for _, d := range created {
		if err := syncDir(filepath.Dir(d)); err != nil {
			return err
		}
	}
	return nil
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
