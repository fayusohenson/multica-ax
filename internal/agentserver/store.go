package agentserver

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/fayusohenson/multica-ax/internal/agentapi"
)

// sessionMeta is the persisted part of a session.
type sessionMeta struct {
	agentapi.Session
	// State is opaque harness state carried between turns.
	State string `json:"state,omitempty"`
	// TurnStart is how many events existed when the running turn began, so
	// restart recovery can tell whether that turn already ended.
	TurnStart int `json:"turn_start,omitempty"`
}

// session is one session's in-memory state, mirrored to dir.
type session struct {
	dir string

	mu       sync.Mutex
	meta     sessionMeta
	events   []agentapi.Event
	messages []agentapi.Message
	// changed is closed and replaced whenever events or busy change.
	changed chan struct{}
	cancel  func()
	// aborted records that the bridge asked for the running turn to stop, as
	// opposed to the server shutting down underneath it.
	aborted bool
}

func newSessionID() string {
	b := make([]byte, 12)
	_, _ = rand.Read(b)
	return "ses_" + hex.EncodeToString(b)
}

func createSession(root string, meta sessionMeta) (*session, error) {
	s := &session{dir: filepath.Join(root, meta.ID), meta: meta, changed: make(chan struct{})}
	if err := os.MkdirAll(s.dir, 0o700); err != nil {
		return nil, err
	}
	return s, s.saveMeta()
}

// loadSessions reads every session under root. A session that was busy when
// the server stopped gets a terminal error event unless its turn had already
// recorded one: the turn is gone, but it must still end exactly once. A
// directory without session.json is a creation that crashed before it was
// acknowledged, so it is skipped.
func loadSessions(root string, logger *slog.Logger) (map[string]*session, error) {
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return map[string]*session{}, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[string]*session{}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		s := &session{dir: filepath.Join(root, entry.Name()), changed: make(chan struct{})}
		data, err := os.ReadFile(filepath.Join(s.dir, "session.json"))
		if errors.Is(err, fs.ErrNotExist) {
			logger.Warn("skip session without session.json", "dir", s.dir)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("load session %s: %w", entry.Name(), err)
		}
		if err := json.Unmarshal(data, &s.meta); err != nil {
			return nil, fmt.Errorf("load session %s: %w", entry.Name(), err)
		}
		if err := readJSONL(filepath.Join(s.dir, "events.jsonl"), &s.events); err != nil {
			return nil, fmt.Errorf("load session %s events: %w", entry.Name(), err)
		}
		if err := readJSONL(filepath.Join(s.dir, "messages.jsonl"), &s.messages); err != nil {
			return nil, fmt.Errorf("load session %s messages: %w", entry.Name(), err)
		}
		if s.meta.Busy {
			s.meta.Busy = false
			var err error
			if !turnEnded(s.events[min(s.meta.TurnStart, len(s.events)):]) {
				err = s.appendEvent(agentapi.Event{Kind: agentapi.EventError, Text: "the agent server restarted during the turn"})
			}
			if err = errors.Join(err, s.saveMeta()); err != nil {
				return nil, fmt.Errorf("recover session %s: %w", s.meta.ID, err)
			}
		}
		out[s.meta.ID] = s
	}
	return out, nil
}

// turnEnded reports whether a turn's events already contain its terminal one.
func turnEnded(events []agentapi.Event) bool {
	return slices.ContainsFunc(events, agentapi.Event.Terminal)
}

// readJSONL decodes one value per line into out. A torn final line from a
// crash mid-write is dropped.
func readJSONL[T any](path string, out *[]T) error {
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	scanner := bufio.NewScanner(f)
	scanner.Buffer(nil, 64<<20)
	for scanner.Scan() {
		var v T
		if json.Unmarshal(scanner.Bytes(), &v) != nil {
			break
		}
		*out = append(*out, v)
	}
	return scanner.Err()
}

// appendJSONL appends v as one line. A failed write is truncated away so the
// next line does not land after a torn one, which readJSONL would stop at.
func appendJSONL(path string, v any) error {
	line, err := json.Marshal(v)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return errors.Join(err, f.Close())
	}
	if _, werr := f.Write(append(line, '\n')); werr != nil {
		return errors.Join(werr, f.Truncate(info.Size()), f.Close())
	}
	return f.Close()
}

// saveMeta atomically rewrites session.json. s.mu must be held, or s must not
// be shared yet.
func (s *session) saveMeta() error {
	data, err := json.Marshal(s.meta)
	if err != nil {
		return err
	}
	tmp := filepath.Join(s.dir, "session.json.tmp")
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(s.dir, "session.json"))
}

// appendEvent assigns e the next ID, persists it, then publishes it and wakes
// waiters. s.mu must be held. Persisting first keeps IDs durable: a client
// never sees an ID that a crash could make the server hand out again, so an
// event that cannot be persisted is not published at all.
func (s *session) appendEvent(e agentapi.Event) error {
	e.ID = strconv.Itoa(len(s.events) + 1)
	if e.Time.IsZero() {
		e.Time = time.Now().UTC()
	}
	if err := appendJSONL(filepath.Join(s.dir, "events.jsonl"), e); err != nil {
		return err
	}
	s.events = append(s.events, e)
	s.notify()
	return nil
}

func (s *session) appendMessage(role, text string) (agentapi.Message, error) {
	m := agentapi.Message{
		ID:   "msg_" + strconv.Itoa(len(s.messages)+1),
		Role: role,
		Text: text,
		Time: time.Now().UTC(),
	}
	if err := appendJSONL(filepath.Join(s.dir, "messages.jsonl"), m); err != nil {
		return m, err
	}
	s.messages = append(s.messages, m)
	return m, nil
}

// notify wakes everyone waiting on s.changed. s.mu must be held.
func (s *session) notify() {
	close(s.changed)
	s.changed = make(chan struct{})
}
