// Package store provides a durable event store: a write-ahead log in front of
// an in-memory table that is flushed to immutable columnar segment files.
package store

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/Striv11/funnelcake/columnar"
)

const maxRecord = 64 << 20

// Store is safe for concurrent use.
type Store struct {
	mu        sync.Mutex
	dir       string
	threshold int
	gen       uint64
	wal       *os.File
	mem       []columnar.Event
	segs      []string // segment paths, oldest first
}

func walPath(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("wal-%06d.log", gen))
}
func segPath(dir string, gen uint64) string {
	return filepath.Join(dir, fmt.Sprintf("seg-%06d.fcs", gen))
}

// Open opens (or creates) a store in dir, replaying any WAL left by a crash.
// The memtable is flushed once it holds at least threshold events.
func Open(dir string, threshold int) (*Store, error) {
	if threshold < 1 {
		return nil, fmt.Errorf("store: threshold must be >= 1")
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, threshold: threshold}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var segGens, walGens []uint64
	for _, e := range entries {
		n := e.Name()
		switch {
		case strings.HasPrefix(n, "seg-") && strings.HasSuffix(n, ".fcs"):
			if g, err := strconv.ParseUint(n[4:len(n)-4], 10, 64); err == nil {
				segGens = append(segGens, g)
			}
		case strings.HasPrefix(n, "wal-") && strings.HasSuffix(n, ".log"):
			if g, err := strconv.ParseUint(n[4:len(n)-4], 10, 64); err == nil {
				walGens = append(walGens, g)
			}
		case strings.HasSuffix(n, ".tmp"):
			os.Remove(filepath.Join(dir, n)) // interrupted flush
		}
	}
	sort.Slice(segGens, func(i, j int) bool { return segGens[i] < segGens[j] })
	sort.Slice(walGens, func(i, j int) bool { return walGens[i] < walGens[j] })
	flushed := map[uint64]bool{}
	for _, g := range segGens {
		s.segs = append(s.segs, segPath(dir, g))
		flushed[g] = true
		if g >= s.gen {
			s.gen = g + 1
		}
	}
	for _, g := range walGens {
		if flushed[g] { // crashed after segment landed but before WAL removal
			os.Remove(walPath(dir, g))
			continue
		}
		evs, err := replay(walPath(dir, g))
		if err != nil {
			return nil, err
		}
		s.mem = append(s.mem, evs...)
		if g >= s.gen {
			s.gen = g
		}
	}
	// Keep appending to the newest unflushed WAL (or start a fresh one).
	f, err := os.OpenFile(walPath(dir, s.gen), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	s.wal = f
	// Older unflushed WALs are folded into the current one so one gen == one WAL.
	for _, g := range walGens {
		if g < s.gen && !flushed[g] {
			if err := s.rewriteWAL(); err != nil {
				return nil, err
			}
			for _, h := range walGens {
				if h != s.gen {
					os.Remove(walPath(dir, h))
				}
			}
			break
		}
	}
	if len(s.mem) >= s.threshold {
		if err := s.flushLocked(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// rewriteWAL replaces the current WAL contents with the memtable.
func (s *Store) rewriteWAL() error {
	s.wal.Close()
	p := walPath(s.dir, s.gen)
	tmp := p + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if len(s.mem) > 0 {
		if _, err := f.Write(encodeRecord(s.mem)); err != nil {
			f.Close()
			return err
		}
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	f.Close()
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	s.wal, err = os.OpenFile(p, os.O_RDWR|os.O_APPEND, 0o644)
	return err
}

func encodeRecord(evs []columnar.Event) []byte {
	payload, _ := json.Marshal(evs)
	buf := make([]byte, 8+len(payload))
	binary.LittleEndian.PutUint32(buf[0:], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[4:], crc32.ChecksumIEEE(payload))
	copy(buf[8:], payload)
	return buf
}

// replay reads whole, checksummed records and truncates a torn tail.
func replay(path string) ([]columnar.Event, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	var out []columnar.Event
	var good int64
	for {
		var hdr [8]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			break
		}
		n := binary.LittleEndian.Uint32(hdr[0:])
		if n > maxRecord {
			break
		}
		payload := make([]byte, n)
		if _, err := io.ReadFull(r, payload); err != nil {
			break
		}
		if crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(hdr[4:]) {
			break
		}
		var evs []columnar.Event
		if err := json.Unmarshal(payload, &evs); err != nil {
			break
		}
		out = append(out, evs...)
		good += int64(8 + n)
	}
	if st, err := f.Stat(); err == nil && st.Size() != good {
		if err := f.Truncate(good); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Append durably logs the batch (fsync) before adding it to the memtable.
func (s *Store) Append(evs []columnar.Event) error {
	if len(evs) == 0 {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.wal.Write(encodeRecord(evs)); err != nil {
		return err
	}
	if err := s.wal.Sync(); err != nil {
		return err
	}
	s.mem = append(s.mem, evs...)
	if len(s.mem) >= s.threshold {
		return s.flushLocked()
	}
	return nil
}

// Flush forces the memtable into a segment file.
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.flushLocked()
}

func (s *Store) flushLocked() error {
	if len(s.mem) == 0 {
		return nil
	}
	p := segPath(s.dir, s.gen)
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, columnar.WriteSegment(s.mem), 0o644); err != nil {
		return err
	}
	if f, err := os.Open(tmp); err == nil {
		f.Sync()
		f.Close()
	}
	if err := os.Rename(tmp, p); err != nil {
		return err
	}
	// The segment is durable; the WAL for this generation is now redundant.
	s.wal.Close()
	os.Remove(walPath(s.dir, s.gen))
	s.segs = append(s.segs, p)
	s.mem = nil
	s.gen++
	f, err := os.OpenFile(walPath(s.dir, s.gen), os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.wal = f
	return nil
}

// Segments returns the paths of flushed segment files, oldest first.
func (s *Store) Segments() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.segs...)
}

// Buffered returns a copy of events not yet flushed.
func (s *Store) Buffered() []columnar.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]columnar.Event(nil), s.mem...)
}

// All returns every event: flushed segments then the memtable.
func (s *Store) All() ([]columnar.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []columnar.Event
	for _, p := range s.segs {
		b, err := os.ReadFile(p)
		if err != nil {
			return nil, err
		}
		seg, err := columnar.OpenSegment(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", p, err)
		}
		evs, err := seg.Events()
		if err != nil {
			return nil, err
		}
		out = append(out, evs...)
	}
	return append(out, s.mem...), nil
}

// Close syncs and closes the WAL. Unflushed events remain in the WAL.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.wal.Sync()
	return s.wal.Close()
}

// Scan calls fn with every flushed segment (oldest first) and then the
// memtable as a temporary segment, all under one lock so a concurrent flush
// can neither duplicate nor drop events.
func (s *Store) Scan(fn func(*columnar.Segment) error) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, p := range s.segs {
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		seg, err := columnar.OpenSegment(b)
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		if err := fn(seg); err != nil {
			return err
		}
	}
	if len(s.mem) == 0 {
		return nil
	}
	seg, err := columnar.OpenSegment(columnar.WriteSegment(s.mem))
	if err != nil {
		return err
	}
	return fn(seg)
}
