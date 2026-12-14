package store

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/Striv11/funnelcake/columnar"
)

func ev(i int) columnar.Event {
	return columnar.Event{Time: int64(1000 + i), Name: "view", User: fmt.Sprint("u", i%3), Props: map[string]string{"k": "v"}}
}

func batch(from, n int) []columnar.Event {
	var b []columnar.Event
	for i := from; i < from+n; i++ {
		b = append(b, ev(i))
	}
	return b
}

func TestReplayAfterCrash(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 100)
	s.Append(batch(0, 5))
	s.Append(batch(5, 5))
	// simulate kill -9: no Close, no Flush
	s2, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if got := s2.Buffered(); len(got) != 10 || got[9].Time != 1009 {
		t.Fatalf("replayed %d events", len(got))
	}
}

func TestTornTailTruncated(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 100)
	s.Append(batch(0, 3))
	s.Append(batch(3, 3))
	p := walPath(dir, 0)
	st, _ := os.Stat(p)
	os.Truncate(p, st.Size()-5) // tear the last record
	s2, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(s2.Buffered()); n != 3 {
		t.Fatalf("want 3 intact events, got %d", n)
	}
	// store keeps working after truncation
	s2.Append(batch(10, 2))
	s3, _ := Open(dir, 100)
	if n := len(s3.Buffered()); n != 5 {
		t.Fatalf("want 5, got %d", n)
	}
}

func TestCorruptRecordStopsReplay(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 100)
	s.Append(batch(0, 2))
	s.Append(batch(2, 2))
	p := walPath(dir, 0)
	b, _ := os.ReadFile(p)
	b[len(b)-3] ^= 0xff
	os.WriteFile(p, b, 0o644)
	s2, _ := Open(dir, 100)
	if n := len(s2.Buffered()); n != 2 {
		t.Fatalf("want 2, got %d", n)
	}
}

func TestFlushAtThreshold(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 10)
	s.Append(batch(0, 6))
	if len(s.Segments()) != 0 {
		t.Fatal("flushed too early")
	}
	s.Append(batch(6, 6))
	if len(s.Segments()) != 1 || len(s.Buffered()) != 0 {
		t.Fatalf("segs=%d buffered=%d", len(s.Segments()), len(s.Buffered()))
	}
	s.Append(batch(12, 2))
	s.Close()
	s2, err := Open(dir, 10)
	if err != nil {
		t.Fatal(err)
	}
	all, err := s2.All()
	if err != nil || len(all) != 14 {
		t.Fatalf("all=%d err=%v", len(all), err)
	}
	for i, e := range all {
		if e.Time != int64(1000+i) {
			t.Fatalf("order broken at %d", i)
		}
	}
}

func TestCrashBetweenSegmentAndWALRemoval(t *testing.T) {
	dir := t.TempDir()
	s, _ := Open(dir, 100)
	s.Append(batch(0, 4))
	wal, _ := os.ReadFile(walPath(dir, 0))
	s.Flush()
	// resurrect the WAL as if removal never happened
	os.WriteFile(walPath(dir, 0), wal, 0o644)
	s2, err := Open(dir, 100)
	if err != nil {
		t.Fatal(err)
	}
	all, _ := s2.All()
	if len(all) != 4 {
		t.Fatalf("duplicates or loss: %d", len(all))
	}
	if _, err := os.Stat(walPath(dir, 0)); !os.IsNotExist(err) {
		t.Fatal("stale WAL not removed")
	}
}

func TestStaleTmpRemoved(t *testing.T) {
	dir := t.TempDir()
	tmp := filepath.Join(dir, "seg-000000.fcs.tmp")
	os.WriteFile(tmp, []byte("junk"), 0o644)
	if _, err := Open(dir, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(tmp); !os.IsNotExist(err) {
		t.Fatal("tmp not cleaned")
	}
}
