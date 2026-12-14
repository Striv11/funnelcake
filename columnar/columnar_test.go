package columnar

import (
	"errors"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"
)

func TestInt64RoundTrip(t *testing.T) {
	cases := [][]int64{
		nil,
		{0},
		{math.MinInt64, math.MaxInt64, 0, -1, 1},
		{1700000000000, 1700000000001, 1700000000001, 1700000005000},
	}
	for _, in := range cases {
		out, err := DecodeInt64(EncodeInt64(in), len(in))
		if err != nil {
			t.Fatalf("%v: %v", in, err)
		}
		if len(in) != len(out) || (len(in) > 0 && !reflect.DeepEqual(in, out)) {
			t.Fatalf("got %v want %v", out, in)
		}
	}
}

func TestSortedTimestampsAreCompact(t *testing.T) {
	ts := make([]int64, 1000)
	for i := range ts {
		ts[i] = 1700000000000 + int64(i)*7
	}
	if n := len(EncodeInt64(ts)); n > 1010 {
		t.Fatalf("delta encoding too large: %d bytes for 1000 rows", n)
	}
}

func TestStringColumnRoundTrip(t *testing.T) {
	in := []string{"view", "click", "view", "", "view", "héllo"}
	c := NewStringColumn(in)
	if len(c.Dict) != 4 {
		t.Fatalf("dict = %v", c.Dict)
	}
	d, err := DecodeStringColumn(c.Encode(), len(in))
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range in {
		if d.At(i) != want {
			t.Fatalf("row %d = %q want %q", i, d.At(i), want)
		}
	}
	if id, ok := d.Lookup("click"); !ok || d.Dict[id] != "click" {
		t.Fatal("lookup failed")
	}
	if _, ok := d.Lookup("nope"); ok {
		t.Fatal("lookup of absent value succeeded")
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	if _, err := DecodeInt64([]byte{0x80}, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("err = %v", err)
	}
	if _, err := DecodeInt64([]byte{1, 2}, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("trailing bytes not rejected: %v", err)
	}
	if _, err := DecodeStringColumn([]byte{1, 5, 'a'}, 0); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("short dict entry not rejected: %v", err)
	}
	if _, err := DecodeStringColumn([]byte{1, 1, 'a', 3}, 1); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("out of range id not rejected: %v", err)
	}
}

func sampleEvents() []Event {
	return []Event{
		{Time: 3000, Name: "signup", User: "u2", Props: map[string]string{"plan": "pro"}},
		{Time: 1000, Name: "view", User: "u1", Props: map[string]string{"path": "/", "plan": "free"}},
		{Time: 2000, Name: "click", User: "u1"},
	}
}

func TestSegmentRoundTripSortsByTime(t *testing.T) {
	s, err := OpenSegment(WriteSegment(sampleEvents()))
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Events()
	if err != nil {
		t.Fatal(err)
	}
	want := []Event{
		{Time: 1000, Name: "view", User: "u1", Props: map[string]string{"path": "/", "plan": "free"}},
		{Time: 2000, Name: "click", User: "u1"},
		{Time: 3000, Name: "signup", User: "u2", Props: map[string]string{"plan": "pro"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
	if !reflect.DeepEqual(s.PropKeys(), []string{"path", "plan"}) {
		t.Fatalf("prop keys = %v", s.PropKeys())
	}
}

func TestSegmentEmpty(t *testing.T) {
	s, err := OpenSegment(WriteSegment(nil))
	if err != nil || s.Rows != 0 {
		t.Fatalf("rows=%v err=%v", s, err)
	}
}

func TestColumnProjection(t *testing.T) {
	s, _ := OpenSegment(WriteSegment(sampleEvents()))
	if _, ok, _ := s.Prop("missing"); ok {
		t.Fatal("missing prop reported present")
	}
	plan, ok, err := s.Prop("plan")
	if !ok || err != nil || plan.At(0) != "free" || plan.At(1) != "" {
		t.Fatalf("plan = %+v ok=%v err=%v", plan, ok, err)
	}
}

func TestCorruptionIsDetected(t *testing.T) {
	good := WriteSegment(sampleEvents())
	for i := range good {
		bad := append([]byte(nil), good...)
		bad[i] ^= 0x01
		if _, err := OpenSegment(bad); err == nil {
			t.Fatalf("flipping byte %d went undetected", i)
		}
	}
	for n := 0; n < len(good); n++ {
		if _, err := OpenSegment(good[:n]); err == nil {
			t.Fatalf("truncation to %d bytes went undetected", n)
		}
	}
}

func TestRandomRoundTrip(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	var evs []Event
	for i := 0; i < 2000; i++ {
		e := Event{
			Time: rng.Int63n(1e12),
			Name: fmt.Sprintf("ev%d", rng.Intn(8)),
			User: fmt.Sprintf("u%d", rng.Intn(300)),
		}
		if rng.Intn(2) == 0 {
			e.Props = map[string]string{"k": fmt.Sprint(rng.Intn(5))}
		}
		evs = append(evs, e)
	}
	s, err := OpenSegment(WriteSegment(evs))
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.Events()
	if err != nil || len(got) != len(evs) {
		t.Fatalf("len=%d err=%v", len(got), err)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Time < got[i-1].Time {
			t.Fatal("not sorted")
		}
	}
}

func BenchmarkWriteSegment(b *testing.B) {
	evs := make([]Event, 10000)
	for i := range evs {
		evs[i] = Event{Time: int64(i) * 13, Name: "view", User: fmt.Sprint(i % 500), Props: map[string]string{"p": "/x"}}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		WriteSegment(evs)
	}
}
