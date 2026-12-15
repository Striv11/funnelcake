package query

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"

	"github.com/Striv11/funnelcake/columnar"
	"github.com/Striv11/funnelcake/store"
)

var (
	names = []string{"signup", "view", "click", "buy"}
	plans = []string{"free", "pro", "team"}
)

func genEvents(r *rand.Rand, n int) []columnar.Event {
	evs := make([]columnar.Event, n)
	for i := range evs {
		e := columnar.Event{
			Time: int64(r.Intn(20000)) - 5000, // includes negatives
			Name: names[r.Intn(len(names))],
			User: fmt.Sprintf("u%d", r.Intn(30)),
		}
		if r.Intn(4) > 0 {
			e.Props = map[string]string{}
			if r.Intn(3) > 0 {
				e.Props["plan"] = plans[r.Intn(len(plans))]
			}
			if r.Intn(2) == 0 {
				e.Props["country"] = []string{"in", "us", "de"}[r.Intn(3)]
			}
		}
		evs[i] = e
	}
	return evs
}

func fieldVal(e columnar.Event, f string) string {
	switch f {
	case FieldName:
		return e.Name
	case FieldUser:
		return e.User
	}
	return e.Props[f]
}

// oracle is a naive row-at-a-time implementation.
func oracle(q Query, evs []columnar.Event) []Row {
	type k struct {
		b int64
		g string
	}
	counts := map[k]int{}
	users := map[k]map[string]bool{}
outer:
	for _, e := range evs {
		if (q.From != 0 && e.Time < q.From) || (q.To != 0 && e.Time >= q.To) {
			continue
		}
		for _, f := range q.Filters {
			if !f.Matches(fieldVal(e, f.Field)) {
				continue outer
			}
		}
		key := k{}
		if q.BucketMs > 0 {
			key.b = Bucket(e.Time, q.BucketMs)
		}
		if q.GroupBy != "" {
			key.g = fieldVal(e, q.GroupBy)
		}
		counts[key]++
		if users[key] == nil {
			users[key] = map[string]bool{}
		}
		users[key][e.User] = true
	}
	var out []Row
	for key, c := range counts {
		out = append(out, Row{key.b, key.g, c, len(users[key])})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bucket != out[j].Bucket {
			return out[i].Bucket < out[j].Bucket
		}
		return out[i].Group < out[j].Group
	})
	return out
}

func randQuery(r *rand.Rand) Query {
	fields := []string{FieldName, FieldUser, "plan", "country", "missing"}
	vals := map[string][]string{
		FieldName: names, FieldUser: {"u1", "u2", "u3", "nobody"},
		"plan": append([]string{""}, plans...), "country": {"", "in", "us", "xx"}, "missing": {"", "z"},
	}
	var q Query
	for i, n := 0, r.Intn(3); i < n; i++ {
		f := fields[r.Intn(len(fields))]
		pick := func() string { return vals[f][r.Intn(len(vals[f]))] }
		switch r.Intn(3) {
		case 0:
			q.Filters = append(q.Filters, Filter{f, Eq, []string{pick()}})
		case 1:
			q.Filters = append(q.Filters, Filter{f, Neq, []string{pick()}})
		default:
			q.Filters = append(q.Filters, Filter{f, In, []string{pick(), pick()}})
		}
	}
	if r.Intn(2) == 0 {
		q.GroupBy = fields[r.Intn(len(fields))]
	}
	if r.Intn(2) == 0 {
		q.BucketMs = int64(1 + r.Intn(5000))
	}
	if r.Intn(2) == 0 {
		q.From = int64(r.Intn(10000)) - 5000
	}
	if r.Intn(2) == 0 {
		q.To = q.From + int64(1+r.Intn(15000))
	}
	return q
}

// Property test: 1,000 random queries over multiple segments (split at
// random points, so cross-segment unique-user merging is exercised) must
// match the row-based oracle.
func TestMatchesOracle(t *testing.T) {
	r := rand.New(rand.NewSource(7))
	evs := genEvents(r, 3000)
	var segs []*columnar.Segment
	for i := 0; i < len(evs); {
		j := i + 1 + r.Intn(900)
		if j > len(evs) {
			j = len(evs)
		}
		s, err := columnar.OpenSegment(columnar.WriteSegment(evs[i:j]))
		if err != nil {
			t.Fatal(err)
		}
		segs = append(segs, s)
		i = j
	}
	nonEmpty := 0
	for i := 0; i < 1000; i++ {
		q := randQuery(r)
		got, err := Run(q, segs...)
		if err != nil {
			t.Fatal(err)
		}
		want := oracle(q, evs)
		if len(want) > 0 {
			nonEmpty++
		}
		if len(got) != len(want) || (len(want) > 0 && !reflect.DeepEqual(got, want)) {
			t.Fatalf("query %d %+v:\n got %v\nwant %v", i, q, got, want)
		}
	}
	if nonEmpty < 500 {
		t.Fatalf("only %d/1000 queries returned rows; generator too selective", nonEmpty)
	}
}

func TestBucketFloorsNegatives(t *testing.T) {
	for _, c := range []struct{ t, size, want int64 }{
		{0, 10, 0}, {9, 10, 0}, {10, 10, 10}, {-1, 10, -10}, {-10, 10, -10}, {-11, 10, -20}, {5, 0, 0},
	} {
		if got := Bucket(c.t, c.size); got != c.want {
			t.Errorf("Bucket(%d,%d)=%d want %d", c.t, c.size, got, c.want)
		}
	}
}

func TestValidate(t *testing.T) {
	bad := []Query{
		{BucketMs: -1},
		{Filters: []Filter{{"plan", "like", []string{"x"}}}},
		{Filters: []Filter{{"plan", Eq, nil}}},
		{Filters: []Filter{{"plan", Neq, []string{"a", "b"}}}},
	}
	for _, q := range bad {
		if _, err := Run(q); err == nil {
			t.Errorf("expected error for %+v", q)
		}
	}
}

func TestHandComputed(t *testing.T) {
	evs := []columnar.Event{
		{Time: 1000, Name: "view", User: "a", Props: map[string]string{"plan": "pro"}},
		{Time: 1500, Name: "view", User: "a", Props: map[string]string{"plan": "pro"}},
		{Time: 1600, Name: "view", User: "b"},
		{Time: 2100, Name: "buy", User: "b", Props: map[string]string{"plan": "pro"}},
	}
	s, _ := columnar.OpenSegment(columnar.WriteSegment(evs))
	got, err := Run(Query{Filters: []Filter{{FieldName, Eq, []string{"view"}}}, GroupBy: "plan", BucketMs: 1000}, s)
	if err != nil {
		t.Fatal(err)
	}
	want := []Row{{1000, "", 1, 1}, {1000, "pro", 2, 1}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func TestRunScannerCoversFlushedAndBuffered(t *testing.T) {
	st, err := store.Open(t.TempDir(), 5)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	r := rand.New(rand.NewSource(3))
	evs := genEvents(r, 23) // 4 flushes + 3 buffered
	for _, e := range evs {
		if err := st.Append([]columnar.Event{e}); err != nil {
			t.Fatal(err)
		}
	}
	if len(st.Segments()) == 0 || len(st.Buffered()) == 0 {
		t.Fatal("test needs both flushed and buffered events")
	}
	q := Query{GroupBy: FieldName}
	got, err := RunScanner(q, st)
	if err != nil {
		t.Fatal(err)
	}
	if want := oracle(q, evs); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v want %v", got, want)
	}
}

func BenchmarkFilterGroupBy1M(b *testing.B) {
	r := rand.New(rand.NewSource(1))
	evs := genEvents(r, 1_000_000)
	seg, err := columnar.OpenSegment(columnar.WriteSegment(evs))
	if err != nil {
		b.Fatal(err)
	}
	q := Query{
		Filters: []Filter{{FieldName, In, []string{"view", "click"}}, {"plan", Neq, []string{"free"}}},
		GroupBy: "country", BucketMs: 1000,
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Run(q, seg); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(len(evs))*float64(b.N)/b.Elapsed().Seconds(), "rows/s")
}
