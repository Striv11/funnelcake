// Package query executes filters, group-bys, time buckets and aggregations
// over columnar segments. Filters are resolved against each segment's
// dictionary once, so the per-row work is an integer-indexed table lookup.
package query

import (
	"fmt"
	"sort"

	"github.com/Striv11/funnelcake/columnar"
)

// Reserved field names; any other field is an event property key.
// A missing property behaves as the empty string.
const (
	FieldName = "$name"
	FieldUser = "$user"
)

// Op is a filter operator.
type Op string

const (
	Eq  Op = "eq"
	Neq Op = "neq"
	In  Op = "in"
)

// Filter restricts rows by one field. Eq and Neq use Values[0]; In matches
// any of Values.
type Filter struct {
	Field  string
	Op     Op
	Values []string
}

// Query describes one aggregation. Time range is [From, To) in unix ms; From==0
// and To==0 mean unbounded on that side;
// BucketMs==0 means a single bucket. GroupBy is a field
// name or empty.
type Query struct {
	From, To int64
	Filters  []Filter
	GroupBy  string
	BucketMs int64
}

// Row is one output cell.
type Row struct {
	Bucket int64 // bucket start (unix ms); 0 when BucketMs==0
	Group  string
	Count  int
	Users  int // distinct users
}

type cellKey struct {
	bucket int64
	group  string
}

type cell struct {
	count int
	users map[string]struct{}
}

// Validate reports malformed queries.
func (q Query) Validate() error {
	if q.BucketMs < 0 {
		return fmt.Errorf("query: negative bucket")
	}
	for _, f := range q.Filters {
		switch f.Op {
		case Eq, Neq:
			if len(f.Values) != 1 {
				return fmt.Errorf("query: %s on %q needs exactly one value", f.Op, f.Field)
			}
		case In:
		default:
			return fmt.Errorf("query: unknown op %q", f.Op)
		}
	}
	return nil
}

// Matches reports whether value v satisfies f (shared with the oracle in tests).
func (f Filter) Matches(v string) bool {
	switch f.Op {
	case Eq:
		return v == f.Values[0]
	case Neq:
		return v != f.Values[0]
	}
	for _, x := range f.Values {
		if x == v {
			return true
		}
	}
	return false
}

// Bucket returns the start of the bucket containing t (floor division).
func Bucket(t, size int64) int64 {
	if size <= 0 {
		return 0
	}
	b := t / size
	if t%size < 0 {
		b--
	}
	return b * size
}

// Executor accumulates results across segments.
type Executor struct {
	q     Query
	cells map[cellKey]*cell
}

// NewExecutor validates q and returns an empty Executor.
func NewExecutor(q Query) (*Executor, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	return &Executor{q: q, cells: map[cellKey]*cell{}}, nil
}

// field is a resolved column: either a real dictionary column or a constant "".
type field struct {
	col    columnar.StringColumn
	absent bool
}

func (f field) id(i int) uint32 {
	if f.absent {
		return 0
	}
	return f.col.IDs[i]
}
func (f field) dict(id uint32) string {
	if f.absent {
		return ""
	}
	return f.col.Dict[id]
}

func resolve(s *columnar.Segment, name string) (field, error) {
	var (
		c   columnar.StringColumn
		err error
	)
	switch name {
	case FieldName:
		c, err = s.Names()
	case FieldUser:
		c, err = s.Users()
	default:
		var ok bool
		c, ok, err = s.Prop(name)
		if err == nil && !ok {
			return field{absent: true}, nil
		}
	}
	return field{col: c}, err
}

// AddSegment folds one segment into the result.
func (e *Executor) AddSegment(s *columnar.Segment) error {
	times, err := s.Times()
	if err != nil {
		return err
	}
	// times are sorted: narrow to the requested range by binary search.
	lo := 0
	if e.q.From != 0 {
		lo = sort.Search(len(times), func(i int) bool { return times[i] >= e.q.From })
	}
	hi := len(times)
	if e.q.To != 0 {
		hi = sort.Search(len(times), func(i int) bool { return times[i] >= e.q.To })
	}
	if lo >= hi {
		return nil
	}

	type check struct {
		f     field
		match []bool // indexed by dictionary id
		ok    bool   // for absent columns
	}
	checks := make([]check, len(e.q.Filters))
	for i, flt := range e.q.Filters {
		f, err := resolve(s, flt.Field)
		if err != nil {
			return err
		}
		c := check{f: f}
		if f.absent {
			c.ok = flt.Matches("")
			if !c.ok {
				return nil // nothing in this segment can match
			}
		} else {
			c.match = make([]bool, len(f.col.Dict))
			any := false
			for id, v := range f.col.Dict {
				c.match[id] = flt.Matches(v)
				any = any || c.match[id]
			}
			if !any {
				return nil
			}
		}
		checks[i] = c
	}
	users, err := resolve(s, FieldUser)
	if err != nil {
		return err
	}
	var group field
	if e.q.GroupBy != "" {
		if group, err = resolve(s, e.q.GroupBy); err != nil {
			return err
		}
	}
rows:
	for i := lo; i < hi; i++ {
		for _, c := range checks {
			if !c.f.absent && !c.match[c.f.id(i)] {
				continue rows
			}
		}
		k := cellKey{bucket: Bucket(times[i], e.q.BucketMs)}
		if e.q.GroupBy != "" {
			k.group = group.dict(group.id(i))
		}
		c := e.cells[k]
		if c == nil {
			c = &cell{users: map[string]struct{}{}}
			e.cells[k] = c
		}
		c.count++
		c.users[users.dict(users.id(i))] = struct{}{}
	}
	return nil
}

// Result returns rows ordered by bucket then group.
func (e *Executor) Result() []Row {
	out := make([]Row, 0, len(e.cells))
	for k, c := range e.cells {
		out = append(out, Row{Bucket: k.bucket, Group: k.group, Count: c.count, Users: len(c.users)})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Bucket != out[j].Bucket {
			return out[i].Bucket < out[j].Bucket
		}
		return out[i].Group < out[j].Group
	})
	return out
}

// Run executes q over the given segments.
func Run(q Query, segs ...*columnar.Segment) ([]Row, error) {
	e, err := NewExecutor(q)
	if err != nil {
		return nil, err
	}
	for _, s := range segs {
		if err := e.AddSegment(s); err != nil {
			return nil, err
		}
	}
	return e.Result(), nil
}

// Scanner is anything that can stream segments (e.g. *store.Store).
type Scanner interface {
	Scan(fn func(*columnar.Segment) error) error
}

// RunScanner executes q over every segment a Scanner provides.
func RunScanner(q Query, sc Scanner) ([]Row, error) {
	e, err := NewExecutor(q)
	if err != nil {
		return nil, err
	}
	if err := sc.Scan(e.AddSegment); err != nil {
		return nil, err
	}
	return e.Result(), nil
}
