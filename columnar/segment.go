package columnar

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"sort"
)

// Event is a single tracked product event.
type Event struct {
	Time  int64 // unix milliseconds
	Name  string
	User  string
	Props map[string]string
}

const (
	magic    = "FCSG1"
	kindInt  = 1
	kindStr  = 2
	colTime  = "_time"
	colName  = "_name"
	colUser  = "_user"
	propPref = "p:"
)

// Segment is an immutable, column-oriented batch of events sorted by time.
// Columns are decoded lazily so a query touches only what it needs.
type Segment struct {
	Rows int
	cols map[string]rawCol
}

type rawCol struct {
	kind byte
	data []byte
}

// WriteSegment encodes events (any order) into the segment format.
// Events are stably sorted by time; absent properties are stored as "".
func WriteSegment(events []Event) []byte {
	evs := append([]Event(nil), events...)
	sort.SliceStable(evs, func(i, j int) bool { return evs[i].Time < evs[j].Time })
	n := len(evs)

	times := make([]int64, n)
	names := make([]string, n)
	users := make([]string, n)
	keys := map[string]struct{}{}
	for i, e := range evs {
		times[i], names[i], users[i] = e.Time, e.Name, e.User
		for k := range e.Props {
			keys[k] = struct{}{}
		}
	}
	propKeys := make([]string, 0, len(keys))
	for k := range keys {
		propKeys = append(propKeys, k)
	}
	sort.Strings(propKeys)

	type col struct {
		name string
		kind byte
		data []byte
	}
	cols := []col{
		{colTime, kindInt, EncodeInt64(times)},
		{colName, kindStr, NewStringColumn(names).Encode()},
		{colUser, kindStr, NewStringColumn(users).Encode()},
	}
	for _, k := range propKeys {
		vals := make([]string, n)
		for i, e := range evs {
			vals[i] = e.Props[k]
		}
		cols = append(cols, col{propPref + k, kindStr, NewStringColumn(vals).Encode()})
	}

	out := []byte(magic)
	out = binary.AppendUvarint(out, uint64(n))
	out = binary.AppendUvarint(out, uint64(len(cols)))
	for _, c := range cols {
		out = binary.AppendUvarint(out, uint64(len(c.name)))
		out = append(out, c.name...)
		out = append(out, c.kind)
		out = binary.AppendUvarint(out, uint64(len(c.data)))
		out = append(out, c.data...)
	}
	return binary.LittleEndian.AppendUint32(out, crc32.ChecksumIEEE(out))
}

// OpenSegment validates the checksum and parses the column directory.
// Column payloads are not decoded until requested.
func OpenSegment(b []byte) (*Segment, error) {
	if len(b) < len(magic)+4 || string(b[:len(magic)]) != magic {
		return nil, fmt.Errorf("%w: bad magic", ErrCorrupt)
	}
	body, sum := b[:len(b)-4], binary.LittleEndian.Uint32(b[len(b)-4:])
	if crc32.ChecksumIEEE(body) != sum {
		return nil, fmt.Errorf("%w: checksum mismatch", ErrCorrupt)
	}
	p := body[len(magic):]
	next := func() (uint64, error) {
		v, k := binary.Uvarint(p)
		if k <= 0 {
			return 0, fmt.Errorf("%w: truncated header", ErrCorrupt)
		}
		p = p[k:]
		return v, nil
	}
	rows, err := next()
	if err != nil {
		return nil, err
	}
	ncols, err := next()
	if err != nil {
		return nil, err
	}
	if rows > uint64(len(body)) || ncols > uint64(len(body)) {
		return nil, fmt.Errorf("%w: implausible counts", ErrCorrupt)
	}
	s := &Segment{Rows: int(rows), cols: map[string]rawCol{}}
	for i := uint64(0); i < ncols; i++ {
		nl, err := next()
		if err != nil || nl > uint64(len(p)) {
			return nil, fmt.Errorf("%w: bad column name", ErrCorrupt)
		}
		name := string(p[:nl])
		p = p[nl:]
		if len(p) < 1 {
			return nil, fmt.Errorf("%w: missing kind", ErrCorrupt)
		}
		kind := p[0]
		p = p[1:]
		dl, err := next()
		if err != nil || dl > uint64(len(p)) {
			return nil, fmt.Errorf("%w: bad column length", ErrCorrupt)
		}
		s.cols[name] = rawCol{kind, p[:dl]}
		p = p[dl:]
	}
	if len(p) != 0 {
		return nil, fmt.Errorf("%w: trailing bytes", ErrCorrupt)
	}
	for _, name := range []string{colTime, colName, colUser} {
		if _, ok := s.cols[name]; !ok {
			return nil, fmt.Errorf("%w: missing column %s", ErrCorrupt, name)
		}
	}
	return s, nil
}

// Times decodes the timestamp column (ascending).
func (s *Segment) Times() ([]int64, error) {
	c := s.cols[colTime]
	if c.kind != kindInt {
		return nil, fmt.Errorf("%w: _time is not an int column", ErrCorrupt)
	}
	return DecodeInt64(c.data, s.Rows)
}

func (s *Segment) str(name string) (StringColumn, error) {
	c, ok := s.cols[name]
	if !ok || c.kind != kindStr {
		return StringColumn{}, fmt.Errorf("columnar: no string column %q", name)
	}
	return DecodeStringColumn(c.data, s.Rows)
}

// Names decodes the event-name column.
func (s *Segment) Names() (StringColumn, error) { return s.str(colName) }

// Users decodes the user-id column.
func (s *Segment) Users() (StringColumn, error) { return s.str(colUser) }

// Prop decodes the column for property key; ok is false if absent.
func (s *Segment) Prop(key string) (col StringColumn, ok bool, err error) {
	if _, present := s.cols[propPref+key]; !present {
		return StringColumn{}, false, nil
	}
	col, err = s.str(propPref + key)
	return col, err == nil, err
}

// PropKeys lists property columns in sorted order.
func (s *Segment) PropKeys() []string {
	var ks []string
	for n := range s.cols {
		if len(n) > len(propPref) && n[:len(propPref)] == propPref {
			ks = append(ks, n[len(propPref):])
		}
	}
	sort.Strings(ks)
	return ks
}

// Events materialises every row back into Event values.
func (s *Segment) Events() ([]Event, error) {
	times, err := s.Times()
	if err != nil {
		return nil, err
	}
	names, err := s.Names()
	if err != nil {
		return nil, err
	}
	users, err := s.Users()
	if err != nil {
		return nil, err
	}
	keys := s.PropKeys()
	props := make([]StringColumn, len(keys))
	for i, k := range keys {
		if props[i], _, err = s.Prop(k); err != nil {
			return nil, err
		}
	}
	out := make([]Event, s.Rows)
	for i := range out {
		e := Event{Time: times[i], Name: names.At(i), User: users.At(i)}
		for j, k := range keys {
			if v := props[j].At(i); v != "" {
				if e.Props == nil {
					e.Props = map[string]string{}
				}
				e.Props[k] = v
			}
		}
		out[i] = e
	}
	return out, nil
}
