// Package columnar implements the on-disk column encodings and segment
// format used by funnelcake's event store.
package columnar

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// ErrCorrupt is returned when encoded data is truncated or inconsistent.
var ErrCorrupt = errors.New("columnar: corrupt data")

func zigzag(v int64) uint64   { return uint64(v<<1) ^ uint64(v>>63) }
func unzigzag(u uint64) int64 { return int64(u>>1) ^ -int64(u&1) }

// EncodeInt64 encodes values as zigzag varint deltas. Sorted timestamps
// collapse to one or two bytes per row.
func EncodeInt64(vals []int64) []byte {
	out := make([]byte, 0, len(vals)*2)
	var prev int64
	for _, v := range vals {
		out = binary.AppendUvarint(out, zigzag(v-prev))
		prev = v
	}
	return out
}

// DecodeInt64 decodes n values produced by EncodeInt64.
func DecodeInt64(b []byte, n int) ([]int64, error) {
	if n < 0 || n > len(b) {
		return nil, fmt.Errorf("%w: %d values in %d bytes", ErrCorrupt, n, len(b))
	}
	out := make([]int64, n)
	var prev int64
	for i := range out {
		u, k := binary.Uvarint(b)
		if k <= 0 {
			return nil, fmt.Errorf("%w: bad varint at row %d", ErrCorrupt, i)
		}
		b = b[k:]
		prev += unzigzag(u)
		out[i] = prev
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("%w: %d trailing bytes", ErrCorrupt, len(b))
	}
	return out, nil
}

// StringColumn is a dictionary-encoded string column: Dict holds each
// distinct value once (in first-seen order) and IDs index into it.
type StringColumn struct {
	Dict []string
	IDs  []uint32
}

// NewStringColumn dictionary-encodes vals.
func NewStringColumn(vals []string) StringColumn {
	idx := map[string]uint32{}
	c := StringColumn{IDs: make([]uint32, len(vals))}
	for i, v := range vals {
		id, ok := idx[v]
		if !ok {
			id = uint32(len(c.Dict))
			idx[v] = id
			c.Dict = append(c.Dict, v)
		}
		c.IDs[i] = id
	}
	return c
}

// Len returns the number of rows.
func (c StringColumn) Len() int { return len(c.IDs) }

// At returns the value at row i.
func (c StringColumn) At(i int) string { return c.Dict[c.IDs[i]] }

// Lookup returns the dictionary id for v, enabling filters that compare
// integers instead of strings.
func (c StringColumn) Lookup(v string) (uint32, bool) {
	for i, d := range c.Dict {
		if d == v {
			return uint32(i), true
		}
	}
	return 0, false
}

// Encode serialises the column: dict size, dict entries, row ids.
func (c StringColumn) Encode() []byte {
	var out []byte
	out = binary.AppendUvarint(out, uint64(len(c.Dict)))
	for _, d := range c.Dict {
		out = binary.AppendUvarint(out, uint64(len(d)))
		out = append(out, d...)
	}
	for _, id := range c.IDs {
		out = binary.AppendUvarint(out, uint64(id))
	}
	return out
}

// DecodeStringColumn decodes n rows produced by StringColumn.Encode.
func DecodeStringColumn(b []byte, n int) (StringColumn, error) {
	var c StringColumn
	dn, k := binary.Uvarint(b)
	if k <= 0 || dn > uint64(len(b)) {
		return c, fmt.Errorf("%w: bad dictionary size", ErrCorrupt)
	}
	b = b[k:]
	c.Dict = make([]string, 0, dn)
	for i := uint64(0); i < dn; i++ {
		l, k := binary.Uvarint(b)
		if k <= 0 || l > uint64(len(b)-k) {
			return c, fmt.Errorf("%w: bad dictionary entry %d", ErrCorrupt, i)
		}
		c.Dict = append(c.Dict, string(b[k:k+int(l)]))
		b = b[k+int(l):]
	}
	if n < 0 || n > len(b) {
		return c, fmt.Errorf("%w: %d rows in %d bytes", ErrCorrupt, n, len(b))
	}
	c.IDs = make([]uint32, n)
	for i := range c.IDs {
		id, k := binary.Uvarint(b)
		if k <= 0 || id >= dn {
			return c, fmt.Errorf("%w: bad id at row %d", ErrCorrupt, i)
		}
		b = b[k:]
		c.IDs[i] = uint32(id)
	}
	if len(b) != 0 {
		return c, fmt.Errorf("%w: %d trailing bytes", ErrCorrupt, len(b))
	}
	return c, nil
}
