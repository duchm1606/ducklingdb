package keys

import "bytes"

// Span is the key range [Start, End). An empty End means the end of the keyspace.
type Span struct{ Start, End []byte }

// Point returns the span holding key alone.
func Point(key []byte) Span {
	return Span{Start: key, End: append(bytes.Clone(key), 0)}
}

// Overlaps reports whether s and o have a key in common.
func (s Span) Overlaps(o Span) bool {
	return startsBeforeEnd(s, o) && startsBeforeEnd(o, s)
}

func startsBeforeEnd(s, o Span) bool {
	return len(o.End) == 0 || bytes.Compare(s.Start, o.End) < 0
}
